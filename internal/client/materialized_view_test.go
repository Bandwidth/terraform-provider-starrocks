package client

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

const testMVQuery = "SHOW CREATE TABLE `analytics`.`event_counts`"

const testMVDdl = "CREATE MATERIALIZED VIEW `event_counts` (`id`, `n`)\n" +
	"DISTRIBUTED BY HASH(`id`) BUCKETS 1 \n" +
	"REFRESH DEFERRED MANUAL\n" +
	"PROPERTIES (\n\"replication_num\" = \"1\"\n)\n" +
	"AS SELECT id, COUNT(*) AS n FROM analytics.events GROUP BY id;"

func materializedViewMock(t *testing.T) (*Client, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		db.Close()
	})
	return &Client{DB: db}, mock
}

func TestMaterializedViewCreate(t *testing.T) {
	c, mock := materializedViewMock(t)
	definition := "REFRESH DEFERRED MANUAL AS SELECT id FROM analytics.events"
	mock.ExpectExec("CREATE MATERIALIZED VIEW `analytics`.`event_counts` " + definition).
		WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.CreateMaterializedView(context.Background(), "analytics", "event_counts", "  "+definition+";\n", "", nil); err != nil {
		t.Fatal(err)
	}

	duplicate := &mysql.MySQLError{Number: 1050, Message: "Table already exists"}
	mock.ExpectExec("CREATE MATERIALIZED VIEW `analytics`.`event_counts` " + definition).WillReturnError(duplicate)
	if err := c.CreateMaterializedView(context.Background(), "analytics", "event_counts", definition, "", nil); !errors.Is(err, duplicate) {
		t.Fatalf("expected existing-name error, got %v", err)
	}
}

func TestMaterializedViewGet(t *testing.T) {
	c, mock := materializedViewMock(t)
	mock.ExpectQuery(testMVQuery).WillReturnRows(sqlmock.NewRows([]string{"Materialized View", "Create Materialized View"}).
		AddRow("event_counts", testMVDdl))
	got, err := c.GetMaterializedView(context.Background(), "analytics", "event_counts")
	if err != nil || got == nil {
		t.Fatalf("GetMaterializedView = %#v, %v", got, err)
	}
	if got.CreateStatement != testMVDdl || got.Definition != testMVDdl[len("CREATE MATERIALIZED VIEW `event_counts` "):] {
		t.Fatalf("unexpected metadata: %#v", got)
	}
	if _, err := BuildMaterializedViewDefinition(got.Definition, "", nil); err != nil {
		t.Fatalf("server-rendered definition must be usable as input: %v", err)
	}
}

func TestMaterializedViewGetAbsent(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"missing table", &mysql.MySQLError{Number: 1064, Message: "Getting analyzing error. Detail message: Table event_counts is not found."}},
		{"missing database", &mysql.MySQLError{Number: 5501, Message: "Getting analyzing error. Detail message: Unknown database 'analytics'."}},
		{"not a materialized view", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, mock := materializedViewMock(t)
			query := mock.ExpectQuery(testMVQuery)
			if tc.err != nil {
				query.WillReturnError(tc.err)
			} else {
				query.WillReturnRows(sqlmock.NewRows([]string{"View", "Create View", "character_set_client", "collation_connection"}).
					AddRow("event_counts", "CREATE VIEW `event_counts` AS SELECT 1", "utf8", "utf8_general_ci"))
			}
			got, err := c.GetMaterializedView(context.Background(), "analytics", "event_counts")
			if err != nil || got != nil {
				t.Fatalf("expected absent view, got %#v, %v", got, err)
			}
		})
	}
}

func TestMaterializedViewGetPreservesErrors(t *testing.T) {
	c, mock := materializedViewMock(t)
	accessDenied := &mysql.MySQLError{Number: 1064, Message: "Getting analyzing error. Detail message: Access denied."}
	mock.ExpectQuery(testMVQuery).WillReturnError(accessDenied)
	_, err := c.GetMaterializedView(context.Background(), "analytics", "event_counts")
	if !errors.Is(err, accessDenied) {
		t.Fatalf("expected access denied error, got %v", err)
	}
}

func TestMaterializedViewDrop(t *testing.T) {
	c, mock := materializedViewMock(t)
	ctx := context.Background()
	mock.ExpectQuery(testMVQuery).WillReturnRows(sqlmock.NewRows([]string{"Materialized View", "Create Materialized View"}).
		AddRow("event_counts", testMVDdl))
	mock.ExpectExec("DROP MATERIALIZED VIEW IF EXISTS `analytics`.`event_counts`").WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.DropMaterializedView(ctx, "analytics", "event_counts"); err != nil {
		t.Fatal(err)
	}

	mock.ExpectQuery(testMVQuery).
		WillReturnError(&mysql.MySQLError{Number: 1064, Message: "Getting analyzing error. Detail message: Table event_counts is not found."})
	if err := c.DropMaterializedView(ctx, "analytics", "event_counts"); err != nil {
		t.Fatalf("drop should succeed when already absent: %v", err)
	}
}

func TestMaterializedViewDefinition(t *testing.T) {
	for _, tc := range []struct {
		definition string
		valid      bool
	}{
		{"  REFRESH DEFERRED MANUAL AS SELECT id FROM analytics.events;\n", true},
		{"REFRESH SCHEDULE EVERY (INTERVAL 1 DAY) AS SELECT id FROM analytics.events", true},
		{"DISTRIBUTED /* distribution; */ BY RANDOM AS SELECT 'x;y', 'ab'';cd', `a; b` FROM analytics.events", true},
		{"-- AS ;\nREFRESH ASYNC AS WITH src AS (SELECT id FROM analytics.events) SELECT id FROM src", true},
		{"", false},
		{"CREATE MATERIALIZED VIEW other REFRESH MANUAL AS SELECT 1", false},
		{"/* comment */ .other REFRESH MANUAL AS SELECT 1", false},
		{"AS SELECT id AS refresh FROM analytics.events", false},
		{"COMMENT 'REFRESH MANUAL' AS SELECT id FROM analytics.events", false},
		{"REFRESH MANUAL AS SELECT id FROM analytics.events; DROP TABLE analytics.events", false},
		{"REFRESH MANUAL AS SELECT 'unterminated", false},
	} {
		t.Run(tc.definition, func(t *testing.T) {
			_, err := BuildMaterializedViewDefinition(tc.definition, "", nil)
			if (err == nil) != tc.valid {
				t.Fatalf("valid = %v, error = %v", tc.valid, err)
			}
		})
	}
}

func TestBuildMaterializedViewSettings(t *testing.T) {
	definition := "COMMENT 'the words PROPERTIES and AS' REFRESH DEFERRED MANUAL\n" +
		"PARTITION BY day DISTRIBUTED BY HASH(id) BUCKETS 1\n" +
		"PROPERTIES ('replication_num' = '3', 'storage_medium' = 'HDD')\n" +
		"AS SELECT day, id, 'REFRESH ASYNC; PROPERTIES' FROM analytics.events"
	built, err := BuildMaterializedViewDefinition(definition, "schedule start('2030-01-01 00:00:00') every(interval 3 day)",
		map[string]string{"replication_num": "1", "partition_ttl": "7 DAY"})
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseMaterializedViewDDL(built)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Moment != "DEFERRED" || parsed.Schedule != "SCHEDULE START(\"2030-01-01 00:00:00\") EVERY (INTERVAL 3 DAY)" ||
		parsed.Properties["replication_num"] != "1" || parsed.Properties["storage_medium"] != "HDD" ||
		parsed.Properties["partition_ttl"] != "7 DAY" {
		t.Fatalf("incorrect clauses after overlay: %+v", parsed)
	}
	original, err := ParseMaterializedViewDDL(definition)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"replication_num", "partition_ttl"}
	if parsed.StructuralDefinition(keys) != original.StructuralDefinition(keys) {
		t.Fatalf("mutable changes changed structural definition:\n%s\n%s", parsed.StructuralDefinition(keys), original.StructuralDefinition(keys))
	}
	if _, err := BuildMaterializedViewDefinition("AS SELECT id FROM analytics.events", "MANUAL", nil); err != nil {
		t.Fatalf("standalone refresh_schedule should select async creation: %v", err)
	}
}

func TestAlterMaterializedViewSettings(t *testing.T) {
	c, mock := materializedViewMock(t)
	const prefix = "ALTER MATERIALIZED VIEW `analytics`.`event_counts`"
	mock.ExpectExec(prefix + " REFRESH SCHEDULE EVERY (INTERVAL 3 DAY)").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(prefix + " SET (\"partition_refresh_number\" = \"4\", \"partition_ttl\" = \"10 DAY\")").
		WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.AlterMaterializedView(context.Background(), "analytics", "event_counts", "schedule every(interval 3 day)",
		map[string]string{"partition_ttl": "10 DAY", "partition_refresh_number": "4"}); err != nil {
		t.Fatal(err)
	}
	if err := c.AlterMaterializedView(context.Background(), "analytics", "event_counts", "MANUAL; DROP TABLE events", nil); err == nil {
		t.Fatal("expected a validation error for trailing SQL")
	}
}
