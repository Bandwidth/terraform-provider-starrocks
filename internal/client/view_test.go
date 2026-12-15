package client

import (
	"context"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

const testViewQuery = "SHOW CREATE TABLE `analytics`.`events_view`"
const testViewDDL = "CREATE VIEW `events_view` (`id` COMMENT \"the \\\"id\\\"\", `event_type`)\n" +
	"COMMENT \"event stream\" SECURITY INVOKER AS SELECT id, event_type FROM analytics.events;"

func viewTestRows(ddl string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"View", "Create View", "character_set_client", "collation_connection"}).
		AddRow("events_view", ddl, "utf8", "utf8_general_ci")
}

func TestViewDDL(t *testing.T) {
	ctx := context.Background()
	c, mock := materializedViewMock(t)

	view := ViewDef{
		Query:   "SELECT id, event_type FROM analytics.events;\n",
		Columns: []ViewColumn{{Name: "id", Comment: "the \"id\""}, {Name: "event_type"}},
		Comment: "event stream", Security: "INVOKER",
	}
	mock.ExpectExec("CREATE VIEW `analytics`.`events_view` (`id` COMMENT \"the \\\"id\\\"\", `event_type`) " +
		"COMMENT \"event stream\" SECURITY INVOKER AS SELECT id, event_type FROM analytics.events").
		WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.CreateView(ctx, "analytics", "events_view", view); err != nil {
		t.Fatal(err)
	}

	view.Query = "SELECT id, event_type FROM analytics.events WHERE id > 0"
	view.Security, view.Comment = "NONE", ""
	mock.ExpectQuery(testViewQuery).WillReturnRows(viewTestRows(testViewDDL))
	mock.ExpectExec("CREATE OR REPLACE VIEW `analytics`.`events_view` (`id` COMMENT \"the \\\"id\\\"\", `event_type`) " +
		"COMMENT \"\" AS SELECT id, event_type FROM analytics.events WHERE id > 0").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("ALTER VIEW `analytics`.`events_view` SET SECURITY NONE").
		WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.UpdateView(ctx, "analytics", "events_view", view, true, true); err != nil {
		t.Fatal(err)
	}

	mock.ExpectExec("DROP VIEW IF EXISTS `analytics`.`events_view`").
		WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.DropView(ctx, "analytics", "events_view"); err != nil {
		t.Fatal(err)
	}
}

func TestViewRead(t *testing.T) {
	ctx := context.Background()
	c, mock := materializedViewMock(t)
	mock.ExpectQuery(testViewQuery).WillReturnRows(viewTestRows(testViewDDL))
	view, err := c.GetView(ctx, "analytics", "events_view")
	if err != nil || view == nil {
		t.Fatalf("expected a view, got %v: %v", view, err)
	}
	if view.Query != "SELECT id, event_type FROM analytics.events" || view.Comment != "event stream" ||
		view.Security != "INVOKER" || len(view.Columns) != 2 || view.Columns[0] != (ViewColumn{Name: "id", Comment: "the \"id\""}) {
		t.Fatalf("unexpected view metadata: %+v", view)
	}

	mock.ExpectQuery(testViewQuery).WillReturnRows(sqlmock.NewRows([]string{"Materialized View", "Create Materialized View"}).
		AddRow("events_view", "CREATE MATERIALIZED VIEW `events_view` AS SELECT id FROM analytics.events"))
	view, err = c.GetView(ctx, "analytics", "events_view")
	if err != nil || view != nil {
		t.Fatalf("a materialized view must not be adopted as a logical view: %v, %v", view, err)
	}
	missing := &mysql.MySQLError{Number: 1064, Message: "Getting analyzing error. Detail message: Table events_view is not found."}
	mock.ExpectQuery(testViewQuery).WillReturnError(missing)
	view, err = c.GetView(ctx, "analytics", "events_view")
	if err != nil || view != nil {
		t.Fatalf("expected an absent view: %v, %v", view, err)
	}
}

func TestViewQueryValidation(t *testing.T) {
	for _, query := range []string{"", "SELECT 1; DROP TABLE t", "CREATE VIEW v AS SELECT 1", "SELECT (1", "SELECT 'hello"} {
		if err := ValidateViewQuery(query); err == nil {
			t.Errorf("expected %q to be rejected", query)
		}
	}
	for _, query := range []string{
		"SELECT ';' AS semi;\n", "WITH e AS (SELECT 1 AS id) SELECT id FROM e",
		"(SELECT 1)", "/* comment before query */ SELECT 1", "SELECT 1 -- comment;",
	} {
		if err := ValidateViewQuery(query); err != nil {
			t.Errorf("expected %q to be valid: %v", query, err)
		}
	}
}

func TestViewUpdateDoesNotCreateMissing(t *testing.T) {
	ctx := context.Background()
	c, mock := materializedViewMock(t)
	mock.ExpectQuery(testViewQuery).WillReturnError(&mysql.MySQLError{Number: 1051})
	err := c.UpdateView(ctx, "analytics", "events_view", ViewDef{Query: "SELECT 1"}, true, false)
	if err == nil || !strings.Contains(err.Error(), "no longer exists") {
		t.Fatalf("expected missing view error, got %v", err)
	}
}
