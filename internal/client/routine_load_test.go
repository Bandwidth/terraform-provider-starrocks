package client

import (
	"context"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

func routineLoadTestString(s string) *string { return &s }

func TestRoutineLoadCreateAndAlterSQL(t *testing.T) {
	c, mock := materializedViewMock(t)
	ctx := context.Background()
	d := RoutineLoadDef{
		Database: "analytics", Name: "events_ingest", Table: "events", SourceType: "KAFKA",
		ColumnSeparator: routineLoadTestString("|"), RowDelimiter: routineLoadTestString("\n"),
		Columns: routineLoadTestString("id, payload, ts = now()"), Where: routineLoadTestString("id > 0"),
		Partitions: []string{"p1", "p2"}, TemporaryPartitions: true,
		Properties:       map[string]string{"strict_mode": "true", "format": "csv"},
		SourceProperties: map[string]string{"kafka_broker_list": "broker:9092", "kafka_topic": "events", "property.sasl.password": "a\"b\\c"},
	}
	mock.ExpectExec(`CREATE ROUTINE LOAD ` + "`analytics`.`events_ingest` ON `events`" + `
COLUMNS TERMINATED BY "|", ROWS TERMINATED BY "\n", COLUMNS (id, payload, ts = now()
), TEMPORARY PARTITIONS (` + "`p1`, `p2`" + `), WHERE id > 0
PROPERTIES ("format" = "csv", "strict_mode" = "true")
FROM KAFKA ("kafka_broker_list" = "broker:9092", "kafka_topic" = "events", "property.sasl.password" = "a\"b\\c")`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	if err := c.CreateRoutineLoad(ctx, d); err != nil {
		t.Fatal(err)
	}

	p := RoutineLoadDef{
		Database: d.Database, Name: d.Name, SourceType: "PULSAR",
		Properties: map[string]string{"strict_mode": "false"},
		SourceProperties: map[string]string{
			"pulsar_partitions": "events-partition-0", "pulsar_initial_positions": "POSITION_EARLIEST",
			"property.auth.token": "hidden",
		},
	}
	mock.ExpectExec("ALTER ROUTINE LOAD FOR `analytics`.`events_ingest`\n" +
		"PROPERTIES (\"strict_mode\" = \"false\")\n" +
		"FROM PULSAR (\"property.auth.token\" = \"hidden\", \"pulsar_initial_positions\" = \"POSITION_EARLIEST\", \"pulsar_partitions\" = \"events-partition-0\")").
		WillReturnError(&mysql.MySQLError{Number: 1064, Message: "syntax error near hidden"})
	if err := c.AlterRoutineLoad(ctx, p); err == nil || strings.Contains(err.Error(), "hidden") || !strings.Contains(err.Error(), "1064") {
		t.Fatalf("expected a redacted server error, got %v", err)
	}
	d.Where = routineLoadTestString("id > 0; STOP ROUTINE LOAD FOR other")
	if err := c.CreateRoutineLoad(ctx, d); err == nil {
		t.Fatal("expected to reject a second statement in the WHERE fragment")
	}
}

func TestRoutineLoadGet(t *testing.T) {
	c, mock := materializedViewMock(t)
	const query = "SHOW ROUTINE LOAD FOR `analytics`.`events_ingest`"
	mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{
		"Id", "Name", "TableName", "State", "DataSourceType", "JobProperties", "DataSourceProperties", "CustomProperties",
	}).AddRow("123", "events_ingest", "events", "PAUSED", "KAFKA",
		`{"desireTaskConcurrentNum":"3","maxFilterRatio":"0.25","whereExpr":"id > 0","columnToColumnExpr":"com.starrocks.sql.ast.ImportColumnDesc@feed","columnSeparator":"|","partitions":"p1","rowDelimiter":"\n","enclose":"34"}`,
		`{"brokerList":"broker:9092","topic":"events","currentKafkaPartitions":"0,1","confluent.schema.registry.url":"http://user:******@registry"}`,
		`{"group.id":"ingest-group","sasl.password":"******","token":"unmasked-secret"}`))
	mock.ExpectQuery("SHOW CREATE ROUTINE LOAD `analytics`.`events_ingest`").
		WillReturnRows(sqlmock.NewRows([]string{"Job", "Create Routine Load"}).AddRow("events_ingest",
			"CREATE ROUTINE LOAD analytics.events_ingest on events,\nCOLUMNS (id,payload = lower(raw)),\nTEMPORARY PARTITIONS (p1),\nWHERE id > 0\n"+
				"PROPERTIES\n(\n\"desired_concurrent_number\"=\"3\"\n)\nFROM KAFKA (\"property.token\"=\"unmasked-secret\");"))
	j, err := c.GetRoutineLoad(context.Background(), "analytics", "events_ingest")
	if err != nil {
		t.Fatal(err)
	}
	if j == nil || j.ID != "123" || !j.Paused() || j.Table != "events" || j.Properties["desired_concurrent_number"] != "3" ||
		j.Properties["enclose"] != "\"" || j.ColumnSeparator == nil || *j.ColumnSeparator != "|" ||
		j.Columns == nil || *j.Columns != "id,payload = lower(raw)" || j.TemporaryPartitionsObserved == nil || !*j.TemporaryPartitionsObserved {
		t.Fatalf("unexpected job readback: %+v", j)
	}
	if len(j.SourceProperties) != 3 || j.SourceProperties["property.group.id"] != "ingest-group" {
		t.Fatalf("readback must omit secrets and progress: %#v", j.SourceProperties)
	}

	for _, msg := range []string{
		"Getting analyzing error. Detail message: There is no running job named events_ingest in db analytics. Include history? false, you can try another command.",
		"Getting analyzing error. Detail message: failed to find database by dbFullName analytics.",
	} {
		mock.ExpectQuery(query).WillReturnError(&mysql.MySQLError{Number: 1064, Message: msg})
		if got, err := c.GetRoutineLoad(context.Background(), "analytics", "events_ingest"); got != nil || err != nil {
			t.Fatalf("expected missing job, got %v, %v", got, err)
		}
	}
}

func TestRoutineLoadPropertyCoverage(t *testing.T) {
	for _, tc := range []struct {
		keys    string
		mutable bool
	}{
		{"desired_concurrent_number max_error_number max_filter_ratio max_batch_interval max_batch_rows task_consume_second task_timeout_second jsonpaths json_root strip_outer_array strict_mode timezone pause_on_fatal_parse_error", true},
		{"format partial_update merge_condition trim_space enclose escape log_rejected_record_num warehouse", false},
	} {
		for _, key := range strings.Fields(tc.keys) {
			mutable, supported := routineLoadPropertyMutable[key]
			if !supported || mutable != tc.mutable {
				t.Errorf("wrong support for %q: supported=%t mutable=%t", key, supported, mutable)
			}
		}
	}
}
