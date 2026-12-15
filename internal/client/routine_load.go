package client

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// RoutineLoadDef corresponds to the CREATE/ALTER clauses. On read, properties
// that are not observable (credentials and initial offsets) are not returned.
type RoutineLoadDef struct {
	Database, Name, Table, SourceType string
	Properties, SourceProperties      map[string]string
	ColumnSeparator, RowDelimiter     *string
	Columns, Where                    *string
	Partitions                        []string
	TemporaryPartitions               bool
}

type RoutineLoadJob struct {
	RoutineLoadDef
	ID, Status                  string
	ColumnsUnobservable         bool
	TemporaryPartitionsObserved *bool
}

func (j *RoutineLoadJob) Paused() bool { return j.Status == "PAUSED" }

// The 4.1.1 Create/AlterRoutineLoadStmt allowlists differ. max_batch_size
// is accepted by the parser but deprecated and ignored by the server.
var routineLoadPropertyMutable = map[string]bool{
	"desired_concurrent_number": true, "max_error_number": true,
	"max_filter_ratio": true, "max_batch_interval": true, "max_batch_rows": true,
	"task_consume_second": true, "task_timeout_second": true,
	"jsonpaths": true, "json_root": true, "strip_outer_array": true,
	"strict_mode": true, "timezone": true, "pause_on_fatal_parse_error": true,
	"format": false, "partial_update": false, "merge_condition": false,
	"trim_space": false, "enclose": false, "escape": false,
	"log_rejected_record_num": false, "warehouse": false,
}

var routineLoadSourcePropertyMutable = map[string]map[string]bool{
	"KAFKA": {
		"kafka_broker_list": true, "kafka_topic": false, "kafka_partitions": false,
		"kafka_offsets": true, "confluent.schema.registry.url": true,
	},
	"PULSAR": {
		"pulsar_service_url": false, "pulsar_topic": false, "pulsar_subscription": false,
		"pulsar_partitions": false, "pulsar_initial_positions": true,
	},
}

func RoutineLoadPropertyMutable(key string) bool { return routineLoadPropertyMutable[key] }

func RoutineLoadSourcePropertyMutable(sourceType, key string) bool {
	return strings.HasPrefix(key, "property.") || routineLoadSourcePropertyMutable[sourceType][key]
}

// RoutineLoadSourcePositionKeys returns the partition/position pair to send
// together when applying a seek. Changing the partition assignment itself
// requires replacement; ALTER only seeks within the job's existing partitions.
func RoutineLoadSourcePositionKeys(sourceType string) (string, string) {
	if sourceType == "PULSAR" {
		return "pulsar_partitions", "pulsar_initial_positions"
	}
	return "kafka_partitions", "kafka_offsets"
}

func ValidateRoutineLoadDefinition(d RoutineLoadDef) error {
	if err := validateRoutineLoadClauses(d); err != nil {
		return err
	}
	for key := range d.Properties {
		if _, ok := routineLoadPropertyMutable[key]; !ok {
			return fmt.Errorf("unsupported routine load job property %q", key)
		}
	}
	supported := routineLoadSourcePropertyMutable[d.SourceType]
	if supported == nil {
		return errors.New("source_type must be KAFKA or PULSAR")
	}
	for key := range d.SourceProperties {
		if _, ok := supported[key]; !ok && (!strings.HasPrefix(key, "property.") || key == "property.") {
			return fmt.Errorf("unsupported %s routine load source property %q", d.SourceType, key)
		}
	}
	required := []string{"kafka_broker_list", "kafka_topic"}
	if d.SourceType == "PULSAR" {
		required = []string{"pulsar_service_url", "pulsar_topic", "pulsar_subscription"}
	} else if strings.EqualFold(d.Properties["format"], "avro") {
		required = append(required, "confluent.schema.registry.url")
	}
	for _, key := range required {
		if strings.TrimSpace(d.SourceProperties[key]) == "" {
			return fmt.Errorf("%s source requires %q", d.SourceType, key)
		}
	}
	partitions, position := RoutineLoadSourcePositionKeys(d.SourceType)
	if _, ok := d.SourceProperties[position]; ok && strings.TrimSpace(d.SourceProperties[partitions]) == "" {
		return fmt.Errorf("%s requires %s", position, partitions)
	}
	return nil
}

func validateRoutineLoadClauses(d RoutineLoadDef) error {
	for _, field := range []struct {
		name string
		text *string
	}{{"columns", d.Columns}, {"where", d.Where}} {
		if field.text == nil {
			continue
		}
		text := strings.TrimSpace(*field.text)
		tokens, err := scanStarRocksSQL(text)
		if err != nil || len(tokens) == 0 || strings.HasSuffix(text, ";") {
			return fmt.Errorf("%s must be a single non-empty SQL fragment with balanced parentheses and no statement terminator", field.name)
		}
		if field.name == "where" {
			for _, token := range tokens {
				if token.depth == 0 && (strings.EqualFold(token.text, "FROM") || strings.EqualFold(token.text, "PROPERTIES") || token.text == ",") {
					return errors.New("where must be a predicate without trailing load clauses")
				}
			}
		}
	}
	if d.TemporaryPartitions && len(d.Partitions) == 0 {
		return errors.New("temporary_partitions requires partitions")
	}
	for _, name := range d.Partitions {
		if name == "" || strings.ContainsRune(name, 0) {
			return errors.New("partition names must be non-empty and contain no NUL")
		}
	}
	return nil
}

func routineLoadLabel(database, name string) string {
	return quoteTableIdentifier(database) + "." + quoteTableIdentifier(name)
}

func routineLoadPairs(properties map[string]string) string {
	pairs := make([]string, 0, len(properties))
	for k, v := range properties {
		pairs = append(pairs, quoteStarRocksString(k)+" = "+quoteStarRocksString(v))
	}
	sort.Strings(pairs)
	return "(" + strings.Join(pairs, ", ") + ")"
}

func routineLoadClauses(d RoutineLoadDef) string {
	var clauses []string
	if d.ColumnSeparator != nil {
		clauses = append(clauses, "COLUMNS TERMINATED BY "+quoteStarRocksString(*d.ColumnSeparator))
	}
	if d.RowDelimiter != nil {
		clauses = append(clauses, "ROWS TERMINATED BY "+quoteStarRocksString(*d.RowDelimiter))
	}
	if d.Columns != nil {
		clauses = append(clauses, "COLUMNS ("+*d.Columns+"\n)")
	}
	if len(d.Partitions) > 0 {
		names := make([]string, 0, len(d.Partitions))
		for _, name := range d.Partitions {
			names = append(names, quoteTableIdentifier(name))
		}
		prefix := "PARTITIONS"
		if d.TemporaryPartitions {
			prefix = "TEMPORARY PARTITIONS"
		}
		clauses = append(clauses, prefix+" ("+strings.Join(names, ", ")+")")
	}
	if d.Where != nil {
		clauses = append(clauses, "WHERE "+*d.Where)
	}
	var parts []string
	if len(clauses) > 0 {
		parts = append(parts, strings.Join(clauses, ",\n"))
	}
	if len(d.Properties) > 0 {
		parts = append(parts, "PROPERTIES "+routineLoadPairs(d.Properties))
	}
	if len(d.SourceProperties) > 0 {
		parts = append(parts, "FROM "+d.SourceType+" "+routineLoadPairs(d.SourceProperties))
	}
	return strings.Join(parts, "\n")
}

func (c *Client) CreateRoutineLoad(ctx context.Context, d RoutineLoadDef) error {
	if err := ValidateRoutineLoadDefinition(d); err != nil {
		return err
	}
	prefix := "CREATE ROUTINE LOAD " + routineLoadLabel(d.Database, d.Name) + " ON " + quoteTableIdentifier(d.Table)
	return c.execRoutineLoad(ctx, prefix+"\n"+routineLoadClauses(d), len(d.SourceProperties) > 0)
}

// AlterRoutineLoad applies a patch to a job already in PAUSED state.
func (c *Client) AlterRoutineLoad(ctx context.Context, d RoutineLoadDef) error {
	if err := validateRoutineLoadClauses(d); err != nil {
		return err
	}
	if routineLoadSourcePropertyMutable[d.SourceType] == nil {
		return errors.New("source_type must be KAFKA or PULSAR")
	}
	partitionKey, _ := RoutineLoadSourcePositionKeys(d.SourceType)
	for k := range d.SourceProperties {
		if k != partitionKey && !RoutineLoadSourcePropertyMutable(d.SourceType, k) {
			return fmt.Errorf("source property %q cannot be altered", k)
		}
	}
	for k := range d.Properties {
		if !RoutineLoadPropertyMutable(k) {
			return fmt.Errorf("job property %q cannot be altered", k)
		}
	}
	sql := routineLoadClauses(d)
	if sql == "" {
		return nil
	}
	return c.execRoutineLoad(ctx, "ALTER ROUTINE LOAD FOR "+routineLoadLabel(d.Database, d.Name)+"\n"+sql, len(d.SourceProperties) > 0)
}

// Some StarRocks analyzer errors echo the entire SQL (including source
// credentials). Never return raw error messages for a source-property DDL.
func (c *Client) execRoutineLoad(ctx context.Context, sql string, hasSourceProperties bool) error {
	_, err := c.DB.ExecContext(ctx, sql)
	if err != nil && hasSourceProperties {
		var serverErr *mysql.MySQLError
		if errors.As(err, &serverErr) {
			return fmt.Errorf("StarRocks rejected Routine Load DDL (error %d); check the job and source settings. Server detail suppressed because it may contain source credentials", serverErr.Number)
		}
	}
	return err
}

func (c *Client) PauseRoutineLoad(ctx context.Context, database, name string) error {
	return c.execRoutineLoad(ctx, "PAUSE ROUTINE LOAD FOR "+routineLoadLabel(database, name), false)
}

func (c *Client) ResumeRoutineLoad(ctx context.Context, database, name string) error {
	return c.execRoutineLoad(ctx, "RESUME ROUTINE LOAD FOR "+routineLoadLabel(database, name), false)
}

func (c *Client) StopRoutineLoad(ctx context.Context, database, name string) error {
	err := c.execRoutineLoad(ctx, "STOP ROUTINE LOAD FOR "+routineLoadLabel(database, name), false)
	if routineLoadMissing(err, database, name) {
		return nil
	}
	return err
}

func routineLoadMissing(err error, database, name string) bool {
	var se *mysql.MySQLError
	if !errors.As(err, &se) {
		return false
	}
	switch se.Number {
	case 1049, 5501:
		return true
	case 1064:
		msg := strings.ToLower(se.Message)
		return strings.Contains(msg, strings.ToLower("There is no running job named "+name+" in db "+database+". Include history? false")) ||
			msg == strings.ToLower("Getting analyzing error. Detail message: Database "+database+" does not exist.") ||
			msg == strings.ToLower("Getting analyzing error. Detail message: failed to find database by dbFullName "+database+".")
	}
	return false
}

// GetRoutineLoad uses SHOW rather than SHOW CREATE: it supports both source
// types, exposes row delimiters, and does not depend on parsing generated DDL.
// Non-current (STOPPED/CANCELLED) jobs are intentionally not requested.
func (c *Client) GetRoutineLoad(ctx context.Context, database, name string) (*RoutineLoadJob, error) {
	rows, err := c.DB.QueryContext(ctx, "SHOW ROUTINE LOAD FOR "+routineLoadLabel(database, name))
	if routineLoadMissing(err, database, name) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		args := make([]any, len(columns))
		for i := range values {
			args[i] = &values[i]
		}
		if err := rows.Scan(args...); err != nil {
			return nil, err
		}
		fields := make(map[string]string, len(columns))
		for i, col := range columns {
			fields[strings.ToLower(col)] = values[i].String
		}
		if fields["name"] == name && fields["state"] != "STOPPED" && fields["state"] != "CANCELLED" {
			job, err := routineLoadFromShow(database, name, fields)
			if err != nil {
				return nil, err
			}
			if job.SourceType == "KAFKA" && (job.ColumnsUnobservable || len(job.Partitions) > 0) {
				if err := rows.Close(); err != nil {
					return nil, err
				}
				if err := c.readKafkaRoutineLoadClauses(ctx, job); err != nil {
					return nil, err
				}
			}
			return job, nil
		}
	}
	return nil, rows.Err()
}

var routineLoadJobAliases = map[string]string{
	"desired_concurrent_number": "desireTaskConcurrentNum", "max_error_number": "maxErrorNum",
	"max_filter_ratio": "maxFilterRatio", "max_batch_interval": "maxBatchIntervalS", "max_batch_rows": "maxBatchRows",
	"task_consume_second": "taskConsumeSecond", "task_timeout_second": "taskTimeoutSecond",
}

var routineLoadObservableCustomKeys = []string{
	"group.id", "kafka_default_offsets", "pulsar_default_initial_position", "security.protocol", "sasl.mechanism",
}

func routineLoadFromShow(database, name string, fields map[string]string) (*RoutineLoadJob, error) {
	j := &RoutineLoadJob{
		ID: fields["id"], Status: fields["state"],
		RoutineLoadDef: RoutineLoadDef{
			Database: database, Name: name, Table: fields["tablename"], SourceType: fields["datasourcetype"],
			Properties: map[string]string{}, SourceProperties: map[string]string{},
		},
	}
	if j.ID == "" || j.Status == "" || j.Table == "" || routineLoadSourcePropertyMutable[j.SourceType] == nil {
		return nil, errors.New("SHOW ROUTINE LOAD did not return the expected job metadata")
	}
	var props, source, custom map[string]string
	for col, target := range map[string]*map[string]string{
		"jobproperties": &props, "datasourceproperties": &source, "customproperties": &custom,
	} {
		if raw := fields[col]; raw != "" && raw != "NULL" {
			if err := json.Unmarshal([]byte(raw), target); err != nil {
				return nil, fmt.Errorf("SHOW ROUTINE LOAD returned invalid %s JSON", col)
			}
		}
	}
	for k := range routineLoadPropertyMutable {
		col := k
		if alias, ok := routineLoadJobAliases[k]; ok {
			col = alias
		}
		if v, ok := props[col]; ok && v != "null" {
			switch k {
			case "enclose", "escape":
				// SHOW serializes the one-byte CSV character as a signed byte.
				if n, err := strconv.ParseInt(v, 10, 8); err == nil {
					v = string([]byte{byte(n)})
				}
			}
			j.Properties[k] = v
		}
	}
	if v := fields["warehouse"]; v != "" && v != "NULL" {
		j.Properties["warehouse"] = v
	}

	switch j.SourceType {
	case "KAFKA":
		j.SourceProperties["kafka_broker_list"] = source["brokerList"]
		j.SourceProperties["kafka_topic"] = source["topic"]
	case "PULSAR":
		j.SourceProperties["pulsar_service_url"] = source["serviceUrl"]
		j.SourceProperties["pulsar_topic"] = source["topic"]
		j.SourceProperties["pulsar_subscription"] = source["subscription"]
	}
	for _, key := range routineLoadObservableCustomKeys {
		if v, ok := custom[key]; ok && v != "******" {
			j.SourceProperties["property."+key] = v
		}
	}

	for key, dest := range map[string]**string{
		"columnSeparator": &j.ColumnSeparator, "rowDelimiter": &j.RowDelimiter,
		"columnToColumnExpr": &j.Columns, "whereExpr": &j.Where,
	} {
		if v, ok := props[key]; ok && v != "*" {
			*dest = &v
		}
	}
	if v := props["partitions"]; v != "" && v != "*" {
		j.Partitions = strings.Split(v, ",")
	}
	// In 4.1.1, JobProperties may render Java object identities instead
	// of column mappings. SHOW CREATE repairs this for Kafka, but does
	// not support Pulsar; never mistake the placeholder for SQL drift.
	if j.Columns != nil && strings.Contains(*j.Columns, "com.starrocks.sql.ast.ImportColumnDesc@") {
		j.Columns, j.ColumnsUnobservable = nil, true
	}
	return j, nil
}

func (c *Client) readKafkaRoutineLoadClauses(ctx context.Context, job *RoutineLoadJob) error {
	var name, ddl string
	err := c.DB.QueryRowContext(ctx, "SHOW CREATE ROUTINE LOAD "+routineLoadLabel(job.Database, job.Name)).Scan(&name, &ddl)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return errors.New("unable to read SHOW CREATE ROUTINE LOAD for column mappings and destination partition type")
	}
	// Only tokenize the load clauses. The remaining DDL can contain client
	// options or connection credentials and must not be returned or stored.
	head, _, ok := strings.Cut(ddl, "\nPROPERTIES\n(\n\"desired_concurrent_number\"=")
	if !ok {
		return nil
	}
	tokens, err := scanStarRocksSQL(head)
	if err != nil {
		return nil // keep configured write-only values for unknown renderings
	}
	for i := 0; i+1 < len(tokens); i++ {
		if tokens[i].depth != 0 {
			continue
		}
		switch strings.ToUpper(tokens[i].text) {
		case "WHERE":
			return nil // only inspect actual load clauses, not the predicate
		case "PARTITION", "PARTITIONS":
			temporary := i > 0 && strings.EqualFold(tokens[i-1].text, "TEMPORARY")
			job.TemporaryPartitionsObserved = &temporary
		case "COLUMNS":
			if tokens[i+1].text != "(" {
				continue
			}
			for _, tok := range tokens[i+2:] {
				if tok.text == ")" && tok.depth == 0 {
					mapping := strings.TrimSpace(head[tokens[i+1].end:tok.start])
					job.Columns, job.ColumnsUnobservable = &mapping, false
					break
				}
			}
		}
	}
	return nil
}

// RoutineLoadExpressionsEqual ignores whitespace, identifier quoting and
// redundant outer parentheses in the server's rendering of a predicate.
func RoutineLoadExpressionsEqual(a, b string) bool {
	tokens := func(s string) ([]string, error) {
		t, err := scanStarRocksSQL(strings.TrimSpace(s))
		if err != nil {
			return nil, err
		}
		for len(t) >= 2 && t[0].text == "(" && t[len(t)-1].text == ")" {
			encloses := true
			for _, inner := range t[1 : len(t)-1] {
				if inner.depth == t[0].depth {
					encloses = false
					break
				}
			}
			if !encloses {
				break
			}
			t = t[1 : len(t)-1]
		}
		out := make([]string, 0, len(t))
		for _, tok := range t {
			v := tok.text
			if v[0] == '`' {
				v = strings.ReplaceAll(v[1:len(v)-1], "``", "`")
			}
			if v != "" && v[0] != '\'' && v[0] != '"' {
				v = strings.ToLower(v)
			}
			out = append(out, v)
		}
		return out, nil
	}
	x, errX := tokens(a)
	y, errY := tokens(b)
	return errX == nil && errY == nil && slices.Equal(x, y)
}
