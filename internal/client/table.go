package client

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

// ColumnDef holds the definition of a single table column as Terraform sees it.
type ColumnDef struct {
	Name     string
	Type     string
	Nullable bool   // true means NULL is allowed
	Default  string // empty string means no default
	Comment  string
}

// TableDef is the parsed representation of a StarRocks table used in state.
type TableDef struct {
	Database    string
	Name        string
	Engine      string
	KeyType     string
	KeyColumns  []string
	Columns     []ColumnDef
	PartitionBy string
	DistBy      string
	Comment     string
	Properties  map[string]string
}

const tableSchemaChangeTimeout = 5 * time.Minute

// CreateTable executes CREATE TABLE. The caller provides the full column list,
// key description, distribution clause, optional comment, and optional properties.
func (c *Client) CreateTable(db string, t *TableDef) error {
	var colDefs []string
	for _, col := range t.Columns {
		colDefs = append(colDefs, buildColumnDDL(col))
	}

	q := fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s`.`%s` (\n  %s\n)",
		db, t.Name, strings.Join(colDefs, ",\n  "))

	if t.Engine != "" {
		q += "\nENGINE = " + t.Engine
	}
	// The legacy DUPLICATE KEY clause requires a leading column prefix. ORDER BY
	// allows other sort orders; use it to recreate a table with an altered sort key.
	keyType := t.KeyType
	if keyType == "" {
		keyType = "DUPLICATE KEY"
	}
	useOrderBy := strings.EqualFold(keyType, "DUPLICATE KEY") && !hasKeyColumnPrefix(t)
	if len(t.KeyColumns) > 0 && !useOrderBy {
		q += fmt.Sprintf("\n%s (%s)", keyType, quoteTableColumns(t.KeyColumns))
	}
	if t.Comment != "" {
		q += fmt.Sprintf("\nCOMMENT %q", t.Comment)
	}
	if t.PartitionBy != "" {
		q += "\n" + t.PartitionBy
	}
	if t.DistBy != "" {
		q += "\n" + t.DistBy
	}
	if useOrderBy {
		q += "\nORDER BY (" + quoteTableColumns(t.KeyColumns) + ")"
	}
	if len(t.Properties) > 0 {
		var pairs []string
		for k, v := range t.Properties {
			pairs = append(pairs, fmt.Sprintf("%q = %q", k, v))
		}
		sort.Strings(pairs)
		q += "\nPROPERTIES (" + strings.Join(pairs, ", ") + ")"
	}

	_, err := c.DB.Exec(q)
	return err
}

func hasKeyColumnPrefix(t *TableDef) bool {
	if len(t.KeyColumns) > len(t.Columns) {
		return false
	}
	for i, key := range t.KeyColumns {
		if !strings.EqualFold(key, t.Columns[i].Name) {
			return false
		}
	}
	return true
}

func quoteTableIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func quoteTableColumns(columns []string) string {
	quoted := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = quoteTableIdentifier(column)
	}
	return strings.Join(quoted, ", ")
}

// GetTable returns the current column definitions of a table by parsing
// SHOW CREATE TABLE. Returns nil when the table does not exist.
func (c *Client) GetTable(db, name string) (*TableDef, error) {
	return c.getTable(context.Background(), db, name)
}

func (c *Client) getTable(ctx context.Context, db, name string) (*TableDef, error) {
	rows, err := c.DB.QueryContext(ctx, "SHOW CREATE TABLE "+quoteTableIdentifier(db)+"."+quoteTableIdentifier(name))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tableName, createSQL string
	if rows.Next() {
		if err := rows.Scan(&tableName, &createSQL); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if createSQL == "" {
		return nil, nil
	}

	return parseCreateTable(db, createSQL)
}

// AlterTableSortKey changes the sort key without recreating the table. The
// schema change can be asynchronous; only return success after SHOW CREATE
// TABLE reports the requested key, not merely after StarRocks accepts the SQL.
func (c *Client) AlterTableSortKey(ctx context.Context, db, table string, columns []string) error {
	if len(columns) == 0 {
		return fmt.Errorf("a sort key requires at least one column")
	}
	ctx, cancel := context.WithTimeout(ctx, tableSchemaChangeTimeout)
	defer cancel()
	qualified := quoteTableIdentifier(db) + "." + quoteTableIdentifier(table)
	current, err := c.getTable(ctx, db, table)
	if err != nil {
		return fmt.Errorf("read current sort key for %s: %w", qualified, err)
	}
	if current == nil || current.KeyType != "DUPLICATE KEY" {
		return fmt.Errorf("%s is not an existing Duplicate Key table", qualified)
	}
	if slices.Equal(current.KeyColumns, columns) {
		return nil
	}
	// StarRocks interprets ORDER BY listing every column as a physical column
	// reorder, not a sort-key change. Never send that different operation.
	if len(columns) >= len(current.Columns) {
		return fmt.Errorf("the sort key for %s must list fewer than all table columns", qualified)
	}
	if _, err := c.DB.ExecContext(ctx, "ALTER TABLE "+qualified+" ORDER BY ("+quoteTableColumns(columns)+")"); err != nil {
		return err
	}
	return c.waitForTableSchema(ctx, db, table, fmt.Sprintf("sort key %v", columns), func(got *TableDef) bool {
		return slices.Equal(got.KeyColumns, columns)
	})
}

func (c *Client) waitForTableSchema(ctx context.Context, db, table, change string, matches func(*TableDef) bool) error {
	qualified := quoteTableIdentifier(db) + "." + quoteTableIdentifier(table)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		got, err := c.getTable(ctx, db, table)
		if err != nil {
			return fmt.Errorf("read %s while waiting for %s: %w", qualified, change, err)
		}
		if got == nil {
			return fmt.Errorf("table %s disappeared while waiting for %s", qualified, change)
		}
		if matches(got) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s did not report %s; check the StarRocks schema change job: %w", qualified, change, ctx.Err())
		case <-ticker.C:
		}
	}
}

// AlterTableAddColumn issues ALTER TABLE ... ADD COLUMN for a single column.
func (c *Client) AlterTableAddColumn(db, table string, col ColumnDef) error {
	_, err := c.DB.Exec(fmt.Sprintf(
		"ALTER TABLE `%s`.`%s` ADD COLUMN %s",
		db, table, buildColumnDDL(col),
	))
	return err
}

// AlterTableDropColumn issues ALTER TABLE ... DROP COLUMN for a single column.
func (c *Client) AlterTableDropColumn(db, table, column string) error {
	_, err := c.DB.Exec(fmt.Sprintf(
		"ALTER TABLE `%s`.`%s` DROP COLUMN `%s`",
		db, table, column,
	))
	return err
}

// AlterTableModifyColumn issues ALTER TABLE ... MODIFY COLUMN to change
// a column's type, nullability, default, or comment, then waits for its read-back.
func (c *Client) AlterTableModifyColumn(ctx context.Context, db, table string, col ColumnDef) error {
	ctx, cancel := context.WithTimeout(ctx, tableSchemaChangeTimeout)
	defer cancel()
	if _, err := c.DB.ExecContext(ctx, fmt.Sprintf(
		"ALTER TABLE `%s`.`%s` MODIFY COLUMN %s",
		db, table, buildColumnDDL(col),
	)); err != nil {
		return err
	}
	col.Type = normaliseColumnType(col.Type)
	return c.waitForTableSchema(ctx, db, table, fmt.Sprintf("updated column %q", col.Name), func(got *TableDef) bool {
		return slices.Contains(got.Columns, col)
	})
}

// AlterTableComment issues ALTER TABLE ... COMMENT to update the table-level
// comment without recreating the table.
func (c *Client) AlterTableComment(db, table, comment string) error {
	_, err := c.DB.Exec(fmt.Sprintf(
		"ALTER TABLE `%s`.`%s` COMMENT = %q",
		db, table, comment,
	))
	return err
}

// DropTable issues DROP TABLE IF EXISTS.
func (c *Client) DropTable(db, name string) error {
	_, err := c.DB.Exec(fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`%s`", db, name))
	return err
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// buildColumnDDL renders a ColumnDef to a DDL fragment, e.g.:
//
//	`id` INT NOT NULL DEFAULT "0" COMMENT "primary key"
func buildColumnDDL(col ColumnDef) string {
	s := fmt.Sprintf("`%s` %s", col.Name, col.Type)
	if col.Nullable {
		s += " NULL"
	} else {
		s += " NOT NULL"
	}
	if col.Default != "" {
		s += fmt.Sprintf(" DEFAULT %q", col.Default)
	}
	if col.Comment != "" {
		s += fmt.Sprintf(" COMMENT %q", col.Comment)
	}
	return s
}

// parseCreateTable parses the output of SHOW CREATE TABLE into a TableDef.
// It only extracts the column list; other fields (ENGINE, key type, etc.)
// are populated from what StarRocks returns.
func parseCreateTable(db, ddl string) (*TableDef, error) {
	t := &TableDef{Database: db, Properties: make(map[string]string)}

	// Table name
	if m := regexp.MustCompile("CREATE TABLE `([^`]+)`").FindStringSubmatch(ddl); len(m) > 1 {
		t.Name = m[1]
	}

	// ENGINE
	if m := regexp.MustCompile(`(?i)ENGINE\s*=\s*(\w+)`).FindStringSubmatch(ddl); len(m) > 1 {
		t.Engine = m[1]
	}

	// COMMENT at table level (after ENGINE / key desc, before DISTRIBUTED)
	if m := regexp.MustCompile(`(?i)COMMENT\s+"([^"]*)"[\s\n]*(?:DISTRIBUTED|PROPERTIES|$)`).FindStringSubmatch(ddl); len(m) > 1 {
		t.Comment = m[1]
	}

	// DISTRIBUTED BY clause — capture everything up to PROPERTIES or end
	if m := regexp.MustCompile(`(?i)(DISTRIBUTED BY[^\n]+(?:BUCKETS\s+\d+)?)`).FindStringSubmatch(ddl); len(m) > 1 {
		t.DistBy = strings.TrimSpace(m[1])
	}

	// PARTITION BY clause — free-form expression, e.g.
	// "PARTITION BY date_trunc('day', `timestamp`)"
	// It appears after the ENGINE/key block and before DISTRIBUTED BY.
	if m := regexp.MustCompile(`(?i)(PARTITION BY[^\n]+)`).FindStringSubmatch(ddl); len(m) > 1 {
		t.PartitionBy = strings.TrimSpace(m[1])
	}

	// Key type and key columns
	if m := regexp.MustCompile(`(?im)^[ \t]*(DUPLICATE KEY|AGGREGATE KEY|UNIQUE KEY|PRIMARY KEY)[ \t]*\(([^)]*)\)`).FindStringSubmatch(ddl); len(m) > 2 {
		t.KeyType = strings.ToUpper(strings.TrimSpace(m[1]))
		t.KeyColumns = parseTableKeyColumns(m[2])
	}
	// For Duplicate Key tables, ORDER BY is the effective sort key and takes
	// precedence over the legacy DUPLICATE KEY clause. For other table types,
	// continue reporting their actual key columns, not the separate sort key.
	if t.KeyType == "" || t.KeyType == "DUPLICATE KEY" {
		if m := regexp.MustCompile(`(?im)^[ \t]*ORDER[ \t]+BY[ \t]*\(([^)]*)\)`).FindStringSubmatch(ddl); len(m) > 1 {
			t.KeyType = "DUPLICATE KEY"
			t.KeyColumns = parseTableKeyColumns(m[1])
		}
	}

	// PROPERTIES block
	if m := regexp.MustCompile(`(?i)PROPERTIES\s*\(([^)]+)\)`).FindStringSubmatch(ddl); len(m) > 1 {
		re := regexp.MustCompile(`"([^"]+)"\s*=\s*"([^"]*)"`)
		for _, pair := range re.FindAllStringSubmatch(m[1], -1) {
			t.Properties[pair[1]] = pair[2]
		}
	}

	// Columns — extract the block between the first ( and the matching )
	// then parse line by line.
	colBlock := extractColumnBlock(ddl)
	for _, line := range strings.Split(colBlock, "\n") {
		col, ok := parseColumnLine(line)
		if !ok {
			continue
		}
		t.Columns = append(t.Columns, col)
	}

	return t, nil
}

func parseTableKeyColumns(list string) []string {
	var columns []string
	for _, token := range regexp.MustCompile("`(?:``|[^`])*`|[^`,]+").FindAllString(list, -1) {
		if token = strings.TrimSpace(token); token != "" {
			if strings.HasPrefix(token, "`") && strings.HasSuffix(token, "`") {
				token = strings.ReplaceAll(token[1:len(token)-1], "``", "`")
			}
			columns = append(columns, token)
		}
	}
	return columns
}

// extractColumnBlock returns the text inside the outermost parentheses of the
// CREATE TABLE statement (i.e., the column/index definitions block).
func extractColumnBlock(ddl string) string {
	start := strings.Index(ddl, "(")
	if start < 0 {
		return ""
	}
	depth := 0
	for i := start; i < len(ddl); i++ {
		switch ddl[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return ddl[start+1 : i]
			}
		}
	}
	return ""
}

// parseColumnLine parses a single line from the column block of SHOW CREATE TABLE.
// Returns false for lines that define indexes, keys, or are empty.
//
// StarRocks output example:
//
//	`id` int(11) NOT NULL COMMENT "pk"
//	`name` varchar(128) NULL DEFAULT "anon" COMMENT ""
func parseColumnLine(line string) (ColumnDef, bool) {
	line = strings.TrimSpace(line)
	// Skip empty lines, index definitions, and key definitions
	if line == "" ||
		strings.HasPrefix(strings.ToUpper(line), "INDEX") ||
		strings.HasPrefix(strings.ToUpper(line), "UNIQUE") ||
		strings.HasPrefix(strings.ToUpper(line), "PRIMARY") ||
		strings.HasPrefix(strings.ToUpper(line), "KEY") {
		return ColumnDef{}, false
	}
	// Must start with a backtick-quoted name
	if !strings.HasPrefix(line, "`") {
		return ColumnDef{}, false
	}

	// Strip trailing comma
	line = strings.TrimRight(line, ",")

	col := ColumnDef{Nullable: true} // StarRocks default

	// Name
	nameEnd := strings.Index(line[1:], "`")
	if nameEnd < 0 {
		return ColumnDef{}, false
	}
	col.Name = line[1 : nameEnd+1]
	rest := strings.TrimSpace(line[nameEnd+2:])

	// Comment (greedy from the end)
	if m := regexp.MustCompile(`COMMENT\s+"([^"]*)"\s*$`).FindStringSubmatchIndex(rest); m != nil {
		col.Comment = rest[m[2]:m[3]]
		rest = strings.TrimSpace(rest[:m[0]])
	}

	// Default value
	if m := regexp.MustCompile(`DEFAULT\s+"([^"]*)"\s*$`).FindStringSubmatchIndex(rest); m != nil {
		col.Default = rest[m[2]:m[3]]
		rest = strings.TrimSpace(rest[:m[0]])
	}

	// Nullability
	upperRest := strings.ToUpper(rest)
	if strings.HasSuffix(upperRest, "NOT NULL") {
		col.Nullable = false
		rest = strings.TrimSpace(rest[:len(rest)-8])
	} else if strings.HasSuffix(upperRest, "NULL") {
		col.Nullable = true
		rest = strings.TrimSpace(rest[:len(rest)-4])
	}

	// Whatever remains is the type
	col.Type = normaliseColumnType(strings.TrimSpace(rest))
	if col.Type == "" {
		return ColumnDef{}, false
	}

	return col, true
}

// normaliseColumnType converts a type string returned by StarRocks
// (e.g. "bigint(20)", "varchar(1024)", "tinyint(4)") to the canonical form
// the user writes in config (e.g. "BIGINT", "VARCHAR(1024)", "TINYINT").
//
// Rules:
//  1. Uppercase the whole string.
//  2. For integer types that StarRocks annotates with a display-width suffix
//     (TINYINT, SMALLINT, INT, BIGINT, LARGEINT) the suffix is meaningless and
//     is stripped so the value matches what the user wrote.
func normaliseColumnType(t string) string {
	t = strings.ToUpper(strings.TrimSpace(t))

	// Strip display-width from fixed-width integer types.
	displayWidthIntegers := regexp.MustCompile(
		`^(TINYINT|SMALLINT|INT|BIGINT|LARGEINT)\(\d+\)$`,
	)
	if m := displayWidthIntegers.FindStringSubmatch(t); len(m) > 1 {
		return m[1]
	}

	return t
}
