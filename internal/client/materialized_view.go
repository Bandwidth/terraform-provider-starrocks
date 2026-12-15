package client

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/go-sql-driver/mysql"
)

const createMaterializedViewPrefix = "CREATE MATERIALIZED VIEW "

type MaterializedViewDef struct {
	Definition      string // DDL after the view name
	CreateStatement string // full server-rendered DDL
}

func qualifiedMaterializedView(database, name string) string {
	return quoteTableIdentifier(database) + "." + quoteTableIdentifier(name)
}

// CreateMaterializedView creates a new asynchronous view. It does not adopt an
// existing object with the same name or wait for a background data refresh.
func (c *Client) CreateMaterializedView(ctx context.Context, database, name, definition, schedule string, properties map[string]string) error {
	definition, err := BuildMaterializedViewDefinition(definition, schedule, properties)
	if err != nil {
		return err
	}
	_, err = c.DB.ExecContext(ctx, createMaterializedViewPrefix+qualifiedMaterializedView(database, name)+" "+definition)
	return err
}

// GetMaterializedView uses SHOW CREATE TABLE to look up an exact, qualified
// name. Unlike SHOW CREATE MATERIALIZED VIEW this does not also match rollup
// indexes (StarRocks synchronous materialized views).
func (c *Client) GetMaterializedView(ctx context.Context, database, name string) (*MaterializedViewDef, error) {
	rows, err := c.DB.QueryContext(ctx, "SHOW CREATE TABLE "+qualifiedMaterializedView(database, name))
	if isMaterializedViewNotFound(err, name) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if !rows.Next() {
		return nil, rows.Err()
	}
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if len(columns) < 2 {
		return nil, fmt.Errorf("SHOW CREATE TABLE returned %d columns, expected at least two", len(columns))
	}
	var actualName, ddl string
	args := []any{&actualName, &ddl}
	// A regular logical view may have additional charset/collation columns.
	for len(args) < len(columns) {
		args = append(args, new(sql.RawBytes))
	}
	if err := rows.Scan(args...); err != nil {
		return nil, err
	}

	body, isMV := strings.CutPrefix(ddl, createMaterializedViewPrefix)
	if !isMV {
		return nil, nil
	}
	// StarRocks renders the view name without the database qualifier.
	body, ok := strings.CutPrefix(body, quoteTableIdentifier(actualName))
	if !ok || strings.TrimSpace(body) == "" {
		return nil, fmt.Errorf("unexpected SHOW CREATE TABLE output for materialized view %q", actualName)
	}
	return &MaterializedViewDef{
		Definition:      strings.TrimSpace(body),
		CreateStatement: ddl,
	}, nil
}

func (c *Client) DropMaterializedView(ctx context.Context, database, name string) error {
	// DROP MATERIALIZED VIEW can also drop a synchronous rollup. Verify the
	// object type first, including when Terraform is run with -refresh=false.
	mv, err := c.GetMaterializedView(ctx, database, name)
	if err != nil || mv == nil {
		return err
	}
	_, err = c.DB.ExecContext(ctx, "DROP MATERIALIZED VIEW IF EXISTS "+qualifiedMaterializedView(database, name))
	if isMaterializedViewNotFound(err, name) {
		return nil
	}
	return err
}

func isMaterializedViewNotFound(err error, name string) bool {
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	switch mysqlErr.Number {
	case 1049, 1051, 1146, 5501: // unknown database or table
		return true
	case 1064:
		// StarRocks 4.1.1 uses this generic code for a missing object in
		// SHOW CREATE TABLE. Don't swallow other analyzer/syntax errors.
		return mysqlErr.Message == "Getting analyzing error. Detail message: Table "+name+" is not found."
	default:
		return false
	}
}

// AlterMaterializedView changes the refresh scheme and mutable properties
// without recreating the view. Property changes use one server-side SET.
func (c *Client) AlterMaterializedView(ctx context.Context, database, name, schedule string, properties map[string]string) error {
	prefix := "ALTER MATERIALIZED VIEW " + qualifiedMaterializedView(database, name)
	if schedule != "" {
		normalized, err := NormalizeMaterializedViewSchedule(schedule)
		if err != nil {
			return err
		}
		if _, err := c.DB.ExecContext(ctx, prefix+" REFRESH "+normalized); err != nil {
			return fmt.Errorf("altering refresh schedule: %w", err)
		}
	}
	if len(properties) != 0 {
		pairs := make([]string, 0, len(properties))
		for k, v := range properties {
			pairs = append(pairs, quoteStarRocksString(k)+" = "+quoteStarRocksString(v))
		}
		sort.Strings(pairs)
		if _, err := c.DB.ExecContext(ctx, prefix+" SET ("+strings.Join(pairs, ", ")+")"); err != nil {
			return fmt.Errorf("altering materialized view properties: %w", err)
		}
	}
	return nil
}
