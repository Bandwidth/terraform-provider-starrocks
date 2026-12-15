package client

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

// showCreateTable returns empty strings when the named object is absent.
// SHOW CREATE TABLE distinguishes logical views from materialized views;
// SHOW CREATE VIEW may render a materialized view as a logical view.
func (c *Client) showCreateTable(ctx context.Context, db, name string) (string, string, error) {
	rows, err := c.DB.QueryContext(ctx, "SHOW CREATE TABLE "+quoteTableIdentifier(db)+"."+quoteTableIdentifier(name))
	if isTableNotFound(err, name) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	defer rows.Close()

	if !rows.Next() {
		return "", "", rows.Err()
	}
	columns, err := rows.Columns()
	if err != nil {
		return "", "", err
	}
	if len(columns) < 2 {
		return "", "", fmt.Errorf("SHOW CREATE TABLE returned %d columns, expected at least two", len(columns))
	}
	var actualName, ddl string
	args := []any{&actualName, &ddl}
	// A regular logical view may have additional charset/collation columns.
	for len(args) < len(columns) {
		args = append(args, new(sql.RawBytes))
	}
	if err := rows.Scan(args...); err != nil {
		return "", "", err
	}

	return actualName, ddl, nil
}

func isTableNotFound(err error, name string) bool {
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
