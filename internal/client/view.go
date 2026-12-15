package client

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

const createViewPrefix = "CREATE VIEW "

type ViewColumn struct {
	Name    string
	Comment string
}

type ViewDef struct {
	Query           string
	Columns         []ViewColumn
	Comment         string
	Security        string
	CreateStatement string
}

func ValidViewSecurity(security string) bool { return security == "NONE" || security == "INVOKER" }

func normalizeViewQuery(query string) (string, error) {
	sql := strings.TrimSpace(query)
	tokens, err := scanStarRocksSQL(sql)
	if err != nil {
		return "", fmt.Errorf("view query must be a single query: %w", err)
	}
	if len(tokens) == 0 {
		return "", errors.New("view query cannot be empty")
	}
	switch strings.ToUpper(tokens[0].text) {
	case "SELECT", "WITH", "(":
		return strings.TrimSpace(strings.TrimSuffix(sql, ";")), nil
	default:
		return "", errors.New("view query must be a SELECT query, without CREATE VIEW or AS")
	}
}

func ValidateViewQuery(query string) error {
	_, err := normalizeViewQuery(query)
	return err
}

func buildViewSQL(prefix, database, name string, view ViewDef, includeSecurity bool) (string, error) {
	query, err := normalizeViewQuery(view.Query)
	if err != nil {
		return "", err
	}
	if view.Security != "" && !ValidViewSecurity(view.Security) {
		return "", errors.New("view security must be NONE or INVOKER")
	}
	sql := prefix + quoteTableIdentifier(database) + "." + quoteTableIdentifier(name)
	if len(view.Columns) > 0 {
		columns := make([]string, 0, len(view.Columns))
		for _, column := range view.Columns {
			col := quoteTableIdentifier(column.Name)
			if column.Comment != "" {
				col += " COMMENT " + quoteStarRocksString(column.Comment)
			}
			columns = append(columns, col)
		}
		sql += " (" + strings.Join(columns, ", ") + ")"
	}
	// Always send the comment for OR REPLACE so an empty value clears it.
	if view.Comment != "" || prefix == "CREATE OR REPLACE VIEW " {
		sql += " COMMENT " + quoteStarRocksString(view.Comment)
	}
	if includeSecurity && view.Security != "" {
		sql += " SECURITY " + view.Security
	}
	return sql + " AS " + query, nil
}

func (c *Client) CreateView(ctx context.Context, database, name string, view ViewDef) error {
	q, err := buildViewSQL(createViewPrefix, database, name, view, true)
	if err != nil {
		return err
	}
	_, err = c.DB.ExecContext(ctx, q)
	return err
}

// UpdateView changes the definition without dropping the view. Plain ALTER
// VIEW ... AS clears the view comment in 4.1.1, so use OR REPLACE to manage
// the query, column declarations and comment together. Security is altered
// separately: OR REPLACE preserves an existing view's security mode.
func (c *Client) UpdateView(ctx context.Context, database, name string, view ViewDef, definitionChanged, securityChanged bool) error {
	if securityChanged && !ValidViewSecurity(view.Security) {
		return errors.New("view security must be NONE or INVOKER")
	}
	var definition string
	if definitionChanged {
		// Do not use OR REPLACE to silently create a missing view when a
		// saved plan is applied after out-of-band deletion.
		existing, err := c.GetView(ctx, database, name)
		if err != nil {
			return err
		}
		if existing == nil {
			return fmt.Errorf("logical view %q.%q no longer exists; refresh before updating", database, name)
		}
		definition, err = buildViewSQL("CREATE OR REPLACE VIEW ", database, name, view, false)
		if err != nil {
			return err
		}
	}
	setSecurity := func() error {
		q := "ALTER VIEW " + quoteTableIdentifier(database) + "." + quoteTableIdentifier(name) + " SET SECURITY " + view.Security
		if _, err := c.DB.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("updating view security: %w", err)
		}
		return nil
	}
	// Tighten security before updating the query. Relax it only after the
	// new definition is in place.
	if securityChanged && view.Security == "INVOKER" {
		if err := setSecurity(); err != nil {
			return err
		}
	}
	if definitionChanged {
		if _, err := c.DB.ExecContext(ctx, definition); err != nil {
			return fmt.Errorf("updating view definition: %w", err)
		}
	}
	if securityChanged && view.Security == "NONE" {
		return setSecurity()
	}
	return nil
}

func (c *Client) GetView(ctx context.Context, database, name string) (*ViewDef, error) {
	_, ddl, err := c.showCreateTable(ctx, database, name)
	if err != nil || !strings.HasPrefix(ddl, createViewPrefix) {
		return nil, err
	}
	return ParseViewDDL(ddl)
}

func (c *Client) DropView(ctx context.Context, database, name string) error {
	q := "DROP VIEW IF EXISTS " + quoteTableIdentifier(database) + "." + quoteTableIdentifier(name)
	_, err := c.DB.ExecContext(ctx, q)
	var serverErr *mysql.MySQLError
	// DROP VIEW cannot drop a table or materialized view. If the name was
	// reused by such an object, the original logical view is already gone.
	if isTableNotFound(err, name) || errors.As(err, &serverErr) && serverErr.Number == 1347 {
		return nil
	}
	return err
}

// ParseViewDDL parses StarRocks's SHOW CREATE TABLE output for a logical
// view. Only the header is interpreted; the SELECT itself remains opaque.
func ParseViewDDL(ddl string) (*ViewDef, error) {
	body, ok := strings.CutPrefix(strings.TrimSpace(ddl), createViewPrefix)
	if !ok {
		return nil, errors.New("expected StarRocks CREATE VIEW metadata")
	}
	tokens, err := scanStarRocksSQL(body)
	if err != nil {
		return nil, fmt.Errorf("unable to parse view metadata: %w", err)
	}
	if len(tokens) < 3 {
		return nil, errors.New("incomplete CREATE VIEW metadata")
	}

	view := &ViewDef{CreateStatement: ddl, Security: "NONE"}
	i := 1 // SHOW CREATE renders a single, unqualified view name.
	if tokens[i].text == "(" {
		view.Columns, i, err = parseViewColumns(tokens, i+1)
		if err != nil {
			return nil, err
		}
	}
	for i+1 < len(tokens) {
		switch strings.ToUpper(tokens[i].text) {
		case "COMMENT":
			view.Comment, ok = unquoteStarRocksString(tokens[i+1].text)
			if !ok {
				return nil, errors.New("invalid view comment in CREATE VIEW metadata")
			}
		case "SECURITY":
			view.Security = strings.ToUpper(tokens[i+1].text)
			if !ValidViewSecurity(view.Security) {
				return nil, fmt.Errorf("unsupported view security mode %q", view.Security)
			}
		case "AS":
			view.Query, err = normalizeViewQuery(body[tokens[i].end:])
			if err != nil {
				return nil, err
			}
			return view, nil
		default:
			return nil, fmt.Errorf("unexpected clause %q in CREATE VIEW metadata", tokens[i].text)
		}
		i += 2
	}
	return nil, errors.New("no AS query in CREATE VIEW metadata")
}

func parseViewColumns(tokens []starRocksSQLToken, i int) ([]ViewColumn, int, error) {
	var columns []ViewColumn
	for i+1 < len(tokens) && tokens[i].depth == 1 {
		col := ViewColumn{Name: tokens[i].text}
		if len(col.Name) >= 2 && strings.HasPrefix(col.Name, "`") && strings.HasSuffix(col.Name, "`") {
			col.Name = strings.ReplaceAll(col.Name[1:len(col.Name)-1], "``", "`")
		}
		i++
		if strings.EqualFold(tokens[i].text, "COMMENT") {
			if i+2 >= len(tokens) {
				break
			}
			var ok bool
			col.Comment, ok = unquoteStarRocksString(tokens[i+1].text)
			if !ok {
				return nil, 0, errors.New("invalid column comment in CREATE VIEW metadata")
			}
			i += 2
		}
		columns = append(columns, col)
		switch tokens[i].text {
		case ")":
			return columns, i + 1, nil
		case ",":
			i++
		default:
			return nil, 0, errors.New("invalid column list in CREATE VIEW metadata")
		}
	}
	return nil, 0, errors.New("incomplete column list in CREATE VIEW metadata")
}
