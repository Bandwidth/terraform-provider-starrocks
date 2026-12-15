package client

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"sort"
	"strings"
	"time"
)

// MaterializedViewDDL separates the SQL header's refresh and property clauses
// from the query. Only these clauses are interpreted; the SELECT is opaque.
type MaterializedViewDDL struct {
	Properties map[string]string
	Moment     string
	Schedule   string

	sql                  string
	propertySQL          map[string]string
	refresh, props, as   int
	refreshEnd, propsEnd int
	distributed          bool
}

type mvToken struct {
	text       string
	start, end int
	depth      int
}

func scanMaterializedViewSQL(s string) ([]mvToken, error) {
	var tokens []mvToken
	depth := 0
	for i := 0; i < len(s); {
		start := i
		ch := s[i]
		switch {
		case strings.ContainsRune(" \t\r\n", rune(ch)):
			i++
			continue
		case strings.HasPrefix(s[i:], "/*"):
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				return nil, errors.New("unterminated SQL comment")
			}
			i += end + 4
			continue
		case strings.HasPrefix(s[i:], "--"):
			i = len(s)
			if end := strings.IndexAny(s[start:], "\r\n"); end >= 0 {
				i = start + end + 1
			}
			continue
		case ch == '\'' || ch == '"' || ch == '`':
			i++
			for {
				if i >= len(s) {
					return nil, fmt.Errorf("unterminated SQL quote at byte %d", start)
				}
				if s[i] == '\\' && ch != '`' && i+1 < len(s) {
					i += 2
					continue
				}
				i++
				if s[i-1] == ch {
					if i < len(s) && s[i] == ch {
						i++
						continue
					}
					break
				}
			}
		case ch == ';':
			if i != len(s)-1 || depth != 0 {
				return nil, errors.New("definition must contain a single materialized view statement")
			}
			return tokens, nil
		case materializedViewWordChar(ch):
			for i < len(s) && materializedViewWordChar(s[i]) {
				i++
			}
		default:
			i++
		}
		if ch == ')' {
			depth--
			if depth < 0 {
				return nil, errors.New("unmatched SQL parenthesis")
			}
		}
		tokens = append(tokens, mvToken{s[start:i], start, i, depth})
		if ch == '(' {
			depth++
		}
	}
	if depth != 0 {
		return nil, errors.New("unmatched SQL parenthesis")
	}
	return tokens, nil
}

func materializedViewWordChar(ch byte) bool {
	return ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' ||
		ch == '_' || ch == '$' || ch >= 0x80
}

func ParseMaterializedViewDDL(definition string) (*MaterializedViewDDL, error) {
	s := strings.TrimSpace(definition)
	tokens, err := scanMaterializedViewSQL(s)
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, errors.New("definition must include an AS query")
	}
	switch strings.ToUpper(tokens[0].text) {
	case "(", "COMMENT", "PARTITION", "DISTRIBUTED", "ORDER", "REFRESH", "PROPERTIES", "AS":
	default:
		return nil, errors.New("definition must start after the materialized view name")
	}

	d := &MaterializedViewDDL{
		sql: strings.TrimSpace(strings.TrimSuffix(s, ";")), refresh: -1, props: -1, as: -1,
		Properties: make(map[string]string), propertySQL: make(map[string]string),
	}
	for i, tok := range tokens[:len(tokens)-1] {
		if tok.depth != 0 {
			continue
		}
		next := strings.ToUpper(tokens[i+1].text)
		switch strings.ToUpper(tok.text) {
		case "AS":
			d.as = tok.start
		case "REFRESH":
			if d.refresh >= 0 {
				return nil, errors.New("definition contains multiple REFRESH clauses")
			}
			d.readRefresh(tokens, i)
		case "DISTRIBUTED":
			d.distributed = next == "BY"
		case "PROPERTIES":
			if next == "(" {
				if d.props >= 0 {
					return nil, errors.New("definition contains multiple PROPERTIES clauses")
				}
				d.props = tok.start
				if err := d.readProperties(tokens[i+2:]); err != nil {
					return nil, err
				}
			}
		}
		if d.as >= 0 {
			break
		}
	}
	if d.as < 0 {
		return nil, errors.New("definition must include an AS query")
	}
	return d, nil
}

// Refresh and property clauses can appear in any order among the header
// clauses, so record exactly the tokens consumed by the refresh scheme.
func (d *MaterializedViewDDL) readRefresh(tokens []mvToken, i int) {
	scheme := i + 1
	moment := ""
	if word := strings.ToUpper(tokens[scheme].text); word == "IMMEDIATE" || word == "DEFERRED" {
		moment = word
		scheme++
	}
	if scheme >= len(tokens) {
		return
	}
	mode := strings.ToUpper(tokens[scheme].text)
	end := scheme + 1
	switch mode {
	case "ASYNC", "SCHEDULE":
		for _, clause := range []string{"START", "EVERY"} {
			if end+1 < len(tokens) && strings.EqualFold(tokens[end].text, clause) && tokens[end+1].text == "(" {
				end += 2
				for end < len(tokens) && !(tokens[end].text == ")" && tokens[end].depth == 0) {
					end++
				}
				if end == len(tokens) {
					return
				}
				end++
			}
		}
	case "MANUAL", "INCREMENTAL":
	default:
		return
	}
	d.refresh, d.refreshEnd = tokens[i].start, tokens[end-1].end
	d.Moment = moment
	d.Schedule = d.sql[tokens[scheme].start:d.refreshEnd]
}

func (d *MaterializedViewDDL) readProperties(tokens []mvToken) error {
	for len(tokens) > 0 {
		if tokens[0].text == ")" {
			d.propsEnd = tokens[0].end
			return nil
		}
		if len(tokens) < 4 || tokens[1].text != "=" {
			break
		}
		k, ok1 := mvUnquote(tokens[0].text)
		v, ok2 := mvUnquote(tokens[2].text)
		if !ok1 || !ok2 {
			break
		}
		d.Properties[strings.ToLower(k)] = v
		d.propertySQL[strings.ToLower(k)] = d.sql[tokens[0].start:tokens[2].end]
		tokens = tokens[3:]
		if tokens[0].text == "," {
			tokens = tokens[1:]
		} else if tokens[0].text != ")" {
			break
		}
	}
	return errors.New("definition contains an unsupported PROPERTIES clause; expected quoted key/value pairs")
}

func mvUnquote(s string) (string, bool) {
	if len(s) < 2 || (s[0] != '"' && s[0] != '\'') || s[0] != s[len(s)-1] {
		return "", false
	}
	q := s[0]
	var b strings.Builder
	for i := 1; i < len(s)-1; i++ {
		ch := s[i]
		if ch == q && s[i+1] == q {
			i++
		} else if ch == '\\' && i+1 < len(s)-1 {
			i++
			ch = s[i]
			switch ch {
			case 'n':
				ch = '\n'
			case 'r':
				ch = '\r'
			case 't':
				ch = '\t'
			case '0':
				ch = 0
			case 'Z':
				ch = 26
			}
		}
		b.WriteByte(ch)
	}
	return b.String(), true
}

var mvSQLQuoter = strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n", "\r", "\\r", "\t", "\\t", "\x00", "\\0", "\x1a", "\\Z")

func mvQuote(s string) string { return "\"" + mvSQLQuoter.Replace(s) + "\"" }

var mvSchedulePattern = regexp.MustCompile(`(?i)^(SCHEDULE|ASYNC)\s*(?:START\s*\(\s*['"](\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})['"]\s*\)\s*)?EVERY\s*\(\s*INTERVAL\s+([1-9][0-9]*)\s+(SECOND|MINUTE|HOUR|DAY)\s*\)$`)

// NormalizeMaterializedViewSchedule accepts the same schedule syntax and
// keywords for creation and alteration. ASYNC EVERY is the older spelling
// of SCHEDULE EVERY and is also accepted on 4.1.1.
func NormalizeMaterializedViewSchedule(s string) (string, error) {
	s = strings.TrimSpace(s)
	mode := strings.ToUpper(s)
	if mode == "MANUAL" || mode == "ASYNC" {
		return mode, nil
	}
	m := mvSchedulePattern.FindStringSubmatch(s)
	if m == nil {
		return "", errors.New("expected MANUAL, ASYNC, or SCHEDULE [START(\"YYYY-MM-DD HH:MM:SS\")] EVERY (INTERVAL n unit)")
	}
	out := "SCHEDULE"
	if m[2] != "" {
		if _, err := time.Parse("2006-01-02 15:04:05", m[2]); err != nil {
			return "", fmt.Errorf("invalid schedule START datetime: %w", err)
		}
		out += " START(" + mvQuote(m[2]) + ")"
	}
	return out + " EVERY (INTERVAL " + m[3] + " " + strings.ToUpper(m[4]) + ")", nil
}

// BuildMaterializedViewDefinition overlays explicitly configured settings on
// the optional inline clauses. It leaves the rest of the DDL and query intact.
func BuildMaterializedViewDefinition(definition, schedule string, properties map[string]string) (string, error) {
	d, err := ParseMaterializedViewDDL(definition)
	if err != nil {
		return "", err
	}
	if schedule == "" && d.refresh < 0 && !d.distributed {
		return "", errors.New("provide refresh_schedule or include an asynchronous REFRESH or DISTRIBUTED BY clause")
	}
	if schedule == "" && len(properties) == 0 {
		return d.sql, nil
	}

	refresh := ""
	if d.refresh >= 0 {
		refresh = strings.TrimSpace(d.sql[d.refresh:d.refreshEnd])
	}
	if schedule != "" {
		normalized, err := NormalizeMaterializedViewSchedule(schedule)
		if err != nil {
			return "", err
		}
		refresh = "REFRESH "
		if d.Moment != "" {
			refresh += d.Moment + " "
		}
		refresh += normalized
	}
	propSQL := maps.Clone(d.propertySQL)
	for k, v := range properties {
		propSQL[k] = mvQuote(k) + " = " + mvQuote(v)
	}
	return d.render(refresh, propSQL), nil
}

func (d *MaterializedViewDDL) render(refresh string, properties map[string]string) string {
	spans := [][2]int{}
	if d.refresh >= 0 {
		spans = append(spans, [2]int{d.refresh, d.refreshEnd})
	}
	if d.props >= 0 {
		spans = append(spans, [2]int{d.props, d.propsEnd})
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i][0] < spans[j][0] })
	parts := []string{}
	start := 0
	for _, span := range spans {
		if header := strings.TrimSpace(d.sql[start:span[0]]); header != "" {
			parts = append(parts, header)
		}
		start = span[1]
	}
	if header := strings.TrimSpace(d.sql[start:d.as]); header != "" {
		parts = append(parts, header)
	}
	if refresh != "" {
		parts = append(parts, refresh)
	}
	if len(properties) > 0 {
		keys := make([]string, 0, len(properties))
		for k := range properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]string, 0, len(keys))
		for _, k := range keys {
			pairs = append(pairs, properties[k])
		}
		parts = append(parts, "PROPERTIES ("+strings.Join(pairs, ", ")+")")
	}
	parts = append(parts, d.sql[d.as:])
	return strings.Join(parts, "\n")
}

// StructuralDefinition excludes settings tracked separately by Terraform, so
// an ALTER of those settings is not mistaken for drift in the replacement-only definition.
func (d *MaterializedViewDDL) StructuralDefinition(granularProperties []string) string {
	properties := maps.Clone(d.propertySQL)
	for _, key := range granularProperties {
		delete(properties, key)
	}
	refresh := d.Moment
	if _, err := NormalizeMaterializedViewSchedule(d.Schedule); err != nil {
		refresh = strings.TrimSpace(refresh + " " + d.Schedule)
	}
	return d.render(refresh, properties)
}
