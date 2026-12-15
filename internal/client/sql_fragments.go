package client

import (
	"errors"
	"fmt"
	"strings"
)

type starRocksSQLToken struct {
	text       string
	start, end int
	depth      int
}

func scanStarRocksSQL(s string) ([]starRocksSQLToken, error) {
	var tokens []starRocksSQLToken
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
				return nil, errors.New("SQL must contain only one statement")
			}
			return tokens, nil
		case sqlWordChar(ch):
			for i < len(s) && sqlWordChar(s[i]) {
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
		tokens = append(tokens, starRocksSQLToken{s[start:i], start, i, depth})
		if ch == '(' {
			depth++
		}
	}
	if depth != 0 {
		return nil, errors.New("unmatched SQL parenthesis")
	}
	return tokens, nil
}

func sqlWordChar(ch byte) bool {
	return ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' ||
		ch == '_' || ch == '$' || ch >= 0x80
}

var starRocksSQLQuoter = strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n", "\r", "\\r", "\t", "\\t", "\x00", "\\0", "\x1a", "\\Z")

func quoteStarRocksString(s string) string { return "\"" + starRocksSQLQuoter.Replace(s) + "\"" }

func unquoteStarRocksString(s string) (string, bool) {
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
