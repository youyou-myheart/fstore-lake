package sql

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
)

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokIdent
	tokNumber
	tokString
	tokSymbol
)

type token struct {
	kind tokenKind
	val  string
}

func tokenize(input string) ([]token, error) {
	var out []token
	n := len(input)
	for i := 0; i < n; {
		c := input[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		// Line comment --
		if c == '-' && i+1 < n && input[i+1] == '-' {
			for i < n && input[i] != '\n' {
				i++
			}
			continue
		}
		// Single-quoted string literal (supports '' escape)
		if c == '\'' {
			i++
			var b strings.Builder
			closed := false
			for i < n {
				if input[i] == '\'' {
					if i+1 < n && input[i+1] == '\'' {
						b.WriteByte('\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				b.WriteByte(input[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("sql: unterminated string literal")
			}
			out = append(out, token{kind: tokString, val: b.String()})
			continue
		}
		// Backtick or double-quoted identifier
		if c == '`' || c == '"' {
			quote := c
			i++
			start := i
			for i < n && input[i] != quote {
				i++
			}
			if i >= n {
				return nil, fmt.Errorf("sql: unterminated quoted identifier")
			}
			out = append(out, token{kind: tokIdent, val: input[start:i]})
			i++
			continue
		}
		// Number
		if c >= '0' && c <= '9' {
			start := i
			hasDot := false
			for i < n {
				if input[i] >= '0' && input[i] <= '9' {
					i++
				} else if input[i] == '.' && !hasDot {
					hasDot = true
					i++
				} else {
					break
				}
			}
			out = append(out, token{kind: tokNumber, val: input[start:i]})
			continue
		}
		// Identifier / Keyword
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
			start := i
			for i < n && ((input[i] >= 'a' && input[i] <= 'z') || (input[i] >= 'A' && input[i] <= 'Z') || (input[i] >= '0' && input[i] <= '9') || input[i] == '_') {
				i++
			}
			out = append(out, token{kind: tokIdent, val: input[start:i]})
			continue
		}
		// 2-char operators
		if i+1 < n {
			two := input[i : i+2]
			if two == "<=" || two == ">=" || two == "!=" || two == "<>" || two == "||" {
				out = append(out, token{kind: tokSymbol, val: two})
				i += 2
				continue
			}
		}
		out = append(out, token{kind: tokSymbol, val: string(c)})
		i++
	}
	out = append(out, token{kind: tokEOF})
	return out, nil
}

// --- AST ---

type Stmt interface{ stmtNode() }

type CreateDBStmt struct {
	Name        string
	IfNotExists bool
}

type DropDBStmt struct {
	Name     string
	IfExists bool
}

type ShowDBsStmt struct{}

type CreateTableStmt struct {
	Namespace   string
	Name        string
	IfNotExists bool
	Columns     []columnar.ColumnSchema
	PartCols    []string
	AsSelect    *SelectStmt // CTAS
}

type DropTableStmt struct {
	Namespace string
	Name      string
	IfExists  bool
	Purge     bool
}

type AlterTableAddColStmt struct {
	Namespace string
	Name      string
	Column    columnar.ColumnSchema
}

type ShowTablesStmt struct{ Namespace string }
type DescribeTableStmt struct{ Namespace, Name string }
type ShowPartitionsStmt struct{ Namespace, Name string }
type ShowSnapshotsStmt struct{ Namespace, Name string }

type OptimizeTableStmt struct {
	Namespace string
	Name      string
	ColdTier  bool
}

type VacuumTableStmt struct {
	Namespace      string
	Name           string
	RetainVersions int
}

type RollbackTableStmt struct {
	Namespace string
	Name      string
	Version   int64
}

type InsertStmt struct {
	Namespace string
	Name      string
	Columns   []string
	Values    [][]Expr
	Select    *SelectStmt
}

type ExplainStmt struct {
	Query *SelectStmt
}

type CTE struct {
	Name  string
	Query *SelectStmt
}

type TableRef struct {
	Namespace string
	Name      string
	Alias     string
	Version   int64 // FOR VERSION AS OF n
	AsOfTS    int64 // FOR TIMESTAMP AS OF ms
	// Optional Table-Valued Function (ecosystem federation: fstream_topic, ftsdb_query, ftsdb_logs, vecdb_search)
	TVFName string
	TVFArgs []Expr
}

type JoinClause struct {
	Type  string // "INNER" | "LEFT" | "RIGHT"
	Right TableRef
	On    Expr
}

type SelectItem struct {
	Star  bool
	Expr  Expr
	Alias string
}

type OrderItem struct {
	Expr Expr
	Desc bool
}

type SelectStmt struct {
	CTEs     []CTE
	Distinct bool
	Items    []SelectItem
	From     *TableRef
	Joins    []JoinClause
	Where    Expr
	GroupBy  []Expr
	Having   Expr
	OrderBy  []OrderItem
	Limit    int // -1 = unlimited
	Offset   int
}

func (*CreateDBStmt) stmtNode()         {}
func (*DropDBStmt) stmtNode()           {}
func (*ShowDBsStmt) stmtNode()          {}
func (*CreateTableStmt) stmtNode()      {}
func (*DropTableStmt) stmtNode()        {}
func (*AlterTableAddColStmt) stmtNode() {}
func (*ShowTablesStmt) stmtNode()       {}
func (*DescribeTableStmt) stmtNode()    {}
func (*ShowPartitionsStmt) stmtNode()   {}
func (*ShowSnapshotsStmt) stmtNode()    {}
func (*OptimizeTableStmt) stmtNode()    {}
func (*VacuumTableStmt) stmtNode()      {}
func (*RollbackTableStmt) stmtNode()    {}
func (*InsertStmt) stmtNode()           {}
func (*ExplainStmt) stmtNode()          {}
func (*SelectStmt) stmtNode()           {}

// --- Expressions ---

type Expr interface{ exprNode() }

type LiteralExpr struct{ Val columnar.Value }
type ColRefExpr struct{ Table, Name string }
type BinaryExpr struct {
	Op    string
	Left  Expr
	Right Expr
}
type UnaryExpr struct {
	Op   string
	Expr Expr
}
type IsNullExpr struct {
	Expr Expr
	Not  bool
}
type InExpr struct {
	Expr Expr
	List []Expr
	Not  bool
}
type BetweenExpr struct {
	Expr Expr
	Low  Expr
	High Expr
	Not  bool
}
type CaseWhen struct {
	Cond Expr
	Then Expr
}
type CaseExpr struct {
	Whens []CaseWhen
	Else  Expr
}
type FuncExpr struct {
	Name     string
	Args     []Expr
	Star     bool
	Distinct bool
	Over     *WindowSpec
}
type WindowSpec struct {
	PartitionBy []Expr
	OrderBy     []OrderItem
}

func (*LiteralExpr) exprNode() {}
func (*ColRefExpr) exprNode()  {}
func (*BinaryExpr) exprNode()  {}
func (*UnaryExpr) exprNode()   {}
func (*IsNullExpr) exprNode()  {}
func (*InExpr) exprNode()      {}
func (*BetweenExpr) exprNode() {}
func (*CaseExpr) exprNode()    {}
func (*FuncExpr) exprNode()    {}
