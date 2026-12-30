package sql

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
)

type parser struct {
	toks []token
	pos  int
}

func Parse(sqlText string) (Stmt, error) {
	toks, err := tokenize(sqlText)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	stmt, err := p.parseStmt()
	if err != nil {
		return nil, err
	}
	for p.matchSym(";") {
	}
	if p.peek().kind != tokEOF {
		return nil, fmt.Errorf("sql: unexpected token %q", p.peek().val)
	}
	return stmt, nil
}

func (p *parser) peek() token {
	if p.pos >= len(p.toks) {
		return token{kind: tokEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) next() token {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) isKW(kw string) bool {
	t := p.peek()
	return t.kind == tokIdent && strings.EqualFold(t.val, kw)
}

func (p *parser) matchKW(kw string) bool {
	if p.isKW(kw) {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectKW(kw string) error {
	if !p.matchKW(kw) {
		return fmt.Errorf("sql: expected %s, got %q", kw, p.peek().val)
	}
	return nil
}

func (p *parser) matchSym(sym string) bool {
	t := p.peek()
	if t.kind == tokSymbol && t.val == sym {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectSym(sym string) error {
	if !p.matchSym(sym) {
		return fmt.Errorf("sql: expected %q, got %q", sym, p.peek().val)
	}
	return nil
}

func (p *parser) expectIdent() (string, error) {
	t := p.next()
	if t.kind != tokIdent {
		return "", fmt.Errorf("sql: expected identifier, got %q", t.val)
	}
	return t.val, nil
}

func (p *parser) parseTableName() (string, string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", "", err
	}
	if p.matchSym(".") {
		second, err := p.expectIdent()
		if err != nil {
			return "", "", err
		}
		return strings.ToLower(first), strings.ToLower(second), nil
	}
	return "default", strings.ToLower(first), nil
}

func (p *parser) parseStmt() (Stmt, error) {
	switch {
	case p.matchKW("EXPLAIN"):
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		return &ExplainStmt{Query: sel}, nil
	case p.isKW("WITH") || p.isKW("SELECT"):
		return p.parseSelect()
	case p.matchKW("CREATE"):
		return p.parseCreate()
	case p.matchKW("DROP"):
		return p.parseDrop()
	case p.matchKW("ALTER"):
		return p.parseAlter()
	case p.matchKW("SHOW"):
		return p.parseShow()
	case p.matchKW("DESCRIBE") || p.matchKW("DESC"):
		ns, name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		return &DescribeTableStmt{Namespace: ns, Name: name}, nil
	case p.matchKW("INSERT"):
		return p.parseInsert()
	case p.matchKW("OPTIMIZE"):
		_ = p.matchKW("TABLE")
		ns, name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		cold := true
		if p.matchKW("TO") {
			if p.matchKW("HOT") {
				cold = false
			} else {
				_ = p.matchKW("COLD")
			}
		}
		return &OptimizeTableStmt{Namespace: ns, Name: name, ColdTier: cold}, nil
	case p.matchKW("VACUUM"):
		_ = p.matchKW("TABLE")
		ns, name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		retain := 1
		if p.matchKW("RETAIN") {
			nTok := p.next()
			v, err := strconv.Atoi(nTok.val)
			if err != nil {
				return nil, fmt.Errorf("sql: invalid RETAIN count %q", nTok.val)
			}
			retain = v
			_ = p.matchKW("VERSIONS") || p.matchKW("VERSION")
		}
		return &VacuumTableStmt{Namespace: ns, Name: name, RetainVersions: retain}, nil
	case p.matchKW("ROLLBACK"):
		_ = p.matchKW("TABLE")
		ns, name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		_ = p.matchKW("TO")
		_ = p.matchKW("VERSION")
		vTok := p.next()
		ver, err := strconv.ParseInt(vTok.val, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("sql: invalid rollback version %q", vTok.val)
		}
		return &RollbackTableStmt{Namespace: ns, Name: name, Version: ver}, nil
	default:
		return nil, fmt.Errorf("sql: unsupported statement starting with %q", p.peek().val)
	}
}

func (p *parser) parseCreate() (Stmt, error) {
	if p.matchKW("DATABASE") || p.matchKW("NAMESPACE") || p.matchKW("SCHEMA") {
		ine := false
		if p.matchKW("IF") {
			if err := p.expectKW("NOT"); err != nil {
				return nil, err
			}
			if err := p.expectKW("EXISTS"); err != nil {
				return nil, err
			}
			ine = true
		}
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &CreateDBStmt{Name: strings.ToLower(name), IfNotExists: ine}, nil
	}
	_ = p.matchKW("EXTERNAL")
	if err := p.expectKW("TABLE"); err != nil {
		return nil, err
	}
	ine := false
	if p.matchKW("IF") {
		if err := p.expectKW("NOT"); err != nil {
			return nil, err
		}
		if err := p.expectKW("EXISTS"); err != nil {
			return nil, err
		}
		ine = true
	}
	ns, name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt := &CreateTableStmt{Namespace: ns, Name: name, IfNotExists: ine}
	if p.matchKW("AS") {
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		stmt.AsSelect = sel
		return stmt, nil
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	for {
		colName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		typeName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		// Skip optional type precision like VARCHAR(64)
		if p.matchSym("(") {
			for !p.matchSym(")") && p.peek().kind != tokEOF {
				p.next()
			}
		}
		dt, err := columnar.NormalizeType(typeName)
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, columnar.ColumnSchema{Name: strings.ToLower(colName), Type: dt, Nullable: true})
		if !p.matchSym(",") {
			break
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if p.matchKW("PARTITIONED") {
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		for {
			pc, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			// Optional Hive-style partition column type declaration
			if p.peek().kind == tokIdent && !p.isKW("STORED") && !p.isKW("LOCATION") {
				tname := p.next().val
				if dt, derr := columnar.NormalizeType(tname); derr == nil {
					found := false
					for _, col := range stmt.Columns {
						if col.Name == strings.ToLower(pc) {
							found = true
							break
						}
					}
					if !found {
						stmt.Columns = append(stmt.Columns, columnar.ColumnSchema{Name: strings.ToLower(pc), Type: dt, Nullable: true})
					}
				}
			}
			stmt.PartCols = append(stmt.PartCols, strings.ToLower(pc))
			if !p.matchSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	return stmt, nil
}

func (p *parser) parseDrop() (Stmt, error) {
	if p.matchKW("DATABASE") || p.matchKW("NAMESPACE") || p.matchKW("SCHEMA") {
		ie := false
		if p.matchKW("IF") {
			if err := p.expectKW("EXISTS"); err != nil {
				return nil, err
			}
			ie = true
		}
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &DropDBStmt{Name: strings.ToLower(name), IfExists: ie}, nil
	}
	if err := p.expectKW("TABLE"); err != nil {
		return nil, err
	}
	ie := false
	if p.matchKW("IF") {
		if err := p.expectKW("EXISTS"); err != nil {
			return nil, err
		}
		ie = true
	}
	ns, name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	purge := p.matchKW("PURGE")
	return &DropTableStmt{Namespace: ns, Name: name, IfExists: ie, Purge: purge}, nil
}

func (p *parser) parseAlter() (Stmt, error) {
	if err := p.expectKW("TABLE"); err != nil {
		return nil, err
	}
	ns, name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	if err := p.expectKW("ADD"); err != nil {
		return nil, err
	}
	_ = p.matchKW("COLUMN") || p.matchKW("COLUMNS")
	hasParen := p.matchSym("(")
	colName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	typeName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	if hasParen {
		_ = p.expectSym(")")
	}
	dt, err := columnar.NormalizeType(typeName)
	if err != nil {
		return nil, err
	}
	return &AlterTableAddColStmt{
		Namespace: ns,
		Name:      name,
		Column:    columnar.ColumnSchema{Name: strings.ToLower(colName), Type: dt, Nullable: true},
	}, nil
}

func (p *parser) parseShow() (Stmt, error) {
	switch {
	case p.matchKW("DATABASES") || p.matchKW("NAMESPACES") || p.matchKW("SCHEMAS"):
		return &ShowDBsStmt{}, nil
	case p.matchKW("TABLES"):
		ns := "default"
		if p.matchKW("IN") || p.matchKW("FROM") {
			id, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			ns = strings.ToLower(id)
		}
		return &ShowTablesStmt{Namespace: ns}, nil
	case p.matchKW("PARTITIONS"):
		ns, name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		return &ShowPartitionsStmt{Namespace: ns, Name: name}, nil
	case p.matchKW("SNAPSHOTS"):
		ns, name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		return &ShowSnapshotsStmt{Namespace: ns, Name: name}, nil
	default:
		return nil, fmt.Errorf("sql: unsupported SHOW target %q", p.peek().val)
	}
}

func (p *parser) parseInsert() (Stmt, error) {
	_ = p.matchKW("INTO")
	_ = p.matchKW("TABLE")
	ns, name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt := &InsertStmt{Namespace: ns, Name: name}
	if p.matchSym("(") {
		for {
			c, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, strings.ToLower(c))
			if !p.matchSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if p.isKW("SELECT") || p.isKW("WITH") {
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		stmt.Select = sel
		return stmt, nil
	}
	if err := p.expectKW("VALUES"); err != nil {
		return nil, err
	}
	for {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var row []Expr
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if !p.matchSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		stmt.Values = append(stmt.Values, row)
		if !p.matchSym(",") {
			break
		}
	}
	return stmt, nil
}

func (p *parser) parseSelect() (*SelectStmt, error) {
	stmt := &SelectStmt{Limit: -1}
	if p.matchKW("WITH") {
		for {
			cteName, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			if err := p.expectKW("AS"); err != nil {
				return nil, err
			}
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			sub, err := p.parseSelect()
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			stmt.CTEs = append(stmt.CTEs, CTE{Name: strings.ToLower(cteName), Query: sub})
			if !p.matchSym(",") {
				break
			}
		}
	}
	if err := p.expectKW("SELECT"); err != nil {
		return nil, err
	}
	if p.matchKW("DISTINCT") {
		stmt.Distinct = true
	}
	for {
		if p.matchSym("*") {
			stmt.Items = append(stmt.Items, SelectItem{Star: true})
		} else {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			alias := ""
			if p.matchKW("AS") {
				alias, err = p.expectIdent()
				if err != nil {
					return nil, err
				}
			} else if p.peek().kind == tokIdent && !isClauseBoundary(p.peek().val) {
				alias = p.next().val
			}
			stmt.Items = append(stmt.Items, SelectItem{Expr: expr, Alias: strings.ToLower(alias)})
		}
		if !p.matchSym(",") {
			break
		}
	}
	if p.matchKW("FROM") {
		tr, err := p.parseTableRef()
		if err != nil {
			return nil, err
		}
		stmt.From = &tr
		for {
			jtype := ""
			switch {
			case p.matchKW("JOIN"):
				jtype = "INNER"
			case p.matchKW("INNER"):
				if err := p.expectKW("JOIN"); err != nil {
					return nil, err
				}
				jtype = "INNER"
			case p.matchKW("LEFT"):
				_ = p.matchKW("OUTER")
				if err := p.expectKW("JOIN"); err != nil {
					return nil, err
				}
				jtype = "LEFT"
			case p.matchKW("RIGHT"):
				_ = p.matchKW("OUTER")
				if err := p.expectKW("JOIN"); err != nil {
					return nil, err
				}
				jtype = "RIGHT"
			}
			if jtype == "" {
				break
			}
			rhs, err := p.parseTableRef()
			if err != nil {
				return nil, err
			}
			if err := p.expectKW("ON"); err != nil {
				return nil, err
			}
			onExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			stmt.Joins = append(stmt.Joins, JoinClause{Type: jtype, Right: rhs, On: onExpr})
		}
	}
	if p.matchKW("WHERE") {
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = w
	}
	if p.matchKW("GROUP") {
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		for {
			g, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			stmt.GroupBy = append(stmt.GroupBy, g)
			if !p.matchSym(",") {
				break
			}
		}
		if p.matchKW("HAVING") {
			h, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			stmt.Having = h
		}
	}
	if p.matchKW("ORDER") {
		if err := p.expectKW("BY"); err != nil {
			return nil, err
		}
		for {
			oe, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.matchKW("DESC") {
				desc = true
			} else {
				_ = p.matchKW("ASC")
			}
			stmt.OrderBy = append(stmt.OrderBy, OrderItem{Expr: oe, Desc: desc})
			if !p.matchSym(",") {
				break
			}
		}
	}
	if p.matchKW("LIMIT") {
		nTok := p.next()
		v, err := strconv.Atoi(nTok.val)
		if err != nil {
			return nil, fmt.Errorf("sql: invalid LIMIT %q", nTok.val)
		}
		stmt.Limit = v
		if p.matchKW("OFFSET") {
			oTok := p.next()
			ov, err := strconv.Atoi(oTok.val)
			if err != nil {
				return nil, fmt.Errorf("sql: invalid OFFSET %q", oTok.val)
			}
			stmt.Offset = ov
		}
	}
	return stmt, nil
}

func (p *parser) parseTableRef() (TableRef, error) {
	first, err := p.expectIdent()
	if err != nil {
		return TableRef{}, err
	}
	var tr TableRef
	if p.matchSym("(") {
		// Table-Valued Function (e.g. fstream_topic('events', 0, 0, 100))
		tr.TVFName = strings.ToLower(first)
		if !p.matchSym(")") {
			for {
				arg, err := p.parseExpr()
				if err != nil {
					return TableRef{}, err
				}
				tr.TVFArgs = append(tr.TVFArgs, arg)
				if !p.matchSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return TableRef{}, err
			}
		}
	} else if p.matchSym(".") {
		second, err := p.expectIdent()
		if err != nil {
			return TableRef{}, err
		}
		tr.Namespace = strings.ToLower(first)
		tr.Name = strings.ToLower(second)
	} else {
		tr.Namespace = "default"
		tr.Name = strings.ToLower(first)
	}

	// Optional Iceberg/Hive Time Travel: FOR [SYSTEM_]VERSION AS OF n | FOR [SYSTEM_]TIMESTAMP AS OF ms
	if p.matchKW("FOR") {
		switch {
		case p.matchKW("VERSION") || p.matchKW("SYSTEM_VERSION"):
			_ = p.expectKW("AS")
			_ = p.expectKW("OF")
			v, err := strconv.ParseInt(p.next().val, 10, 64)
			if err != nil {
				return TableRef{}, fmt.Errorf("sql: invalid FOR VERSION AS OF: %w", err)
			}
			tr.Version = v
		case p.matchKW("TIMESTAMP"):
			_ = p.expectKW("AS")
			_ = p.expectKW("OF")
			ts, err := strconv.ParseInt(p.next().val, 10, 64)
			if err != nil {
				return TableRef{}, fmt.Errorf("sql: invalid FOR TIMESTAMP AS OF: %w", err)
			}
			tr.AsOfTS = ts
		}
	}

	if p.matchKW("AS") {
		al, err := p.expectIdent()
		if err != nil {
			return TableRef{}, err
		}
		tr.Alias = strings.ToLower(al)
	} else if p.peek().kind == tokIdent && !isClauseBoundary(p.peek().val) {
		tr.Alias = strings.ToLower(p.next().val)
	}
	return tr, nil
}

func isClauseBoundary(kw string) bool {
	switch strings.ToUpper(kw) {
	case "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET",
		"JOIN", "INNER", "LEFT", "RIGHT", "ON", "AS", "FOR", "UNION", "END", "THEN", "ELSE", "WHEN":
		return true
	}
	return false
}

// --- Expression Precedence Climbing ---

func (p *parser) parseExpr() (Expr, error) { return p.parseOr() }

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKW("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "OR", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKW("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.matchKW("NOT") {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", Expr: e}, nil
	}
	return p.parseCompare()
}

func (p *parser) parseCompare() (Expr, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	if p.matchKW("IS") {
		not := p.matchKW("NOT")
		if err := p.expectKW("NULL"); err != nil {
			return nil, err
		}
		return &IsNullExpr{Expr: left, Not: not}, nil
	}
	not := p.matchKW("NOT")
	if p.matchKW("IN") {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var list []Expr
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			list = append(list, e)
			if !p.matchSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &InExpr{Expr: left, List: list, Not: not}, nil
	}
	if p.matchKW("BETWEEN") {
		lo, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		if err := p.expectKW("AND"); err != nil {
			return nil, err
		}
		hi, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Expr: left, Low: lo, High: hi, Not: not}, nil
	}
	if p.matchKW("LIKE") {
		pat, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		expr := Expr(&BinaryExpr{Op: "LIKE", Left: left, Right: pat})
		if not {
			expr = &UnaryExpr{Op: "NOT", Expr: expr}
		}
		return expr, nil
	}
	if not {
		return nil, fmt.Errorf("sql: unexpected NOT in expression")
	}

	t := p.peek()
	if t.kind == tokSymbol && (t.val == "=" || t.val == "!=" || t.val == "<>" || t.val == "<" || t.val == "<=" || t.val == ">" || t.val == ">=") {
		op := p.next().val
		if op == "<>" {
			op = "!="
		}
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Op: op, Left: left, Right: right}, nil
	}
	return left, nil
}

func (p *parser) parseAdd() (Expr, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokSymbol && (p.peek().val == "+" || p.peek().val == "-" || p.peek().val == "||") {
		op := p.next().val
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseMul() (Expr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokSymbol && (p.peek().val == "*" || p.peek().val == "/" || p.peek().val == "%") {
		op := p.next().val
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parsePrimary() (Expr, error) {
	if p.matchSym("-") {
		e, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "-", Expr: e}, nil
	}
	if p.matchSym("(") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return e, nil
	}
	if p.matchKW("CASE") {
		var ce CaseExpr
		for p.matchKW("WHEN") {
			cond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectKW("THEN"); err != nil {
				return nil, err
			}
			then, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			ce.Whens = append(ce.Whens, CaseWhen{Cond: cond, Then: then})
		}
		if p.matchKW("ELSE") {
			el, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			ce.Else = el
		}
		if err := p.expectKW("END"); err != nil {
			return nil, err
		}
		return &ce, nil
	}

	t := p.next()
	switch t.kind {
	case tokString:
		return &LiteralExpr{Val: columnar.StringVal(t.val)}, nil
	case tokNumber:
		if strings.Contains(t.val, ".") {
			f, err := strconv.ParseFloat(t.val, 64)
			if err != nil {
				return nil, err
			}
			return &LiteralExpr{Val: columnar.FloatVal(f)}, nil
		}
		i, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return nil, err
		}
		return &LiteralExpr{Val: columnar.IntVal(i)}, nil
	case tokIdent:
		up := strings.ToUpper(t.val)
		if up == "NULL" {
			return &LiteralExpr{Val: columnar.NullVal()}, nil
		}
		if up == "TRUE" {
			return &LiteralExpr{Val: columnar.BoolVal(true)}, nil
		}
		if up == "FALSE" {
			return &LiteralExpr{Val: columnar.BoolVal(false)}, nil
		}
		// Function call or Window function
		if p.matchSym("(") {
			fe := &FuncExpr{Name: up}
			if p.matchSym("*") {
				fe.Star = true
			} else if !p.matchSym(")") {
				if p.matchKW("DISTINCT") {
					fe.Distinct = true
				}
				for {
					a, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					fe.Args = append(fe.Args, a)
					if !p.matchSym(",") {
						break
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
			if fe.Star {
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
			if p.matchKW("OVER") {
				if err := p.expectSym("("); err != nil {
					return nil, err
				}
				ws := &WindowSpec{}
				if p.matchKW("PARTITION") {
					if err := p.expectKW("BY"); err != nil {
						return nil, err
					}
					for {
						pe, err := p.parseExpr()
						if err != nil {
							return nil, err
						}
						ws.PartitionBy = append(ws.PartitionBy, pe)
						if !p.matchSym(",") {
							break
						}
					}
				}
				if p.matchKW("ORDER") {
					if err := p.expectKW("BY"); err != nil {
						return nil, err
					}
					for {
						oe, err := p.parseExpr()
						if err != nil {
							return nil, err
						}
						desc := false
						if p.matchKW("DESC") {
							desc = true
						} else {
							_ = p.matchKW("ASC")
						}
						ws.OrderBy = append(ws.OrderBy, OrderItem{Expr: oe, Desc: desc})
						if !p.matchSym(",") {
							break
						}
					}
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
				fe.Over = ws
			}
			return fe, nil
		}
		// Column reference (optional table.col)
		if p.matchSym(".") {
			col, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			return &ColRefExpr{Table: strings.ToLower(t.val), Name: strings.ToLower(col)}, nil
		}
		return &ColRefExpr{Name: strings.ToLower(t.val)}, nil
	default:
		return nil, fmt.Errorf("sql: unexpected token %q in expression", t.val)
	}
}
