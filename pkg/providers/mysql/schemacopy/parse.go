package schemacopy

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/transferia/transferia/library/go/core/xerrors"
)

// BaseTableDDL returns the CREATE statement for the Tables step.
func BaseTableDDL(schema, name, ddl, mode string) (string, error) {
	parsed, err := newTableDDLParser(mode).parseTableDDL(statementID{Namespace: schema, Name: name}, ddl)
	if err != nil {
		return "", xerrors.Errorf("parse table %s.%s: %w", schema, name, err)
	}
	return parsed.table, nil
}

type parsedTableDDL struct {
	table       string
	indexes     []string
	constraints []string
}

type tableDDLParser struct {
	noBackslashEscapes bool
	ansiQuotes         bool
}

func newTableDDLParser(sqlMode string) tableDDLParser {
	var parser tableDDLParser
	for _, mode := range strings.Split(sqlMode, ",") {
		switch strings.ToUpper(strings.TrimSpace(mode)) {
		case "NO_BACKSLASH_ESCAPES":
			parser.noBackslashEscapes = true
		case "ANSI_QUOTES":
			parser.ansiQuotes = true
		}
	}
	return parser
}

func (p tableDDLParser) parseTableDDL(table statementID, ddl string) (*parsedTableDDL, error) {
	definitionStart, definitionEnd, err := p.tableDefinitionBounds(ddl)
	if err != nil {
		return nil, xerrors.Errorf("unable to find table definition bounds: %w", err)
	}

	body := ddl[definitionStart+1 : definitionEnd]
	clauses := p.splitTableDefinition(body)
	autoIncrementColumn := p.findAutoIncrementColumn(clauses)
	autoIncrementIndexSupported := p.hasInlineIndexOnColumn(clauses, autoIncrementColumn)
	engine := p.tableEngine(ddl[definitionEnd+1:])
	supportsGroupedAutoIncrement := strings.EqualFold(engine, "MyISAM") || strings.EqualFold(engine, "Aria")
	result := &parsedTableDDL{
		table:       "",
		indexes:     make([]string, 0),
		constraints: make([]string, 0),
	}
	tableClauses := make([]string, 0, len(clauses))
	for _, clause := range clauses {
		trimmedClause := strings.TrimSpace(clause)
		if isForeignKeyConstraintClause(clause) {
			result.constraints = append(result.constraints, alterTableAdd(table, trimmedClause))
			continue
		}
		if isSecondaryIndexClause(trimmedClause) {
			if autoIncrementColumn != "" {
				columnPosition := p.indexColumnPosition(trimmedClause, autoIncrementColumn)
				if columnPosition > 0 && supportsGroupedAutoIncrement {
					tableClauses = append(tableClauses, clause)
					autoIncrementIndexSupported = true
					continue
				}
				if columnPosition == 0 && !autoIncrementIndexSupported {
					tableClauses = append(tableClauses, clause)
					autoIncrementIndexSupported = true
					continue
				}
			}
			result.indexes = append(result.indexes, alterTableAdd(table, trimmedClause))
			continue
		}
		tableClauses = append(tableClauses, clause)
	}

	trailingWhitespace := body[len(strings.TrimRightFunc(body, unicode.IsSpace)):]
	filteredBody := strings.TrimRightFunc(strings.Join(tableClauses, ","), unicode.IsSpace) + trailingWhitespace
	tableDDL := ddl[:definitionStart+1] + filteredBody + ddl[definitionEnd:]
	result.table = strings.TrimRightFunc(
		strings.Replace(tableDDL, "CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1),
		unicode.IsSpace,
	)
	return result, nil
}

func (p tableDDLParser) tableDefinitionBounds(ddl string) (int, int, error) {
	start := -1
	depth := 0
	quoteState := sqlQuoteState{quote: 0, parser: p}
	for i := 0; i < len(ddl); i++ {
		var quoted bool
		i, quoted = quoteState.consume(ddl, i)
		if quoted {
			continue
		}
		switch ddl[i] {
		case '(':
			if start == -1 {
				start = i
			}
			depth++
		case ')':
			if start == -1 {
				continue
			}
			depth--
			if depth == 0 {
				return start, i, nil
			}
		}
	}
	return 0, 0, xerrors.New("unable to find CREATE TABLE definition bounds")
}

func (p tableDDLParser) splitTableDefinition(body string) []string {
	clauses := make([]string, 0)
	start := 0
	depth := 0
	quoteState := sqlQuoteState{quote: 0, parser: p}
	for i := 0; i < len(body); i++ {
		var quoted bool
		i, quoted = quoteState.consume(body, i)
		if quoted {
			continue
		}
		switch body[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				clauses = append(clauses, body[start:i])
				start = i + 1
			}
		}
	}
	clauses = append(clauses, body[start:])
	return clauses
}

func (p tableDDLParser) tableEngine(options string) string {
	engineIndex := p.unquotedSQLWordIndex(options, "ENGINE")
	if engineIndex < 0 {
		return ""
	}
	rest := strings.TrimSpace(options[engineIndex+len("ENGINE"):])
	if !strings.HasPrefix(rest, "=") {
		return ""
	}
	return firstIdentifier(strings.TrimSpace(rest[1:]))
}

func (p tableDDLParser) findAutoIncrementColumn(clauses []string) string {
	for _, clause := range clauses {
		trimmed := strings.TrimSpace(clause)
		if trimmed == "" || isTableConstraintClause(trimmed) {
			continue
		}
		if p.containsUnquotedSQLWord(trimmed, "AUTO_INCREMENT") {
			return firstIdentifier(trimmed)
		}
	}
	return ""
}

func (p tableDDLParser) hasInlineIndexOnColumn(clauses []string, column string) bool {
	if column == "" {
		return false
	}
	for _, clause := range clauses {
		if strings.EqualFold(p.firstInlineIndexColumn(clause), column) {
			return true
		}
	}
	return false
}

func (p tableDDLParser) firstInlineIndexColumn(clause string) string {
	trimmed := strings.TrimSpace(clause)
	upper := strings.ToUpper(trimmed)
	if strings.HasPrefix(upper, "CONSTRAINT ") {
		_, rest := identifierAndRest(strings.TrimSpace(trimmed[len("CONSTRAINT "):]))
		return p.firstInlineIndexColumn(rest)
	}

	matched := false
	for _, prefix := range []string{"PRIMARY KEY ", "UNIQUE KEY ", "UNIQUE INDEX ", "UNIQUE "} {
		if strings.HasPrefix(upper, prefix) {
			matched = true
			break
		}
	}
	if !matched {
		return ""
	}
	definitionStart, definitionEnd, err := p.tableDefinitionBounds(trimmed)
	if err != nil {
		return ""
	}
	columns := p.splitTableDefinition(trimmed[definitionStart+1 : definitionEnd])
	column := strings.TrimSpace(columns[0])
	if strings.HasPrefix(column, "(") {
		return "" // Functional index expression.
	}
	return firstIdentifier(column)
}

func isTableConstraintClause(clause string) bool {
	upper := strings.ToUpper(strings.TrimSpace(clause))
	for _, prefix := range []string{
		"PRIMARY KEY ", "UNIQUE ", "CONSTRAINT ", "FOREIGN KEY ", "CHECK ",
		"KEY ", "INDEX ", "FULLTEXT ", "SPATIAL ",
	} {
		if strings.HasPrefix(upper, prefix) {
			return true
		}
	}
	return false
}

func (p tableDDLParser) containsUnquotedSQLWord(value, word string) bool {
	return p.unquotedSQLWordIndex(value, word) >= 0
}

func (p tableDDLParser) unquotedSQLWordIndex(value, word string) int {
	quoteState := sqlQuoteState{quote: 0, parser: p}
	for index := 0; index < len(value); index++ {
		var quoted bool
		index, quoted = quoteState.consume(value, index)
		if quoted || len(value)-index < len(word) || !strings.EqualFold(value[index:index+len(word)], word) {
			continue
		}
		beforeOK := index == 0 || !isSQLIdentifierByte(value[index-1])
		after := index + len(word)
		afterOK := after == len(value) || !isSQLIdentifierByte(value[after])
		if beforeOK && afterOK {
			return index
		}
	}
	return -1
}

func isSQLIdentifierByte(value byte) bool {
	return value == '_' || value == '$' || value >= '0' && value <= '9' || value >= 'A' && value <= 'Z' || value >= 'a' && value <= 'z'
}

type sqlQuoteState struct {
	quote  byte
	parser tableDDLParser
}

// consume returns the next byte index and whether structural parsing must skip it.
func (s *sqlQuoteState) consume(value string, index int) (int, bool) {
	if s.quote == 0 {
		if value[index] == '\'' || value[index] == '"' || value[index] == '`' {
			s.quote = value[index]
			return index, true
		}
		return index, false
	}
	identifier := s.quote == '`' || s.quote == '"' && s.parser.ansiQuotes
	if value[index] == '\\' && !identifier && !s.parser.noBackslashEscapes {
		return index + 1, true
	}
	if value[index] == s.quote {
		if index+1 < len(value) && value[index+1] == s.quote {
			return index + 1, true
		}
		s.quote = 0
	}
	return index, true
}

func isForeignKeyConstraintClause(clause string) bool {
	trimmed := strings.TrimSpace(clause)
	upper := strings.ToUpper(trimmed)
	if strings.HasPrefix(upper, "FOREIGN KEY ") {
		return true
	}
	if !strings.HasPrefix(upper, "CONSTRAINT ") {
		return false
	}
	name, rest := identifierAndRest(strings.TrimSpace(trimmed[len("CONSTRAINT "):]))
	return name != "" && strings.HasPrefix(strings.ToUpper(strings.TrimSpace(rest)), "FOREIGN KEY ")
}

func isSecondaryIndexClause(clause string) bool {
	upper := strings.ToUpper(strings.TrimSpace(clause))
	for _, prefix := range []string{"KEY ", "INDEX ", "FULLTEXT KEY ", "FULLTEXT INDEX ", "SPATIAL KEY ", "SPATIAL INDEX "} {
		if strings.HasPrefix(upper, prefix) {
			return true
		}
	}
	return false
}

func (p tableDDLParser) indexColumnPosition(clause, column string) int {
	for position, indexColumn := range p.indexColumns(clause) {
		if strings.EqualFold(indexColumn, column) {
			return position
		}
	}
	return -1
}

func (p tableDDLParser) indexColumns(clause string) []string {
	trimmed := strings.TrimSpace(clause)
	prefix := indexClausePrefix(trimmed)
	if prefix == "" {
		return nil
	}

	_, rest := identifierAndRest(strings.TrimSpace(trimmed[len(prefix):]))
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(strings.ToUpper(rest), "USING ") {
		_, rest = identifierAndRest(strings.TrimSpace(rest[len("USING "):]))
		rest = strings.TrimSpace(rest)
	}
	definitionStart, definitionEnd, err := p.tableDefinitionBounds(rest)
	if err != nil {
		return nil
	}
	columnDefinitions := p.splitTableDefinition(rest[definitionStart+1 : definitionEnd])
	columns := make([]string, 0, len(columnDefinitions))
	for _, definition := range columnDefinitions {
		definition = strings.TrimSpace(definition)
		if definition == "" || strings.HasPrefix(definition, "(") {
			columns = append(columns, "") // Functional index expression.
			continue
		}
		columns = append(columns, firstIdentifier(definition))
	}
	return columns
}

func indexClausePrefix(clause string) string {
	upper := strings.ToUpper(strings.TrimSpace(clause))
	for _, prefix := range []string{"FULLTEXT INDEX ", "FULLTEXT KEY ", "SPATIAL INDEX ", "SPATIAL KEY ", "INDEX ", "KEY "} {
		if strings.HasPrefix(upper, prefix) {
			return prefix
		}
	}
	return ""
}

func firstIdentifier(value string) string {
	identifier, _ := identifierAndRest(value)
	return identifier
}

func identifierAndRest(value string) (string, string) {
	if value == "" {
		return "", ""
	}
	if value[0] == '`' || value[0] == '"' || value[0] == '\'' {
		quote := value[0]
		for i := 1; i < len(value); i++ {
			if value[i] == quote {
				if i+1 < len(value) && value[i+1] == quote {
					i++
					continue
				}
				return value[1:i], value[i+1:]
			}
		}
	}
	end := strings.IndexAny(value, " \t(")
	if end < 0 {
		return value, ""
	}
	return value[:end], value[end:]
}

func parseViewDDL(ddl string) (string, error) {
	cutBegin := strings.Index(strings.ToUpper(ddl), " DEFINER")
	if cutBegin < 0 {
		return "", xerrors.Errorf("Can't find ' DEFINER' in create view ddl: %v", ddl)
	}
	cutEnd := strings.Index(strings.ToUpper(ddl), " VIEW")
	if cutEnd < 0 {
		return "", xerrors.Errorf("Can't find ' VIEW' in create view ddl: %v", ddl)
	}
	ddl = ddl[:cutBegin] + ddl[cutEnd:]
	ddl = strings.ReplaceAll(ddl, "CREATE", "CREATE OR REPLACE")
	return ddl, nil
}

func parseRoutineRow(values []interface{}) (*routineRow, error) {
	if len(values) != 3 {
		return nil, xerrors.Errorf("Unable to parse routine: expected 3 column but got %v(%v)", len(values), values)
	}
	schema, ok := values[0].([]byte)
	if !ok {
		return nil, xerrors.Errorf("Unable to parse routine schema from value: %v", values[0])
	}

	name, ok := values[1].([]byte)
	if !ok {
		return nil, xerrors.Errorf("Unable to parse routine name from value: %v", values[1])
	}

	typ, ok := values[2].([]byte)
	if !ok {
		return nil, xerrors.Errorf("Unable to parse routine type from value: %v", values[2])
	}
	return &routineRow{
		Name:   string(name),
		Schema: string(schema),
		Typ:    string(typ),
	}, nil
}

func parseRoutineDDL(routine *routineRow, ddl string) (string, error) {
	definerCutBegin := strings.Index(strings.ToUpper(ddl), " DEFINER")
	if definerCutBegin < 0 {
		return "", xerrors.Errorf("Can't find ' DEFINER' in create routine ddl: %v", ddl)
	}
	definerCutEnd := strings.Index(strings.ToUpper(ddl), " "+routine.Typ)
	if definerCutEnd < 0 {
		return "", xerrors.Errorf("Can't find ' %v' in create routine ddl: %v", routine.Typ, ddl)
	}
	rest := ddl[definerCutEnd:]
	securityCutBegin := strings.Index(rest, "SQL SECURITY")
	if securityCutBegin > 0 {
		securityCutBegin = strings.LastIndex(rest[:securityCutBegin], "\n")
		if securityCutBegin < 0 {
			return "", xerrors.Errorf("Can't find 'SQL SECURITY' line start in create routine ddl: %v", ddl)
		}
		securityCutEnd := strings.Index(rest[(securityCutBegin+1):], "\n") + securityCutBegin + 1
		if securityCutEnd < 0 {
			return "", xerrors.Errorf("Can't find end of 'SQL SECURITY' in create routine ddl: %v", ddl)
		}
		ddl = ddl[:definerCutBegin] + rest[:securityCutBegin] + rest[securityCutEnd:]
	} else {
		ddl = ddl[:definerCutBegin] + rest
	}
	ddl = fmt.Sprintf("drop %v if exists `%v`;\n", routine.Typ, routine.Name) + ddl
	return ddl, nil
}

func parseTriggerRow(values []interface{}) (*triggerRow, error) {
	if len(values) != 2 {
		return nil, xerrors.Errorf("Unable to parse trigger: expected 2 columns but got %v(%v)", len(values), values)
	}
	schema, ok := values[0].([]byte)
	if !ok {
		return nil, xerrors.Errorf("Unable to parse trigger schema from value: %v", values[0])
	}
	name, ok := values[1].([]byte)
	if !ok {
		return nil, xerrors.Errorf("Unable to parse trigger name from value: %v", values[1])
	}
	return &triggerRow{
		Namespace: string(schema),
		Name:      string(name),
	}, nil
}

func parseTriggerDDL(trigger triggerRow, ddl string) (string, error) {
	cutBegin := strings.Index(strings.ToUpper(ddl), " DEFINER")
	if cutBegin < 0 {
		return "", xerrors.Errorf("Can't find ' DEFINER' in create trigger ddl: %v", ddl)
	}
	cutEnd := strings.Index(strings.ToUpper(ddl), " TRIGGER")
	if cutEnd < 0 {
		return "", xerrors.Errorf("Can't find ' TRIGGER' in create trigger ddl: %v", ddl)
	}
	ddl = ddl[:cutBegin] + ddl[cutEnd:]
	ddl = fmt.Sprintf("drop trigger if exists `%v`;\n", trigger.Name) + ddl
	return ddl, nil
}
