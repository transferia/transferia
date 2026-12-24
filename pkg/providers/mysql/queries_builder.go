package mysql

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/mysql/internal/writeplan"
	"github.com/transferia/transferia/pkg/providers/mysql/schemacopy"
)

const (
	batchSize        = 1 * 1024 * 1024
	maxDeleteInBatch = 500
	DisableFKQuery   = "SET FOREIGN_KEY_CHECKS=0;\n"
	EnableFKQuery    = "SET FOREIGN_KEY_CHECKS=1;\n"
)

type sinkQuery struct {
	query    string
	parallel bool
}

func newSinkQuery(query string, parallel bool) *sinkQuery {
	return &sinkQuery{
		query:    query,
		parallel: parallel,
	}
}

type keyChecksStatus int

const (
	keyChecksNoStatus = keyChecksStatus(0)
	keyChecksEnabled  = keyChecksStatus(1)
	keyChecksDisabled = keyChecksStatus(2)
)

type queryBuilder interface {
	TryAddItem(item *abstract.ChangeItem) bool
	BuildQuery() *sinkQuery
	NeedKeyChecks() keyChecksStatus
}

type insertQueryBuilder struct {
	indexes            map[string]tableIndexes
	tableID            abstract.TableID
	columns            []abstract.ColSchema
	columnNameToIndex  map[string]int
	columnNamesEscaped []string
	conflictUpdate     string
	batch              []string
	batchSize          int
}

func newInsertQueryBuilder(
	indexes map[string]tableIndexes,
	tableID abstract.TableID,
	columns []abstract.ColSchema,
	columnNameToIndex map[string]int,
	columnNamesEscaped []string,
	conflictUpdate string,
) *insertQueryBuilder {
	return &insertQueryBuilder{
		indexes:            indexes,
		tableID:            tableID,
		columns:            columns,
		columnNameToIndex:  columnNameToIndex,
		columnNamesEscaped: columnNamesEscaped,
		conflictUpdate:     conflictUpdate,
		batch:              []string{},
		batchSize:          0,
	}
}

func (b *insertQueryBuilder) TryAddItem(item *abstract.ChangeItem) bool {
	part := buildPartOfQueryInsert(&b.columns, item, &b.columnNameToIndex)
	partSize := len(part)
	if b.batchSize != 0 && partSize+b.batchSize > batchSize {
		return false
	}

	b.batch = append(b.batch, part)
	b.batchSize += partSize
	return true
}

func (b *insertQueryBuilder) BuildQuery() *sinkQuery {
	if len(b.batch) == 0 {
		return nil
	}

	if b.indexes[b.tableID.Fqtn()].hasUnique {
		return newSinkQuery(fmt.Sprintf(
			"REPLACE `%v`.`%v` (%v) VALUES\n%v;",
			b.tableID.Namespace,
			b.tableID.Name,
			strings.Join(b.columnNamesEscaped, ","),
			strings.Join(b.batch, ",\n"),
		), false)
	} else {
		if len(b.conflictUpdate) != 0 {
			return newSinkQuery(fmt.Sprintf(
				"INSERT INTO `%v`.`%v` (%v) VALUES\n%v\nON DUPLICATE KEY UPDATE \n %v\n;",
				b.tableID.Namespace,
				b.tableID.Name,
				strings.Join(b.columnNamesEscaped, ","),
				strings.Join(b.batch, ",\n"),
				b.conflictUpdate,
			), true)
		} else {
			return newSinkQuery(fmt.Sprintf(
				"INSERT IGNORE INTO `%v`.`%v` (%v) VALUES\n%v;",
				b.tableID.Namespace,
				b.tableID.Name,
				strings.Join(b.columnNamesEscaped, ","),
				strings.Join(b.batch, ",\n"),
			), true)
		}
	}
}

func (b *insertQueryBuilder) NeedKeyChecks() keyChecksStatus {
	return keyChecksDisabled
}

type updateQueryBuilder struct {
	tableID           abstract.TableID
	columns           []abstract.ColSchema
	columnNameToIndex map[string]int
	batch             []string
	batchSize         int
}

func newUpdateQueryBuilder(
	tableID abstract.TableID,
	columns []abstract.ColSchema,
	columnNameToIndex map[string]int,
) *updateQueryBuilder {
	return &updateQueryBuilder{
		tableID:           tableID,
		columns:           columns,
		columnNameToIndex: columnNameToIndex,
		batch:             []string{},
		batchSize:         0,
	}
}

func (b *updateQueryBuilder) TryAddItem(item *abstract.ChangeItem) bool {
	query, notEmpty := buildQueryUpdate(b.tableID, &b.columns, item, &b.columnNameToIndex)
	if !notEmpty {
		return true
	}

	querySize := len(query)
	if b.batchSize != 0 && querySize+b.batchSize > batchSize {
		return false
	}

	b.batch = append(b.batch, query)
	b.batchSize += querySize
	return true
}

func (b *updateQueryBuilder) BuildQuery() *sinkQuery {
	if len(b.batch) == 0 {
		return nil
	}

	return newSinkQuery(strings.Join(b.batch, "\n"), false)
}

func (b *updateQueryBuilder) NeedKeyChecks() keyChecksStatus {
	return keyChecksNoStatus
}

type deleteQueryBuilder struct {
	checks            keyChecksStatus
	tableID           abstract.TableID
	columns           []abstract.ColSchema
	columnNameToIndex map[string]int
	batch             []string
}

func newDeleteQueryBuilder(
	checks keyChecksStatus,
	tableID abstract.TableID,
	columns []abstract.ColSchema,
	columnNameToIndex map[string]int,
) *deleteQueryBuilder {
	return &deleteQueryBuilder{
		checks:            checks,
		tableID:           tableID,
		columns:           columns,
		columnNameToIndex: columnNameToIndex,
		batch:             []string{},
	}
}

func (b *deleteQueryBuilder) TryAddItem(item *abstract.ChangeItem) bool {
	if len(b.batch) != 0 && len(b.batch)+1 > maxDeleteInBatch {
		return false
	}

	part := buildPartOfQueryDeleteCondition(&b.columns, item, &b.columnNameToIndex)
	b.batch = append(b.batch, part)
	return true
}

func (b *deleteQueryBuilder) BuildQuery() *sinkQuery {
	if len(b.batch) == 0 {
		return nil
	}

	return newSinkQuery(fmt.Sprintf(
		"DELETE FROM `%v`.`%v` WHERE %v;",
		b.tableID.Namespace,
		b.tableID.Name,
		strings.Join(b.batch, " OR "),
	), false)
}

func (b *deleteQueryBuilder) NeedKeyChecks() keyChecksStatus {
	return b.checks
}

type keyChecksHandler struct {
	currentStatus keyChecksStatus
}

func newKeyChecksHandler() *keyChecksHandler {
	return &keyChecksHandler{
		currentStatus: keyChecksNoStatus,
	}
}

func (h *keyChecksHandler) statusToQuery() (*sinkQuery, error) {
	switch h.currentStatus {
	case keyChecksDisabled:
		return newSinkQuery(DisableFKQuery, false), nil
	case keyChecksEnabled:
		return newSinkQuery(EnableFKQuery, false), nil
	default:
		return nil, xerrors.Errorf("Unknown status: %v", h.currentStatus)
	}
}

func (h *keyChecksHandler) applyStatus(status keyChecksStatus) (*sinkQuery, error) {
	if status == keyChecksNoStatus {
		return nil, nil
	}

	switch h.currentStatus {
	case keyChecksNoStatus:
	case keyChecksDisabled:
		if status == keyChecksDisabled {
			return nil, nil
		}
	case keyChecksEnabled:
		if status == keyChecksEnabled {
			return nil, nil
		}
	default:
		return nil, xerrors.Errorf("Unknown handler status: %v", h.currentStatus)
	}

	h.currentStatus = status
	query, err := h.statusToQuery()
	if err != nil {
		return nil, xerrors.Errorf("Can't get query for status '%v': %w", h.currentStatus, err)
	}
	return query, nil
}

type queriesBuilder struct {
	indexes            map[string]tableIndexes
	table              abstract.TableID
	columns            []abstract.ColSchema
	columnNameToIndex  map[string]int
	columnNamesEscaped []string
	conflictUpdate     string

	keyChecks      *keyChecksHandler
	currentBuilder queryBuilder
	queries        []sinkQuery
}

func newQueriesBuilder(indexes map[string]tableIndexes, table abstract.TableID, columns []abstract.ColSchema) *queriesBuilder {
	return &queriesBuilder{
		indexes:            indexes,
		table:              table,
		columns:            columns,
		columnNameToIndex:  columnNameToIndex(&columns),
		columnNamesEscaped: MakeArrBacktickedColumnNames(&columns),
		conflictUpdate:     strings.Join(buildStatementOnDuplicateKeyUpdate(&columns), ",\n"),
		keyChecks:          nil,
		currentBuilder:     nil,
		queries:            nil,
	}
}

func (b *queriesBuilder) buildQuery() error {
	if b.currentBuilder == nil {
		return nil
	}

	query := b.currentBuilder.BuildQuery()
	if query != nil {
		keyChecksQuery, err := b.keyChecks.applyStatus(b.currentBuilder.NeedKeyChecks())
		if err != nil {
			return xerrors.Errorf("Can't apply builder '%T' key checks status '%v': %w",
				b.currentBuilder, b.currentBuilder.NeedKeyChecks(), err)
		}
		if keyChecksQuery != nil {
			b.queries = append(b.queries, *keyChecksQuery)
		}
		b.queries = append(b.queries, *query)
	}
	return nil
}

func (b *queriesBuilder) builderFor(kind writeplan.Kind) (queryBuilder, error) {
	switch kind {
	case writeplan.Upsert:
		return newInsertQueryBuilder(b.indexes, b.table, b.columns, b.columnNameToIndex, b.columnNamesEscaped, b.conflictUpdate), nil
	case writeplan.UpdateIgnore:
		return newUpdateQueryBuilder(b.table, b.columns, b.columnNameToIndex), nil
	case writeplan.Delete:
		return newDeleteQueryBuilder(keyChecksNoStatus, b.table, b.columns, b.columnNameToIndex), nil
	case writeplan.DeleteWithKeyChecks:
		return newDeleteQueryBuilder(keyChecksEnabled, b.table, b.columns, b.columnNameToIndex), nil
	case writeplan.DeleteWithoutKeyChecks:
		return newDeleteQueryBuilder(keyChecksDisabled, b.table, b.columns, b.columnNameToIndex), nil
	default:
		return nil, xerrors.Errorf("unsupported MySQL write operation %d", kind)
	}
}

func (b *queriesBuilder) BuildQueries(plan writeplan.Plan) ([]sinkQuery, error) {
	b.keyChecks = newKeyChecksHandler()
	b.queries = []sinkQuery{}
	b.currentBuilder = nil
	// A change of operation also ends a batch when only the FK policy changes.
	for i, op := range plan.Operations {
		if i > 0 && plan.Operations[i-1].Kind == op.Kind && b.currentBuilder.TryAddItem(op.Item) {
			continue
		}
		if err := b.buildQuery(); err != nil {
			return nil, xerrors.Errorf("cannot finish MySQL query: %w", err)
		}
		builder, err := b.builderFor(op.Kind)
		if err != nil {
			return nil, err
		}
		b.currentBuilder = builder
		if !builder.TryAddItem(op.Item) {
			return nil, xerrors.Errorf("cannot add first item to MySQL builder %T", builder)
		}
	}
	if err := b.buildQuery(); err != nil {
		return nil, xerrors.Errorf("Can't process remaining builder: %w", err)
	}
	if plan.Sequential {
		for i := range b.queries {
			b.queries[i].parallel = false
		}
	}
	return b.queries, nil
}

func (s *sinker) buildQueries(
	table abstract.TableID,
	columns []abstract.ColSchema,
	items []abstract.ChangeItem,
) ([]sinkQuery, error) {
	plan, err := s.planner.Plan(items, columns)
	if err != nil {
		return nil, xerrors.Errorf("cannot plan writes for %s: %w", table.Fqtn(), err)
	}
	builder := newQueriesBuilder(s.indexes, table, columns)
	queries, err := builder.BuildQueries(plan)
	if err != nil {
		return nil, xerrors.Errorf("Can't build queries: %w", err)
	}
	return queries, nil
}

func columnNameToIndex(tableSchema *[]abstract.ColSchema) map[string]int {
	rev := make(map[string]int)
	for i, v := range *tableSchema {
		rev[v.ColumnName] = i
	}
	return rev
}

// Use every column in the delete predicate selected by the planner.
func buildPartOfQueryDeleteCondition(tableSchema *[]abstract.ColSchema, changeItem *abstract.ChangeItem, colNameToIndexInTableSchema *map[string]int) string {
	currentConditions := make([]string, len(changeItem.OldKeys.KeyNames))
	for i, column := range changeItem.OldKeys.KeyNames {
		currentConditions[i] =
			fmt.Sprintf(
				"`%v`=%v",
				changeItem.OldKeys.KeyNames[i],
				CastToMySQL(changeItem.OldKeys.KeyValues[i], (*tableSchema)[(*colNameToIndexInTableSchema)[column]]),
			)
	}
	return "(" + strings.Join(currentConditions, " AND ") + ")"
}

func buildQueryUpdate(table abstract.TableID, tableSchema *[]abstract.ColSchema, changeItem *abstract.ChangeItem, colNameToIndexInTableSchema *map[string]int) (string, bool) {
	predicate := make([]string, 0)
	for i, column := range changeItem.OldKeys.KeyNames {
		columnIndex := (*colNameToIndexInTableSchema)[column]
		if (*tableSchema)[columnIndex].PrimaryKey {
			value := CastToMySQL(changeItem.OldKeys.KeyValues[i], (*tableSchema)[(*colNameToIndexInTableSchema)[column]])
			predicate = append(predicate, fmt.Sprintf("`%v` = %v", column, value))
		}
	}
	if len(predicate) == 0 { // does not have primary keys
		for i, column := range changeItem.OldKeys.KeyNames {
			value := CastToMySQL(changeItem.OldKeys.KeyValues[i], (*tableSchema)[(*colNameToIndexInTableSchema)[column]])
			predicate = append(predicate, fmt.Sprintf("`%v` = %v", column, value))
		}
	}

	setters := make([]string, 0)
	oldColumnValueByName := make(map[string]interface{})
	for i, column := range changeItem.OldKeys.KeyNames {
		oldColumnValueByName[column] = changeItem.OldKeys.KeyValues[i]
	}
	for i, column := range changeItem.ColumnNames {
		newValueCasted := CastToMySQL(changeItem.ColumnValues[i], (*tableSchema)[(*colNameToIndexInTableSchema)[column]])
		if oldValue, ok := oldColumnValueByName[column]; ok {
			oldValueCasted := CastToMySQL(oldValue, (*tableSchema)[(*colNameToIndexInTableSchema)[column]])
			if oldValueCasted != newValueCasted {
				setters = append(setters, fmt.Sprintf("`%v` = %v", column, newValueCasted))
			}
		} else {
			setters = append(setters, fmt.Sprintf("`%v` = %v", column, newValueCasted))
		}
	}

	if len(predicate) != 0 && len(setters) != 0 {
		update := fmt.Sprintf(
			"UPDATE IGNORE `%v`.`%v` SET %v WHERE %v;",
			table.Namespace,
			table.Name,
			strings.Join(setters, ", "),
			strings.Join(predicate, " AND "),
		)
		return update, true
	}
	return "", false
}

// When we are here, guaranteed len(tableSchema)==len(ColumnNames)
func buildPartOfQueryInsert(tableSchema *[]abstract.ColSchema, changeItem *abstract.ChangeItem, colNameToIndexInTableSchema *map[string]int) string {
	vals := make([]string, len(changeItem.ColumnNames))
	for i, n := range changeItem.ColumnNames {
		vals[(*colNameToIndexInTableSchema)[n]] = CastToMySQL(changeItem.ColumnValues[i], (*tableSchema)[(*colNameToIndexInTableSchema)[n]])
	}
	return fmt.Sprintf("(%v)", strings.Join(vals, ","))
}

func breakArrOfStringIntoBatchesByMaxSumLen(strings []string, maxSumLength int) [][]string {
	batches := make([][]string, 0)
	batchLength := 0
	lastIndex := 0
	for i, currString := range strings {
		if batchLength+len(currString) > maxSumLength {
			if i != 0 { // see tests - without it, if 0th elem more than maxSumLength - will be generated empty batch
				batches = append(batches, strings[lastIndex:i])
			}
			lastIndex = i
			batchLength = 0
		} else {
			batchLength += len(currString)
		}
	}
	if lastIndex < len(strings) {
		batches = append(batches, strings[lastIndex:])
	}
	return batches
}

func buildDeleteQueries(table abstract.TableID, deleteConditions []string) []string {
	var result []string
	for i := 0; i < len(deleteConditions); i += maxDeleteInBatch {
		end := i + maxDeleteInBatch

		if end > len(deleteConditions) {
			end = len(deleteConditions)
		}
		deleteQuery := fmt.Sprintf(
			"DELETE FROM `%v`.`%v` WHERE %v;",
			table.Namespace,
			table.Name,
			strings.Join(deleteConditions[i:end], " OR "),
		)
		result = append(result, deleteQuery)
	}
	return result
}

func buildStatementOnDuplicateKeyUpdate(tableSchema *[]abstract.ColSchema) []string {
	conflictUpd := make([]string, 0)
	for _, col := range *tableSchema {
		if !col.PrimaryKey && col.Expression == "" { // if we have "usual" field (not a pkey & not a generated column)
			conflictUpd = append(conflictUpd, fmt.Sprintf("`%v` = VALUES(`%v`)", col.ColumnName, col.ColumnName))
		}
	}
	return conflictUpd
}

const (
	ddlBlockComment = `/\*(?:[^*]|\*+[^*/])*\*+/`
	// MySQL requires whitespace or a control character after --. Match --\n
	// first so an empty comment cannot consume the next line.
	ddlLineComment = `(?:--\n|(?:#|--[[:space:][:cntrl:]])[^\n]*\n)`
)

// Match the headers emitted by schema copy. A fully qualified name in a
// DEFAULT, comment or reference must never take precedence over the object name.
var ddlObjectHeader = regexp.MustCompile(
	`(?i)^\s*(?:CREATE(?:\s+OR\s+REPLACE)?|ALTER|DROP)\s+` +
		`(?:(?:TEMPORARY\s+)?TABLE|(?:ALGORITHM\s*=\s*\w+\s+)?VIEW|FUNCTION|PROCEDURE|TRIGGER)` +
		`(?:\s|` + ddlBlockComment + `|` + ddlLineComment + `)+` +
		`(?:IF\s+(?:NOT\s+)?EXISTS\s+)?`,
)

func setFqtn(ddl string, sourceTableID, destinationTableID abstract.TableID, needSetDB bool) string {
	if sourceTableID == destinationTableID && !needSetDB {
		return ddl
	}

	var result strings.Builder
	remaining := ddl
	for remaining != "" {
		header, body, ok := cutDDLName(remaining, sourceTableID)
		if !ok {
			break
		}
		result.WriteString(header)
		result.WriteString(quotedTableName(destinationTableID))
		remaining = body

		// Routines and triggers start with DROP ... name; CREATE ...
		// Only a semicolon directly after the name can introduce another header.
		if !strings.HasPrefix(body, ";") {
			break
		}
		result.WriteByte(';')
		remaining = body[1:]
	}
	result.WriteString(remaining)
	if ddl != "" && !strings.HasSuffix(ddl, ";") {
		result.WriteByte(';')
	}
	return result.String()
}

func quotedTableName(id abstract.TableID) string {
	return schemacopy.QuoteIdentifier(id.Namespace) + "." + schemacopy.QuoteIdentifier(id.Name)
}

func cutDDLName(ddl string, source abstract.TableID) (string, string, bool) {
	header := ddlObjectHeader.FindString(ddl)
	if header == "" {
		return "", ddl, false
	}

	const whitespace = " \t\r\n"
	const nameSeparators = whitespace + ";,.()[]{}\\/"

	// Match the optional schema first, since it can have the same name as the object.
	rest := ddl[len(header):]
	for _, schema := range []string{schemacopy.QuoteIdentifier(source.Namespace), source.Namespace} {
		afterSchema, ok := strings.CutPrefix(rest, schema)
		if !ok {
			continue
		}
		if afterDot, ok := strings.CutPrefix(strings.TrimLeft(afterSchema, whitespace), "."); ok {
			rest = strings.TrimLeft(afterDot, whitespace)
			break
		}
	}

	variants := []string{
		schemacopy.QuoteIdentifier(source.Namespace + "." + source.Name),
		schemacopy.QuoteIdentifier(source.Name),
		source.Name,
	}
	for _, name := range variants {
		body, ok := strings.CutPrefix(rest, name)
		if ok && (body == "" || strings.ContainsRune(nameSeparators, rune(body[0]))) {
			return header, body, true
		}
	}
	return "", ddl, false
}
