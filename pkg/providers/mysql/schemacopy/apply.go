package schemacopy

import (
	"errors"
	"fmt"
	"strings"
	"time"

	mysql_driver "github.com/go-sql-driver/mysql"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"golang.org/x/sync/errgroup"
)

const (
	tableAlreadyExistsErrorCode      = uint16(1050)
	duplicateKeyNameErrorCode        = uint16(1061)
	tableOrViewNotExistsErrorCode    = uint16(1146)
	routineAlreadyExistsErrorCode    = uint16(1304)
	triggerAlreadyExistsErrorCode    = uint16(1359)
	foreignKeyAlreadyExistsErrorCode = uint16(1826)
)

type ddlValue struct {
	statement          string
	fallbackStatements []string
	extraStatements    []string
	commitTime         time.Time
	schema             string
	name               string
}

func applyDDLsConcurrently(ddls []ddlValue, pushers []abstract.Pusher) error {
	if len(ddls) == 0 {
		return nil
	}
	if len(pushers) > len(ddls) {
		pushers = pushers[:len(ddls)]
	}

	jobs := make(chan int)
	errs := make([]error, len(ddls))
	var group errgroup.Group
	for _, pusher := range pushers {
		group.Go(func() error {
			for i := range jobs {
				errs[i] = applyDDLs(ddls[i:i+1], pusher)
			}
			return nil
		})
	}

	for i := range ddls {
		jobs <- i
	}
	close(jobs)

	if err := group.Wait(); err != nil {
		return xerrors.Errorf("unable to wait for index DDL workers: %w", err)
	}

	return errors.Join(errs...)
}

func applyDDLs(ddls []ddlValue, pusher abstract.Pusher) error {
	toPush := ddls
	for retry := false; len(toPush) > 0; retry = true {
		var newToPush []ddlValue
		for _, ddl := range toPush {
			err := applyDDL(ddl, pusher)
			if err == nil {
				continue
			}
			if isMySQLErrorCode(err, tableOrViewNotExistsErrorCode) {
				newToPush = append(newToPush, ddl)
				continue
			}
			return xerrors.Errorf("Unable to apply ddl for table %v: %w", ddl.name, err)
		}
		if retry && len(toPush) == len(newToPush) {
			var statements, tableNames []string
			for _, ddl := range toPush {
				statements = append(statements, ddl.statement)
				tableNames = append(tableNames, ddl.name)
			}
			logger.Log.Warnf("Unable to apply ddls:\n%v", statements)
			return xerrors.Errorf("Unable to apply ddls for tables %v", tableNames)
		}
		toPush = newToPush
	}

	return nil
}

func applyDDL(ddl ddlValue, pusher abstract.Pusher) error {
	var item abstract.ChangeItem
	item.Kind = abstract.DDLKind
	item.CommitTime = uint64(ddl.commitTime.UnixNano())
	item.ColumnValues = []interface{}{ddl.statement}
	item.Schema = ddl.schema
	item.Table = ddl.name
	if err := pusher([]abstract.ChangeItem{item}); err != nil {
		if isMySQLErrorCode(err, duplicateKeyNameErrorCode) && len(ddl.fallbackStatements) > 0 {
			if fallbackErr := applyRelatedDDLs(ddl, ddl.fallbackStatements, pusher); fallbackErr != nil {
				return xerrors.Errorf("unable to apply fallback index ddl for table %v: %w", ddl.name, fallbackErr)
			}
		} else if !isAlreadyExistsError(err) {
			logger.Log.Warnf("Unable to apply ddl:\n%v\nerr:%v", ddl.statement, err)
			return xerrors.Errorf("unable to apply ddl for table %v: %w", ddl.name, err)
		}
	}
	if err := applyRelatedDDLs(ddl, ddl.extraStatements, pusher); err != nil {
		return xerrors.Errorf("unable to apply extra index ddl for table %v: %w", ddl.name, err)
	}
	return nil
}

func applyRelatedDDLs(ddl ddlValue, statements []string, pusher abstract.Pusher) error {
	ddl.fallbackStatements = nil
	ddl.extraStatements = nil
	for _, statement := range statements {
		ddl.statement = statement
		if err := applyDDL(ddl, pusher); err != nil {
			return xerrors.Errorf("unable to apply related ddl: %w", err)
		}
	}
	return nil
}

func buildIndexDDLValue(table statementID, ddls []string) ddlValue {
	regularDDLs := make([]string, 0, len(ddls))
	fulltextDDLs := make([]string, 0)
	for _, ddl := range ddls {
		if isFulltextIndexDDL(ddl) {
			fulltextDDLs = append(fulltextDDLs, ddl)
		} else {
			regularDDLs = append(regularDDLs, ddl)
		}
	}

	value := ddlValue{
		statement:          "",
		fallbackStatements: nil,
		extraStatements:    nil,
		commitTime:         time.Now(),
		schema:             table.Namespace,
		name:               table.Name,
	}
	if len(regularDDLs) > 0 {
		value.statement = groupIndexDDLs(table, regularDDLs)
		value.fallbackStatements = regularDDLs
		value.extraStatements = fulltextDDLs
		return value
	}

	value.statement = fulltextDDLs[0]
	value.extraStatements = fulltextDDLs[1:]
	return value
}

func isFulltextIndexDDL(ddl string) bool {
	upper := strings.ToUpper(ddl)
	return strings.Contains(upper, " ADD FULLTEXT KEY ") || strings.Contains(upper, " ADD FULLTEXT INDEX ")
}

func groupIndexDDLs(table statementID, ddls []string) string {
	prefix := fmt.Sprintf("ALTER TABLE `%s`.`%s` ", table.Namespace, table.Name)
	clauses := make([]string, 0, len(ddls))
	for _, ddl := range ddls {
		clauses = append(clauses, strings.TrimPrefix(ddl, prefix))
	}
	return prefix + strings.Join(clauses, ", ")
}

func alterTableAdd(table statementID, clause string) string {
	return fmt.Sprintf("ALTER TABLE `%s`.`%s` ADD %s", table.Namespace, table.Name, clause)
}

func isMySQLErrorCode(err error, code uint16) bool {
	mysqlError := new(mysql_driver.MySQLError)
	return xerrors.As(err, &mysqlError) && mysqlError.Number == code
}

func isAlreadyExistsError(err error) bool {
	mysqlError := new(mysql_driver.MySQLError)
	if !xerrors.As(err, &mysqlError) {
		return false
	}
	switch mysqlError.Number {
	case tableAlreadyExistsErrorCode,
		duplicateKeyNameErrorCode,
		routineAlreadyExistsErrorCode,
		triggerAlreadyExistsErrorCode,
		foreignKeyAlreadyExistsErrorCode:
		return true
	default:
		return false
	}
}
