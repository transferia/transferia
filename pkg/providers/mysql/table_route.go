package mysql

import (
	"bytes"

	"github.com/pingcap/parser/ast"
	pingcap_format "github.com/pingcap/parser/format"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
)

type tableRoute uint8

const (
	skipTable tableRoute = iota
	rowsOnly
	rowsAndDDL
)

type tableClassifier func(abstract.TableID) tableRoute

func routeIncluded(include func(string, string) bool) tableClassifier {
	return func(id abstract.TableID) tableRoute {
		if include != nil && !include(id.Namespace, id.Name) {
			return skipTable
		}
		return rowsAndDDL
	}
}

func (c *Canal) routeTable(id abstract.TableID) tableRoute {
	if c.tableMatchCache == nil {
		return rowsAndDDL
	}
	c.tableLock.RLock()
	route, ok := c.tableMatchCache[id]
	c.tableLock.RUnlock()
	if ok {
		return route
	}
	route = c.classify(id)
	if route != skipTable && c.globalExcluded(id.Namespace+"."+id.Name) {
		route = skipTable
	}
	c.tableLock.Lock()
	c.tableMatchCache[id] = route
	c.tableLock.Unlock()
	return route
}

type ddlRoute struct {
	action      tableRoute
	replacement []byte
	tables      []abstract.TableID
}

// Invalidate every matching table, but forward only the DROP targets that
// accept DDL. A nil replacement keeps the original statement text.
func (c *Canal) routeDDL(database string, stmt ast.StmtNode) (ddlRoute, error) {
	var result ddlRoute
	drop, _ := stmt.(*ast.DropTableStmt)
	var targets []*ast.TableName
	for i, n := range c.ddlTargets(stmt) {
		id := abstract.TableID{Namespace: n.db, Name: n.table}
		if id.Namespace == "" {
			id.Namespace = database
		}
		route := c.routeTable(id)
		if route == skipTable {
			continue
		}
		if err := c.updateTable(id.Namespace, id.Name); err != nil {
			return result, err
		}
		result.action = max(result.action, route)
		if route != rowsAndDDL {
			continue
		}
		result.tables = append(result.tables, id)
		if drop != nil {
			targets = append(targets, drop.Tables[i])
		}
	}
	if drop == nil || len(targets) == 0 || len(targets) == len(drop.Tables) {
		return result, nil
	}

	filtered := *drop
	filtered.Tables = targets
	var query bytes.Buffer
	if err := filtered.Restore(pingcap_format.NewRestoreCtx(pingcap_format.DefaultRestoreFlags, &query)); err != nil {
		return result, xerrors.Errorf("failed to restore filtered DROP statement: %w", err)
	}
	result.replacement = query.Bytes()
	return result, nil
}
