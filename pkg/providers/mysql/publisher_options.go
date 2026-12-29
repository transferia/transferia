package mysql

import (
	"slices"
	"time"

	"github.com/transferia/transferia/pkg/abstract"
)

type publisherOptions struct {
	keys     tableKeyPolicy
	location *time.Location
	check    func(binlogSettings) error
	route    func(tableClassifier) tableClassifier
}

func newPublisherOptions(keys tableKeyPolicy, location *time.Location) publisherOptions {
	return publisherOptions{keys: keys, location: location, check: nil, route: nil}
}

func (o publisherOptions) classifier(src *MysqlSource, objects map[abstract.TableID]bool) tableClassifier {
	standard := func(id abstract.TableID) tableRoute {
		if id.Name == TableTmKeeper || id.Name == TableTmGtidKeeper || slices.Contains(reservedBinlogTables, id.Name) {
			return skipTable
		}
		if !src.Include(id) || (len(objects) > 0 && !objects[id]) {
			return skipTable
		}
		return rowsAndDDL
	}
	if o.route != nil {
		return o.route(standard)
	}
	return standard
}
