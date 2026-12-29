package dblog

import (
	"context"
	"reflect"
	"slices"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/dblog"
)

type walPart struct {
	id         string
	router     *PartRouter
	primaryKey []string
}

// WALFilter applies each row effect only to its immutable owner.
// Ownership is selected by the caller; row LSNs do not define commit order.
type WALFilter struct {
	tables           map[abstract.TableID][]walPart
	partIDs          map[string]bool
	forwardKeeperDDL bool
}

func NewWALFilter(parts []Part) (*WALFilter, error) {
	var filter WALFilter
	for _, part := range parts {
		if err := filter.AddPart(part); err != nil {
			return nil, err
		}
	}
	return &filter, nil
}

// AddPart starts routing WAL for this part. A zero-value filter owns no rows.
func (f *WALFilter) AddPart(part Part) error {
	if part.ID == "" || f.partIDs[part.ID] || part.Table.Name == "" {
		return xerrors.Errorf("WAL filter has an empty or duplicate part identity")
	}
	if part.Table.Name == SignalTableName || part.Table.IsSystemTable() {
		return xerrors.Errorf("snapshot WAL part %s cannot own system table %s", part.ID, part.Table.Fqtn())
	}
	owner := walPart{id: part.ID, router: nil, primaryKey: make([]string, len(part.PrimaryKey))}
	for i, column := range part.PrimaryKey {
		owner.primaryKey[i] = column.Schema.ColumnName
	}
	if len(owner.primaryKey) == 0 {
		return xerrors.Errorf("WAL part %s has no primary key", part.ID)
	}
	switch part.Mode {
	case TableModeRanges:
		router, err := NewPartRouter(part)
		if err != nil {
			return xerrors.Errorf("route WAL part %s: %w", part.ID, err)
		}
		owner.router = router
	case TableModeUnsharded:
	default:
		return xerrors.Errorf("unsupported WAL part mode %q", part.Mode)
	}
	owners := f.tables[part.Table]
	if len(owners) != 0 {
		if owners[0].router == nil || owner.router == nil {
			return xerrors.Errorf("unsharded WAL table has multiple owners")
		}
		if !reflect.DeepEqual(owners[0].router.order.columns, part.PrimaryKey) {
			return xerrors.Errorf("WAL parts for table %s have different primary keys", part.Table.Fqtn())
		}
	}
	if f.tables == nil {
		f.tables = make(map[abstract.TableID][]walPart)
		f.partIDs = make(map[string]bool)
	}
	f.tables[part.Table] = append(owners, owner)
	f.partIDs[part.ID] = true
	return nil
}

// ResolveKeyImages supplies the same PostgreSQL equality for chunk rows and WAL
// rows. Unsharded fallback keeps the existing DBLog key resolver instead.
func (f *WALFilter) ResolveKeyImages(item *abstract.ChangeItem) (string, string, error) {
	if item == nil {
		return "", "", xerrors.Errorf("cannot resolve a nil WAL row")
	}
	owners := f.tables[item.TableID()]
	if len(owners) == 0 || owners[0].router == nil {
		return "", "", xerrors.Errorf("table %s has no local key comparator", item.TableID().Fqtn())
	}
	owner := &owners[0]
	oldKey, newKey, err := primaryKeyValues(item, owner.primaryKey)
	if err != nil {
		return "", "", xerrors.Errorf("extract keys for table %s: %w", item.TableID().Fqtn(), err)
	}
	var oldKeyID, newKeyID string
	if oldKey != nil {
		oldKeyID, err = owner.router.order.KeyID(oldKey)
		if err != nil {
			return "", "", xerrors.Errorf("identify old key for table %s: %w", item.TableID().Fqtn(), err)
		}
	}
	if newKey != nil {
		newKeyID, err = owner.router.order.KeyID(newKey)
		if err != nil {
			return "", "", xerrors.Errorf("identify new key for table %s: %w", item.TableID().Fqtn(), err)
		}
	}
	return oldKeyID, newKeyID, nil
}

// Normalize routes every owned row effect in input order.
func (f *WALFilter) Normalize(ctx context.Context, items []abstract.ChangeItem) ([]abstract.ChangeItem, error) {
	if len(items) == 0 {
		return nil, nil
	}
	var result []abstract.ChangeItem
	if len(f.tables) != 0 {
		result = make([]abstract.ChangeItem, 0, len(items))
	}
	for i := range items {
		if err := ctx.Err(); err != nil {
			return nil, xerrors.Errorf("normalize WAL: %w", err)
		}
		item := &items[i]
		// Keeper sends its DDL in a separate batch before the worker reads WAL.
		if len(items) == 1 && item.Kind == abstract.PgDDLKind {
			if f.forwardKeeperDDL {
				result = append(result, *item)
			}
			continue
		}
		table := item.TableID()
		switch item.Kind {
		case abstract.InsertKind, abstract.UpdateKind, abstract.DeleteKind:
		default:
			return nil, xerrors.Errorf("unexpected event in snapshot WAL: %q for %s at LSN %d", item.Kind, table.Fqtn(), item.LSN)
		}
		owners := f.tables[table]
		if len(owners) == 0 {
			continue
		}
		oldKey, newKey, err := primaryKeyValues(item, owners[0].primaryKey)
		if err != nil {
			return nil, err
		}
		oldOwner, oldNormalizedKey, err := findKeyOwner(owners, oldKey)
		if err != nil {
			return nil, xerrors.Errorf("old key for %s: %w", table.Fqtn(), err)
		}
		newOwner, newNormalizedKey, err := findKeyOwner(owners, newKey)
		if err != nil {
			return nil, xerrors.Errorf("new key for %s: %w", table.Fqtn(), err)
		}
		var sameKey bool
		if oldOwner != nil && oldOwner == newOwner {
			switch {
			case oldOwner.router == nil:
				sameKey = reflect.DeepEqual(oldKey, newKey)
			default:
				sameKey = oldOwner.router.order.compare(oldNormalizedKey, newNormalizedKey) == 0
			}
		}
		if oldOwner != nil && !sameKey {
			deletion := *item
			deletion.Kind = abstract.DeleteKind
			deletion.ColumnNames = nil
			deletion.ColumnValues = nil
			deletion.OldKeys = abstract.OldKeysType{KeyNames: oldOwner.primaryKey, KeyValues: oldKey, KeyTypes: nil}
			deletion.PartID = oldOwner.id
			result = append(result, deletion)
		}
		if newOwner != nil {
			write, err := normalizeWrite(item, sameKey, newOwner, oldKey)
			if err != nil {
				return nil, xerrors.Errorf("new image for %s at LSN %d: %w", table.Fqtn(), item.LSN, err)
			}
			result = append(result, write)
		}
	}
	// The sink may keep or modify the outgoing slices. Each change owns its copy.
	for i := range result {
		row := &result[i]
		row.ColumnNames = slices.Clone(row.ColumnNames)
		row.ColumnValues = slices.Clone(row.ColumnValues)
		row.OldKeys.KeyNames = slices.Clone(row.OldKeys.KeyNames)
		row.OldKeys.KeyValues = slices.Clone(row.OldKeys.KeyValues)
	}
	return result, nil
}

// primaryKeyValues extracts typed source PK images in primaryKey order.
// INSERT has no old image and DELETE has no new image. UPDATE requires both,
// independently of KeysChanged and without converting values to SQL literals.
func primaryKeyValues(item *abstract.ChangeItem, primaryKey []string) (oldKey, newKey []any, err error) {
	switch item.Kind {
	case abstract.InsertKind:
		newKey, err = primaryKeyImage(item.ColumnNames, item.ColumnValues, primaryKey)
	case abstract.DeleteKind:
		oldKey, err = primaryKeyImage(item.OldKeys.KeyNames, item.OldKeys.KeyValues, primaryKey)
	case abstract.UpdateKind:
		oldKey, err = primaryKeyImage(item.OldKeys.KeyNames, item.OldKeys.KeyValues, primaryKey)
		if err == nil {
			newKey, err = primaryKeyImage(item.ColumnNames, item.ColumnValues, primaryKey)
		}
	default:
		return nil, nil, xerrors.Errorf("primary key images are unsupported for kind %q", item.Kind)
	}
	if err != nil {
		return nil, nil, xerrors.Errorf("primary key images for %s.%s %s: %w", item.Schema, item.Table, item.Kind, err)
	}
	return oldKey, newKey, nil
}

func primaryKeyImage(names []string, values []any, primaryKey []string) ([]any, error) {
	if len(names) != len(values) {
		return nil, xerrors.Errorf("image has %d column names but %d values", len(names), len(values))
	}
	key := make([]any, len(primaryKey))
	for i, name := range primaryKey {
		index := slices.Index(names, name)
		if index < 0 {
			return nil, xerrors.Errorf("image is missing primary key column %q", name)
		}
		if values[index] == nil {
			return nil, xerrors.Errorf("primary key column %q is null", name)
		}
		key[i] = values[index]
	}
	return key, nil
}

// Only active parts can own a WAL key. An unsharded table has one owner and keeps every change.
func findKeyOwner(parts []walPart, key []any) (*walPart, []localKeyValue, error) {
	if key == nil {
		return nil, nil, nil
	}
	if parts[0].router == nil {
		return &parts[0], nil, nil
	}
	order := parts[0].router.order
	values, err := order.normalize(key)
	if err != nil {
		return nil, nil, err
	}
	var owner *walPart
	for i := range parts {
		if parts[i].router.contains(values) {
			if owner != nil {
				return nil, nil, xerrors.Errorf("ranges overlap at one WAL mutation")
			}
			owner = &parts[i]
		}
	}
	if owner == nil {
		return nil, nil, nil
	}
	return owner, values, nil
}

func normalizeWrite(item *abstract.ChangeItem, sameKey bool, owner *walPart, oldKey []any) (abstract.ChangeItem, error) {
	if len(item.TableSchema.Columns()) == 0 {
		return abstract.ChangeItem{}, xerrors.Errorf("emission schema is missing")
	}
	write := *item
	write.PartID = owner.id
	if name, missing := dblog.MissingWritableColumn(item); missing {
		if sameKey {
			// Outside a snapshot collision, keep omitted TOAST values on the destination.
			// An UPDATE moving a key, in contrast, must supply the entire new row.
			write.OldKeys = abstract.OldKeysType{KeyNames: owner.primaryKey, KeyValues: oldKey, KeyTypes: nil}
			return write, nil
		}
		if item.Kind == abstract.UpdateKind {
			return abstract.ChangeItem{}, abstract.NewFatalError(xerrors.Errorf("missing writable column %q in UPDATE. "+
				"For unchanged TOAST values, set REPLICA IDENTITY FULL on %s and start a new snapshot", name, item.TableID().Fqtn()))
		}
		return abstract.ChangeItem{}, xerrors.Errorf("missing writable column %q", name)
	}
	write.Kind = abstract.InsertKind
	// Dropping the old FULL image makes the sink write all restored columns.
	write.OldKeys = abstract.EmptyOldKeys()
	return write, nil
}
