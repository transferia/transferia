package validator

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/test/canon"
	"github.com/transferia/transferia/pkg/abstract"
)

type CanonizatorSink struct {
	formatJSON            func([]abstract.ChangeItem, []byte) ([]byte, error)
	rows                  []abstract.ChangeItem
	t                     *testing.T
	commited              bool
	cntr                  int
	skipEmptySubtest      bool
	changeItemMiddlewares []func(items []abstract.ChangeItem) []abstract.ChangeItem
}

var _ abstract.Committable = (*CanonizatorSink)(nil)

func RemoveVariableFieldsRowMiddleware(items []abstract.ChangeItem) []abstract.ChangeItem {
	for i := range items {
		items[i].LSN = 0
		items[i].CommitTime = 0
		items[i].TxID = ""
		items[i].ID = 0
	}
	return items
}

func (c *CanonizatorSink) Close() error {
	if c.commited {
		if len(c.rows) > 0 {
			logger.Log.Error("pushed rows list is not empty for commited sink")
		}
		c.commited = false
		return nil
	}

	if c.skipEmptySubtest && len(c.rows) == 0 {
		return nil
	}

	c.t.Run(fmt.Sprintf("canon %v", c.cntr), func(t *testing.T) {
		for _, mw := range c.changeItemMiddlewares {
			c.rows = mw(c.rows)
		}
		if len(c.rows) > 0 {
			var typedChanges []abstract.TypedChangeItem
			for _, row := range c.rows {
				typedChanges = append(typedChanges, abstract.TypedChangeItem(row))
			}
			rawJSON, err := json.MarshalIndent(typedChanges, "", "    ")
			require.NoError(t, err)
			if c.formatJSON != nil {
				rawJSON, err = c.formatJSON(c.rows, rawJSON)
				require.NoError(t, err)
			}
			fmt.Println(string(rawJSON))
			canon.SaveJSON(t, string(rawJSON))
		}
	})
	c.cntr++
	return nil
}

func (c *CanonizatorSink) Push(items []abstract.ChangeItem) error {
	for _, row := range items {
		if !row.IsRowEvent() || row.IsSystemTable() {
			logger.Log.Info("non-row event presented")
			continue
		}
		c.rows = append(c.rows, row)
	}
	return nil
}

func (c *CanonizatorSink) Commit(_ context.Context) error {
	c.commited = true
	return nil
}

// CanonizatorWithJSONFormatter lets a fixture preserve its JSON spelling using the original rows.
func CanonizatorWithJSONFormatter(t *testing.T, format func([]abstract.ChangeItem, []byte) ([]byte, error)) func() abstract.Sinker {
	return func() abstract.Sinker {
		return &CanonizatorSink{
			t:                     t,
			formatJSON:            format,
			changeItemMiddlewares: []func([]abstract.ChangeItem) []abstract.ChangeItem{RemoveVariableFieldsRowMiddleware},
		}
	}
}

func Canonizator(
	t *testing.T,
	changeItemMiddlewares ...func(item []abstract.ChangeItem) []abstract.ChangeItem,
) func() abstract.Sinker {
	return func() abstract.Sinker {
		return &CanonizatorSink{
			t:                     t,
			changeItemMiddlewares: append(changeItemMiddlewares, RemoveVariableFieldsRowMiddleware),
		}
	}
}

// CanonizatorSkipEmptyClose is like Canonizator, but a sink that never
// received row events does not register a canon subtest on Close.
//
// The abstract1 snapshot flow creates several sink instances per activation
// (control-event service sinks, per-part data sink, end-destination sink).
// Without the skip, the first empty sink claims the "canon 0" subtest name
// and the data sink's canon lands in a "#01" variant (duplicate subtest names
// are suffixed by the testing framework).
func CanonizatorSkipEmptyClose(
	t *testing.T,
	changeItemMiddlewares ...func(item []abstract.ChangeItem) []abstract.ChangeItem,
) func() abstract.Sinker {
	return func() abstract.Sinker {
		return &CanonizatorSink{
			t:                     t,
			skipEmptySubtest:      true,
			changeItemMiddlewares: append(changeItemMiddlewares, RemoveVariableFieldsRowMiddleware),
		}
	}
}
