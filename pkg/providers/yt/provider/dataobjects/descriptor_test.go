package dataobjects

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

func TestPartDescriptorDecodeErrorDoesNotExposePayload(t *testing.T) {
	for _, payload := range [][]byte{nil, []byte("invalid-cookie"), []byte(`{"cookie":"secret-cookie"`), []byte(`{"node_id":"invalid-secret-cookie"}`)} {
		table := abstract.TableDescription{Name: "table", Filter: "rows=[0:1]", EtaRow: 1}
		table.SetPayload(payload)
		_, err := DecodeTablePart(table)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "cookie")
	}
}

func TestPartDescriptorPreservesOpenRangeBounds(t *testing.T) {
	txID := yt.TxID(guid.New())
	for _, rng := range []ypath.Range{
		ypath.UpTo(ypath.RowIndex(3)),
		ypath.StartingFrom(ypath.RowIndex(0)),
	} {
		part := NewPart("table", yt.NodeID(guid.New()), []ypath.Range{rng}, 3, []byte("cookie"), txID)
		table, err := part.ToTablePart()
		require.NoError(t, err)
		decoded, err := DecodeTablePart(*table)
		require.NoError(t, err)
		require.Equal(t, part.Ranges(), decoded.Ranges())
	}
}

func TestEmptyPartDescriptorSurvivesTransport(t *testing.T) {
	part := NewPart("empty", yt.NodeID(guid.New()), nil, 0, nil, yt.TxID(guid.New()))
	part.SetColumns([]string{"id"})
	table, err := part.ToTablePart()
	require.NoError(t, err)
	transported := abstract.NewOperationTablePartFromDescription("operation", table).ToTableDescription()
	decoded, err := DecodeTablePart(*transported)
	require.NoError(t, err)
	require.Equal(t, part, decoded)
}

func TestNonEmptyPartDescriptorRequiresCookieAndRanges(t *testing.T) {
	ranges := []ypath.Range{ypath.Interval(ypath.RowIndex(0), ypath.RowIndex(1))}
	part := NewPart("rows", yt.NodeID(guid.New()), ranges, 1, nil, yt.TxID(guid.New()))
	_, err := part.ToTablePart()
	require.ErrorContains(t, err, "requires a partition cookie")

	emptyPart := NewPart("empty", part.NodeID(), nil, 0, nil, part.TxID())
	table, err := emptyPart.ToTablePart()
	require.NoError(t, err)
	table.EtaRow = 1
	table.Filter = "rows=[0:1]"
	_, err = DecodeTablePart(*table)
	require.ErrorContains(t, err, "requires a partition cookie")

	part = NewPart("rows", part.NodeID(), ranges, 1, []byte("cookie"), part.TxID())
	table, err = part.ToTablePart()
	require.NoError(t, err)
	table.Filter = ""
	_, err = DecodeTablePart(*table)
	require.ErrorContains(t, err, "empty partition filter")
}
