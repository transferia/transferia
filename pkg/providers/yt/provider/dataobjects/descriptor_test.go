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
