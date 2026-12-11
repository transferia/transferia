package dataobjects

import (
	"encoding/json"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

type partDescriptor struct {
	NodeID  yt.NodeID `json:"node_id"`
	TxID    yt.TxID   `json:"tx_id"`
	Columns []string  `json:"columns"`
	Cookie  []byte    `json:"cookie,omitempty"`
}

// DecodeTablePart restores the identity and opaque cookie recorded by the primary.
func DecodeTablePart(table abstract.TableDescription) (*Part, error) {
	var descriptor partDescriptor
	if err := json.Unmarshal(table.GetPayload(), &descriptor); err != nil {
		// Do not include the raw cookie or descriptor in errors.
		return nil, xerrors.New("invalid YT part descriptor")
	}
	if descriptor.NodeID == (yt.NodeID{}) || descriptor.TxID == (yt.TxID{}) {
		return nil, xerrors.New("YT part requires nonempty node and snapshot transaction ids")
	}
	var ranges []ypath.Range
	if len(descriptor.Cookie) == 0 {
		if table.EtaRow != 0 || table.Filter != "" {
			return nil, xerrors.New("YT part requires a partition cookie")
		}
	} else {
		var err error
		ranges, err = FilterToRanges(table.Filter)
		if err != nil {
			return nil, xerrors.Errorf("invalid YT part ranges: %w", err)
		}
	}
	part := NewPart(table.Name, descriptor.NodeID, ranges, table.EtaRow, descriptor.Cookie, descriptor.TxID)
	part.columns = descriptor.Columns
	return part, nil
}
