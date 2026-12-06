package mongo

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/library/go/core/metrics/solomon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"go.ytsaurus.tech/library/go/core/log/nop"
)

func TestReplicationSourceForTransfer(t *testing.T) {
	perDatabase := MongoReplicationSourcePerDatabase
	patches := MongoReplicationSourcePerDatabaseUpdateDocument
	full := MongoReplicationSourcePerDatabaseFullDocument
	oplog := MongoReplicationSourceOplog
	snapshot := abstract.TransferTypeSnapshotAndIncrement
	increment := abstract.TransferTypeIncrementOnly
	mongoTarget := &MongoDestination{}
	withTransform := &model.Transformation{ExtraTransformers: []abstract.Transformer{nil}}

	for _, tc := range []struct {
		name         string
		transferType abstract.TransferType
		destination  model.Destination
		transform    *model.Transformation
		configured   MongoReplicationSource
		want         MongoReplicationSource
	}{
		{"snapshot and replication", snapshot, mongoTarget, nil, "", patches},
		{"replication only", increment, mongoTarget, nil, "", ""},
		{"snapshot only", abstract.TransferTypeSnapshotOnly, mongoTarget, nil, "", ""},
		{"other target", snapshot, &model.MockDestination{}, nil, "", ""},
		{"transformation", snapshot, mongoTarget, withTransform, "", full},
		{"ambiguous source database", snapshot, &MongoDestination{Database: "merged"}, nil, "", full},
		{"explicit per database", snapshot, mongoTarget, nil, perDatabase, perDatabase},
		{"explicit full document", snapshot, mongoTarget, nil, full, full},
		{"explicit oplog", snapshot, mongoTarget, nil, oplog, oplog},
		{"explicit patches on replication only", increment, mongoTarget, nil, patches, patches},
		{"explicit patches with transformation", snapshot, mongoTarget, withTransform, patches, full},
		{"explicit patches on replication only with transformation", increment, mongoTarget, withTransform, patches, full},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &MongoSource{ReplicationSource: tc.configured}
			p := &Provider{
				logger:   &nop.Logger{},
				registry: solomon.NewRegistry(nil),
				transfer: &model.Transfer{Type: tc.transferType, Src: src, Dst: tc.destination, Transformation: tc.transform},
			}
			result, err := p.Source(nil)
			require.NoError(t, err)
			source := result.(*mongoSource)
			t.Cleanup(source.Stop)
			require.Equal(t, tc.want, source.config.ReplicationSource)
			require.Equal(t, tc.configured, src.ReplicationSource)
		})
	}
}
