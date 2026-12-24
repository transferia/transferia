package postgres

import (
	"net/netip"
	"testing"

	"github.com/jackc/pgproto3/v2"
	"github.com/jackc/pgtype"
	pgtypev5 "github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestInetSnapshotMatchesCDC(t *testing.T) {
	processor := defaultChangeProcessor()
	codec := pgtypev5.NewMap()
	for _, tc := range []struct {
		pgType string
		oid    pgtype.OID
		text   string
	}{
		{"inet", pgtype.InetOID, "192.168.1.5"},
		{"inet", pgtype.InetOID, "0.0.0.0"},
		{"inet", pgtype.InetOID, "192.168.1.5/24"},
		{"inet", pgtype.InetOID, "2001:db8::5"},
		{"inet", pgtype.InetOID, "2001:db8::5/32"},
		{"inet", pgtype.InetOID, "::ffff:192.0.2.1"},
		{"inet", pgtype.InetOID, "::ffff:192.0.2.1/120"},
		{"inet", pgtype.InetOID, "::192.0.2.1"},
		{"inet", pgtype.InetOID, "::1"},
		{"inet", pgtype.InetOID, "::2"},
		{"inet", pgtype.InetOID, "::ffff"},
		{"inet", pgtype.InetOID, "::0.1.0.0"},
		{"inet", pgtype.InetOID, "::/0"},
		{"cidr", pgtype.CIDROID, "192.168.1.5/32"},
	} {
		t.Run(tc.pgType+"_"+tc.text, func(t *testing.T) {
			col := &abstract.ColSchema{OriginalType: "pg:" + tc.pgType, DataType: string(PgTypeToYTType(tc.pgType))}
			cdc, err := processor.restoreType(tc.text, tc.oid, col)
			require.NoError(t, err)
			require.Equal(t, tc.text, cdc)

			prefix, err := netip.ParsePrefix(tc.text)
			if err != nil {
				addr := netip.MustParseAddr(tc.text)
				prefix = netip.PrefixFrom(addr, addr.BitLen())
			}
			binary, err := codec.Encode(uint32(tc.oid), pgtypev5.BinaryFormatCode, prefix, nil)
			require.NoError(t, err)
			for format, raw := range map[int16][]byte{pgtype.TextFormatCode: []byte(tc.text), pgtype.BinaryFormatCode: binary} {
				field := &pgproto3.FieldDescription{DataTypeOID: uint32(tc.oid), Format: format}
				u, err := NewUnmarshaller(&UnmarshallerData{}, &processor.connInfo, col, field)
				require.NoError(t, err)
				snapshot, err := u.Cast(raw)
				require.NoError(t, err)
				require.Equal(t, cdc, snapshot, "snapshot format %d", format)
				null, err := u.Cast(nil)
				require.NoError(t, err)
				require.Nil(t, null)
			}
		})
	}
}
