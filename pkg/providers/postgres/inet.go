package postgres

import (
	"net/netip"
	"strconv"

	"github.com/jackc/pgtype"
	pgtypev5 "github.com/jackc/pgx/v5/pgtype"
	"github.com/transferia/transferia/library/go/core/xerrors"
)

// inetText keeps PostgreSQL text output as-is. pgtype.Inet would unmap
// IPv4-mapped IPv6 addresses and add a host mask that CDC does not emit.
type inetText struct {
	pgtype.Text
}

func (v *inetText) DecodeBinary(ci *pgtype.ConnInfo, src []byte) error {
	if src == nil {
		return v.Text.DecodeText(ci, nil)
	}
	plan := pgtypev5.InetCodec{}.PlanScan(nil, pgtypev5.InetOID, pgtypev5.BinaryFormatCode, v)
	if err := plan.Scan(src, v); err != nil {
		return xerrors.Errorf("failed to decode binary inet: %w", err)
	}
	return nil
}

func (v *inetText) ScanNetipPrefix(prefix netip.Prefix) error {
	if !prefix.IsValid() {
		return xerrors.New("invalid inet prefix")
	}
	addr := prefix.Addr()
	text := addr.String()
	// inet_net_ntop prints a dotted tail after exactly six leading zero
	// groups. Seven groups stay compressed (e.g. ::2). Addr.String already
	// handles IPv4-mapped addresses (::ffff:192.0.2.1).
	if addr.Is6() && !addr.Is4In6() {
		ip := addr.As16()
		if [12]byte(ip[:12]) == [12]byte{} && (ip[12] != 0 || ip[13] != 0) {
			text = "::" + netip.AddrFrom4([4]byte(ip[12:])).String()
		}
	}
	if prefix.Bits() != addr.BitLen() {
		text += "/" + strconv.Itoa(prefix.Bits())
	}
	return v.Text.Set(text)
}
