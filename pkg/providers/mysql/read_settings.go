package mysql

import (
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract/model"
	debezium_parameters "github.com/transferia/transferia/pkg/debezium/parameters"
)

type readSettings struct {
	homo     bool
	timezone string
}

func effectiveReadSettings(src *MysqlSource, dst model.Destination) readSettings {
	settings := readSettings{
		homo:     src.IsHomo || (dst != nil && dst.GetProviderType() == ProviderType && !src.PlzNoHomo),
		timezone: src.Timezone,
	}
	if serializer, ok := dst.(model.Serializable); ok {
		format, _ := serializer.Serializer()
		if format.Name == model.SerializationFormatDebezium {
			settings.timezone = debezium_parameters.GetMysqlTimeZone(format.Settings)
		}
	}
	return settings
}

func (p *Provider) prepareReadSource() (*MysqlSource, error) {
	src, ok := p.transfer.Src.(*MysqlSource)
	if !ok {
		return nil, xerrors.Errorf("unexpected target type: %T", p.transfer.Dst)
	}
	settings := effectiveReadSettings(src, p.transfer.Dst)
	// Activate observes the mode set while listing tables.
	if src.IsHomo != settings.homo {
		src.IsHomo = settings.homo
	}
	if src.Timezone != settings.timezone {
		src.Timezone = settings.timezone
	}
	return src, nil
}
