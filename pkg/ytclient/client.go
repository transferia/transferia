package ytclient

import (
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/go/yt"
)

// NewHTTP applies logger and transport options to a copy of cfg.
func NewHTTP(cfg yt.Config, lgr log.Logger, opts ...HTTPOption) (yt.Client, error) {
	return NewYtClientWrapper(HTTP, lgr, &cfg, opts...)
}
