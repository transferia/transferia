package yt_client

import (
	"github.com/transferia/transferia/pkg/ytclient"
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/go/yt"
)

type ClientType = ytclient.ClientType

const (
	HTTP = ytclient.HTTP
	RPC  = ytclient.RPC
)

type HTTPOption = ytclient.HTTPOption

func WithReadBufferSize(size int) HTTPOption {
	return ytclient.WithReadBufferSize(size)
}

// Deprecated: use ytclient.NewHTTP for HTTP clients.
func NewYtClientWrapper(
	clientType ClientType, lgr log.Logger, cfg *yt.Config, opts ...HTTPOption,
) (yt.Client, error) {
	return ytclient.NewYtClientWrapper(clientType, lgr, cfg, opts...)
}
