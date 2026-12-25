package recipe

import (
	"context"
	"os"
	"testing"

	provider_yt "github.com/transferia/transferia/pkg/providers/yt"
)

func Main(m *testing.M) {
	ctx := context.Background()
	container, err := RunContainer(ctx)
	if err != nil {
		panic(err)
	}
	defer container.Terminate(ctx)

	proxy, err := container.ConnectionHost(ctx)
	if err != nil {
		panic(err)
	}
	if err := os.Setenv("YT_PROXY", proxy); err != nil {
		panic(err)
	}
	provider_yt.InitExe()
	m.Run()
}
