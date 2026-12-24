package schemacopy_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/transferia/transferia/pkg/providers/mysql/mysqlrecipe"
	"github.com/transferia/transferia/tests/tcrecipes"
)

func TestMain(m *testing.M) {
	if tcrecipes.Enabled() && os.Getenv("RECIPE_MYSQL_HOST") == "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		container, err := mysqlrecipe.Run(ctx, "mysql:8.0.46")
		if err != nil {
			panic(err)
		}
		defer container.Terminate(context.Background())
	}
	m.Run()
}
