package tests

import (
	"testing"

	"github.com/transferia/transferia/pkg/providers/postgres/pgrecipe"
	"github.com/transferia/transferia/tests/tcrecipes"
)

func TestMain(m *testing.M) {
	if tcrecipes.Enabled() {
		// The first recipe call for this prefix initializes the shared container.
		pgrecipe.RecipeSource(pgrecipe.WithPrefix(""), pgrecipe.WithInitDir("test_scripts"))
	}
	m.Run()
}
