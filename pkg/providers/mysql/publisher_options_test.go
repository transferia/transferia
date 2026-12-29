package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestPublisherTableSelection(t *testing.T) {
	src := &MysqlSource{Database: "shop", ExcludeTableRegex: []string{"^private$"}}
	orders := abstract.TableID{Namespace: "shop", Name: "orders"}
	private := abstract.TableID{Namespace: "shop", Name: "private"}
	options := newPublisherOptions(standardTableKeys{}, nil)
	route := options.classifier(src, map[abstract.TableID]bool{orders: true, private: true})
	require.Equal(t, rowsAndDDL, route(orders))
	require.Equal(t, skipTable, route(private))
	require.Equal(t, skipTable, route(abstract.TableID{Namespace: "shop", Name: "other"}))
	all := options.classifier(src, nil)
	require.Equal(t, skipTable, all(abstract.TableID{Namespace: "archive", Name: "orders"}))
	require.Equal(t, skipTable, all(abstract.TableID{Namespace: "shop", Name: TableTmKeeper}))
	require.Equal(t, skipTable, all(abstract.TableID{Namespace: "shop", Name: TableTmGtidKeeper}))
}
