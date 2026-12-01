package mysql

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/util"
)

func TestSource_Include(t *testing.T) {
	t.Run("mysql", func(t *testing.T) {
		src := MysqlSource{}
		t.Run("regexp black white", func(t *testing.T) {
			src.IncludeTableRegex = []string{"^partner.users"}
			src.ExcludeTableRegex = []string{"^partner.statistics_dsp"}
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
		})
		t.Run("regexp black only", func(t *testing.T) {
			src.ExcludeTableRegex = []string{"^partner.statistics_dsp"}
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users_other"}))
		})
		t.Run("regexp blackout whole schema", func(t *testing.T) {
			src.IncludeTableRegex = []string{}
			src.ExcludeTableRegex = []string{"^partner.*"}
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users_other"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "not_partner", Name: "users_other"}))
		})
		t.Run("regexp white only", func(t *testing.T) {
			src.IncludeTableRegex = []string{"^partner.users"}
			src.ExcludeTableRegex = []string{}
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp_other"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
		})
		t.Run("string match black white", func(t *testing.T) {
			src.IncludeTableRegex = []string{"partner.users"}
			src.ExcludeTableRegex = []string{"partner.statistics_dsp"}
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
		})
		t.Run("string match black only", func(t *testing.T) {
			src.ExcludeTableRegex = []string{"partner.statistics_dsp"}
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users_other"}))
		})
		t.Run("string match white only", func(t *testing.T) {
			src.IncludeTableRegex = []string{"partner.users"}
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp_other"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner", Name: "users"}))
		})
		t.Run("has database name", func(t *testing.T) {
			src.ExcludeTableRegex = []string{}
			src.IncludeTableRegex = []string{}
			src.Database = "partner_included"
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp"}))
			require.False(t, src.Include(abstract.TableID{Namespace: "partner", Name: "statistics_dsp_other"}))
			require.True(t, src.Include(abstract.TableID{Namespace: "partner_included", Name: "users"}))
		})
	})
}

func TestMysqlDumpDefaults(t *testing.T) {
	src := MysqlSource{
		ClusterID: "my_cluster",
	}
	src.WithEssentialDefaults()
	require.NoError(t, src.Validate())
	require.Nil(t, src.PreSteps)
	require.Nil(t, src.PostSteps)

	src.WithDefaults()
	require.NoError(t, src.Validate())
	require.NotNil(t, src.PreSteps)
	require.NotNil(t, src.PostSteps)
	require.True(t, src.PreSteps.IndexesAndForeignKeysEnabled())
	require.False(t, src.PostSteps.IndexesAndForeignKeysEnabled())
}

func TestMysqlDumpDefaultsPreserveExplicitValues(t *testing.T) {
	src := MysqlSource{
		PreSteps: &MysqlDumpSteps{
			View:                  false,
			Routine:               false,
			Trigger:               false,
			Tables:                true,
			IndexesAndForeignKeys: util.FalsePtr(),
		},
		PostSteps: &MysqlDumpSteps{
			View:                  false,
			Routine:               false,
			Trigger:               false,
			Tables:                false,
			IndexesAndForeignKeys: util.TruePtr(),
		},
	}

	src.WithMysqlDumpDefaults()

	require.True(t, src.PreSteps.Tables)
	require.False(t, src.PostSteps.Tables)
	require.False(t, src.PreSteps.IndexesAndForeignKeysEnabled())
	require.True(t, src.PostSteps.IndexesAndForeignKeysEnabled())
}

func TestMysqlDumpDefaultsFillLegacyValues(t *testing.T) {
	var src MysqlSource
	require.NoError(t, json.Unmarshal([]byte(`{"PreSteps":{"Tables":true},"PostSteps":{"Tables":false}}`), &src))
	require.Nil(t, src.PreSteps.IndexesAndForeignKeys)
	require.Nil(t, src.PostSteps.IndexesAndForeignKeys)

	src.WithMysqlDumpDefaults()

	require.True(t, src.PreSteps.IndexesAndForeignKeysEnabled())
	require.False(t, src.PostSteps.IndexesAndForeignKeysEnabled())
}
