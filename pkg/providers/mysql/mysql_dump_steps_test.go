package mysql

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMysqlObjectTransferSettingsLegacy(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		tables      MysqlObjectTransferStage
	}{
		{"missing", "{}", "PRE"},
		{"empty pre", `{"PreSteps":{}}`, "NEVER"},
		{"pre", `{"PreSteps":{"Tables":true,"IndexesAndForeignKeys":true}}`, "PRE"},
		{"post", `{"PreSteps":{},"PostSteps":{"Tables":true,"IndexesAndForeignKeys":true}}`, "POST"},
		{"both index flags", `{"PreSteps":{"IndexesAndForeignKeys":true},"PostSteps":{"IndexesAndForeignKeys":true}}`, "NEVER"},
		{"conflict with default", `{"PostSteps":{"Tables":true}}`, "PRE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var src MysqlSource
			require.NoError(t, json.Unmarshal([]byte(tc.input), &src))
			got, err := src.ResolveObjectTransferSettings()
			require.NoError(t, err)
			require.Equal(t, tc.tables, got.Tables)
			require.Equal(t, MysqlObjectTransferStagePre, got.IndexesAndForeignKeys)
			require.Equal(t, got, src.ToStorageParams().ObjectTransferSettings)
		})
	}
}

func TestMysqlObjectTransferSettingsMixed(t *testing.T) {
	for _, stage := range []MysqlObjectTransferStage{"", "NEVER", "POST", "invalid"} {
		t.Run(string(stage), func(t *testing.T) {
			var src MysqlSource
			require.NoError(t, json.Unmarshal([]byte(`{"PreSteps":{"Tables":true,"View":true},"PostSteps":{"View":true,"Trigger":true}}`), &src))
			src.ObjectTransferSettings.View = stage
			src.ObjectTransferSettings.IndexesAndForeignKeys = MysqlObjectTransferStagePost
			before, err := json.Marshal(src)
			require.NoError(t, err)
			if stage == "invalid" {
				err := src.Validate()
				require.ErrorContains(t, err, "View")
				require.ErrorContains(t, err, "invalid")
				_, err = NewStorage(src.ToStorageParams(), nil)
				require.ErrorContains(t, err, "unresolved MySQL transfer stage")
			} else {
				pre, err := src.SchemaCopySteps(MysqlSchemaPhasePre)
				require.NoError(t, err)
				require.Equal(t, &MysqlDumpSteps{Tables: true, View: stage == MysqlObjectTransferStageUnspecified}, pre)
				post, err := src.SchemaCopySteps(MysqlSchemaPhasePost)
				require.NoError(t, err)
				require.Equal(t, &MysqlDumpSteps{View: stage == "POST", Trigger: true, IndexesAndForeignKeys: true}, post)
			}
			after, err := json.Marshal(src)
			require.NoError(t, err)
			require.JSONEq(t, string(before), string(after))
		})
	}
}

func TestAfterSnapshotDumpSteps(t *testing.T) {
	var src MysqlSource
	src.ObjectTransferSettings = MysqlObjectTransferSettings{
		Tables:                MysqlObjectTransferStageAfterSnapshot,
		View:                  MysqlObjectTransferStageAfterSnapshot,
		Routine:               MysqlObjectTransferStageAfterSnapshot,
		Trigger:               MysqlObjectTransferStageAfterSnapshot,
		IndexesAndForeignKeys: MysqlObjectTransferStagePost,
	}
	steps, err := src.SchemaCopySteps(MysqlSchemaPhaseAfterSnapshot)
	require.NoError(t, err)
	require.Equal(t, &MysqlDumpSteps{Tables: true, View: true, Routine: true, Trigger: true, IndexesAndForeignKeys: false}, steps)
}

func sourceWithLegacyPlans(t *testing.T, settings MysqlObjectTransferSettings) MysqlSource {
	t.Helper()
	pre, post, err := settings.Plans()
	require.NoError(t, err)
	return MysqlSource{ObjectTransferSettings: settings, PreSteps: pre, PostSteps: post}
}

func TestMysqlObjectTransferSettingsRoundTrip(t *testing.T) {
	for _, mode := range []string{"legacy", "stages", "dual", "after_snapshot"} {
		var src MysqlSource
		want := DefaultMysqlObjectTransferSettings()
		switch mode {
		case "legacy":
			src.PostSteps = &MysqlDumpSteps{IndexesAndForeignKeys: true}
			want.IndexesAndForeignKeys = MysqlObjectTransferStagePre
		case "after_snapshot":
			want.IndexesAndForeignKeys = MysqlObjectTransferStageAfterSnapshot
			src = sourceWithLegacyPlans(t, want)
		case "stages":
			src.ObjectTransferSettings = want
		case "dual":
			src = sourceWithLegacyPlans(t, want)
		}
		for _, format := range []string{"json", "gob"} {
			t.Run(mode+"/"+format, func(t *testing.T) {
				var restored MysqlSource
				var data bytes.Buffer
				if format == "json" {
					require.NoError(t, json.NewEncoder(&data).Encode(src))
					require.NoError(t, json.NewDecoder(&data).Decode(&restored))
				} else {
					require.NoError(t, gob.NewEncoder(&data).Encode(src))
					require.NoError(t, gob.NewDecoder(&data).Decode(&restored))
				}
				restored.WithDefaults()
				require.Equal(t, src.ObjectTransferSettings, restored.ObjectTransferSettings)
				require.Equal(t, src.PreSteps, restored.PreSteps)
				require.Equal(t, src.PostSteps, restored.PostSteps)
				got, err := restored.ResolveObjectTransferSettings()
				require.NoError(t, err)
				require.Equal(t, want, got)
			})
		}
	}
}

func TestMysqlDumpStepsGobCompatibility(t *testing.T) {
	type legacySteps struct {
		Tables, View, Routine, Trigger bool
		IndexesAndForeignKeys          *bool
	}
	for _, value := range []bool{false, true} {
		var data bytes.Buffer
		require.NoError(t, gob.NewEncoder(&data).Encode(legacySteps{IndexesAndForeignKeys: &value}))
		var current MysqlDumpSteps
		require.NoError(t, gob.NewDecoder(&data).Decode(&current))
		require.Equal(t, value, current.IndexesAndForeignKeys)
	}

	for _, stage := range []MysqlObjectTransferStage{"PRE", "POST", "NEVER", "AFTER_SNAPSHOT"} {
		t.Run(string(stage), func(t *testing.T) {
			settings := DefaultMysqlObjectTransferSettings()
			settings.View, settings.Trigger, settings.IndexesAndForeignKeys = "POST", "PRE", stage
			src := sourceWithLegacyPlans(t, settings)
			var data bytes.Buffer
			require.NoError(t, gob.NewEncoder(&data).Encode(src))
			var old struct{ PreSteps, PostSteps *legacySteps }
			require.NoError(t, gob.NewDecoder(&data).Decode(&old))
			// GOB omits false, so old workers default a missing PRE index flag to true.
			enabled := true
			pre, post := &legacySteps{Tables: true, Trigger: true}, &legacySteps{View: true}
			if stage == "PRE" {
				pre.IndexesAndForeignKeys = &enabled
			}
			if stage == "POST" {
				post.IndexesAndForeignKeys = &enabled
			}
			require.Equal(t, pre, old.PreSteps)
			require.Equal(t, post, old.PostSteps)
		})
	}
}
