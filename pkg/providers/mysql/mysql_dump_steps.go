package mysql

import (
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"go.ytsaurus.tech/library/go/core/log"
)

// MysqlSchemaPhase identifies a transfer lifecycle point at which schema objects are applied.
type MysqlSchemaPhase string

const (
	MysqlSchemaPhasePre           MysqlSchemaPhase = "pre"
	MysqlSchemaPhasePost          MysqlSchemaPhase = "post"
	MysqlSchemaPhaseAfterSnapshot MysqlSchemaPhase = "after_snapshot"
)

type MysqlObjectTransferStage string

const (
	MysqlObjectTransferStageUnspecified MysqlObjectTransferStage = ""
	MysqlObjectTransferStagePre         MysqlObjectTransferStage = "PRE"
	MysqlObjectTransferStagePost        MysqlObjectTransferStage = "POST"
	MysqlObjectTransferStageNever       MysqlObjectTransferStage = "NEVER"
	// Reupload and AddTables do not apply the AFTER_SNAPSHOT phase (TM-11058).
	MysqlObjectTransferStageAfterSnapshot MysqlObjectTransferStage = "AFTER_SNAPSHOT"
)

func (stage MysqlObjectTransferStage) isResolved() bool {
	switch stage {
	case MysqlObjectTransferStagePre, MysqlObjectTransferStagePost, MysqlObjectTransferStageNever, MysqlObjectTransferStageAfterSnapshot:
		return true
	default:
		return false
	}
}

type MysqlObjectTransferSettings struct {
	Tables                MysqlObjectTransferStage
	View                  MysqlObjectTransferStage
	Routine               MysqlObjectTransferStage
	Trigger               MysqlObjectTransferStage
	IndexesAndForeignKeys MysqlObjectTransferStage
}

func DefaultMysqlObjectTransferSettings() MysqlObjectTransferSettings {
	return MysqlObjectTransferSettings{
		Tables:                MysqlObjectTransferStagePre,
		View:                  MysqlObjectTransferStageNever,
		Routine:               MysqlObjectTransferStageNever,
		Trigger:               MysqlObjectTransferStageNever,
		IndexesAndForeignKeys: MysqlObjectTransferStagePost,
	}
}

func (s MysqlObjectTransferSettings) Plans() (*MysqlDumpSteps, *MysqlDumpSteps, error) {
	pre, err := s.DumpSteps(MysqlSchemaPhasePre)
	if err != nil {
		return nil, nil, xerrors.Errorf("build MySQL pre steps: %w", err)
	}
	post, err := s.DumpSteps(MysqlSchemaPhasePost)
	if err != nil {
		return nil, nil, xerrors.Errorf("build MySQL post steps: %w", err)
	}
	return pre, post, nil
}

// LegacyMysqlDumpSteps supplies defaults only for missing legacy structures.
func LegacyMysqlDumpSteps(pre, post *MysqlDumpSteps) (*MysqlDumpSteps, *MysqlDumpSteps) {
	if pre == nil {
		pre = DefaultMysqlDumpPreSteps()
	}
	if post == nil {
		post = DefaultMysqlDumpPostSteps()
	}
	return pre, post
}

// Resolve preserves explicit stages and consults legacy flags only for unspecified objects.
// It does not modify the stored settings, so absence remains observable for migrations.
func (s MysqlObjectTransferSettings) Resolve(pre, post *MysqlDumpSteps) (MysqlObjectTransferSettings, error) {
	pre, post = LegacyMysqlDumpSteps(pre, post)
	objects := []struct {
		name      string
		stage     *MysqlObjectTransferStage
		pre, post bool
	}{
		{"Tables", &s.Tables, pre.Tables, post.Tables},
		{"View", &s.View, pre.View, post.View},
		{"Routine", &s.Routine, pre.Routine, post.Routine},
		{"Trigger", &s.Trigger, pre.Trigger, post.Trigger},
		// Legacy index flags were unreliable across GOB. Existing endpoints always default to PRE.
		{"IndexesAndForeignKeys", &s.IndexesAndForeignKeys, true, false},
	}
	for _, object := range objects {
		if object.stage.isResolved() {
			continue
		}
		if *object.stage != MysqlObjectTransferStageUnspecified {
			return MysqlObjectTransferSettings{}, xerrors.Errorf("unknown MySQL transfer stage %q for %s", *object.stage, object.name)
		}
		switch {
		case object.pre:
			if object.post {
				logger.Log.Warn("MySQL object is enabled in both pre and post steps, using PRE", log.String("object", object.name))
			}
			*object.stage = MysqlObjectTransferStagePre
		case object.post:
			*object.stage = MysqlObjectTransferStagePost
		default:
			*object.stage = MysqlObjectTransferStageNever
		}
	}
	return s, nil
}

// DumpSteps builds an execution plan; call Resolve before using partially specified settings.
func (s MysqlObjectTransferSettings) DumpSteps(phase MysqlSchemaPhase) (*MysqlDumpSteps, error) {
	var stage MysqlObjectTransferStage
	switch phase {
	case MysqlSchemaPhaseAfterSnapshot:
		stage = MysqlObjectTransferStageAfterSnapshot
	case MysqlSchemaPhasePre:
		stage = MysqlObjectTransferStagePre
	case MysqlSchemaPhasePost:
		stage = MysqlObjectTransferStagePost
	default:
		return nil, xerrors.Errorf("unknown MySQL schema phase %q", phase)
	}
	for _, value := range []MysqlObjectTransferStage{s.Tables, s.View, s.Routine, s.Trigger, s.IndexesAndForeignKeys} {
		if !value.isResolved() {
			return nil, xerrors.Errorf("unresolved MySQL transfer stage %q", value)
		}
	}
	return &MysqlDumpSteps{Tables: s.Tables == stage, View: s.View == stage, Routine: s.Routine == stage, Trigger: s.Trigger == stage, IndexesAndForeignKeys: s.IndexesAndForeignKeys == stage}, nil
}

type MysqlDumpSteps struct {
	View    bool
	Routine bool
	Trigger bool
	Tables  bool
	// PRIMARY, UNIQUE and CHECK stay with Tables.
	IndexesAndForeignKeys bool
}

func (s *MysqlDumpSteps) AnyStepIsTrue() bool {
	return s != nil && (s.View || s.Routine || s.Trigger || s.Tables || s.IndexesAndForeignKeys)
}

func DefaultMysqlDumpPreSteps() *MysqlDumpSteps {
	return &MysqlDumpSteps{Tables: true, View: false, Routine: false, Trigger: false, IndexesAndForeignKeys: true}
}

func DefaultMysqlDumpPostSteps() *MysqlDumpSteps {
	return &MysqlDumpSteps{Tables: false, View: false, Routine: false, Trigger: false, IndexesAndForeignKeys: false}
}
