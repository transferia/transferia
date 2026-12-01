package mysql

import "github.com/transferia/transferia/pkg/util"

type MysqlDumpSteps struct {
	View    bool
	Routine bool
	Trigger bool
	Tables  bool

	// The pointer distinguishes legacy endpoints without this setting from an explicit NEVER.
	// PRIMARY, UNIQUE and CHECK stay with Tables.
	IndexesAndForeignKeys *bool
}

// DefaultMysqlDumpPreSteps returns the legacy runtime defaults used when an
// endpoint has no stored schema-copy settings.
func DefaultMysqlDumpPreSteps() *MysqlDumpSteps {
	return &MysqlDumpSteps{
		Tables:                true,
		View:                  false,
		Routine:               false,
		Trigger:               false,
		IndexesAndForeignKeys: util.TruePtr(),
	}
}

// DefaultMysqlDumpPostSteps returns the legacy runtime defaults used when an
// endpoint has no stored schema-copy settings.
func DefaultMysqlDumpPostSteps() *MysqlDumpSteps {
	return &MysqlDumpSteps{
		Tables:                false,
		View:                  false,
		Routine:               false,
		Trigger:               false,
		IndexesAndForeignKeys: util.FalsePtr(),
	}
}

func (s *MysqlDumpSteps) WithDefaults(defaults *MysqlDumpSteps) {
	if s.IndexesAndForeignKeys == nil && defaults.IndexesAndForeignKeys != nil {
		s.IndexesAndForeignKeys = util.BoolPtr(*defaults.IndexesAndForeignKeys)
	}
}

func (s *MysqlDumpSteps) IndexesAndForeignKeysEnabled() bool {
	return s != nil && s.IndexesAndForeignKeys != nil && *s.IndexesAndForeignKeys
}

func (s *MysqlDumpSteps) AnyStepIsTrue() bool {
	return s != nil && (s.View || s.Routine || s.Trigger || s.Tables || s.IndexesAndForeignKeysEnabled())
}
