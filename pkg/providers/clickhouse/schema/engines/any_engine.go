package engines

import (
	"fmt"
	"slices"
	"strings"

	parser "github.com/transferia/transferia/pkg/providers/clickhouse/schema/ddl_parser"
	"github.com/transferia/transferia/pkg/providers/clickhouse/schema/ddl_parser/clickhouse_lexer"
)

// It can be as replicated as not-replicated
//
// actually it's anything which corresponds template `engineName()`
// where into brackets can be any amount of parameters comma-separated
// 'engineName' is anything from beginning of input string into first open bracket

type anyEngine struct {
	rawStringEnginePart string
	engineType          engineType
	params              []string
	isReplicated        bool
}

func (e *anyEngine) RawStringEnginePart() string {
	return e.rawStringEnginePart
}
func (e *anyEngine) EngineType() engineType {
	return e.engineType
}
func (e *anyEngine) IsReplicated() bool {
	return e.isReplicated
}

// The Keeper path and replica name can be explicit or come from server defaults.
// The (a, b) tuple specifies the columns to sum in both forms.
//
//	ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/t', '{replica}', (a, b))
//	ENGINE = ReplicatedSummingMergeTree((a, b))
//
// https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication#creating-replicated-tables
func (e *anyEngine) hasReplicationParams() bool {
	return len(e.params) >= 2 && isStringLiteral(e.params[0]) && isStringLiteral(e.params[1])
}

func isStringLiteral(param string) bool {
	tokens := clickhouse_lexer.StringToTokens(param)
	return len(tokens) == 1 && tokens[0].GetTokenType() == clickhouse_lexer.ClickHouseLexerSTRING_LITERAL
}

func (e *anyEngine) String() string {
	return fmt.Sprintf("%v(%v)", e.engineType, strings.Join(e.params, ", "))
}

func (e *anyEngine) UpdateToNotReplicatedEngine() {
	if !e.isReplicated {
		return
	}

	if e.engineType == replicatedMergeTree {
		e.engineType = mergeTree
		e.params = nil
	} else {
		e.engineType = engineType(strings.Replace(string(e.EngineType()), "Replicated", "", 1))
		if e.hasReplicationParams() {
			e.params = e.params[2:]
		}
	}
	e.isReplicated = false
	e.rawStringEnginePart = ""
}

func (e *anyEngine) Clone() *anyEngine {
	return &anyEngine{
		rawStringEnginePart: e.rawStringEnginePart,
		engineType:          e.engineType,
		params:              slices.Clone(e.params),
		isReplicated:        e.isReplicated,
	}
}

func newAnyEngine(engineStrSQL string) *anyEngine {
	rawStringEnginePart, engineName, params, _ := parser.ExtractEngine(engineStrSQL)
	return &anyEngine{
		rawStringEnginePart: rawStringEnginePart,
		engineType:          engineType(engineName),
		params:              params,
		isReplicated:        isReplicatedEngineType(engineName),
	}
}
