package ddl_parser

import (
	"github.com/antlr4-go/antlr/v4"
	"github.com/transferia/transferia/pkg/providers/clickhouse/schema/ddl_parser/clickhouse_lexer"
	"github.com/transferia/transferia/pkg/util/token_regexp"
	"github.com/transferia/transferia/pkg/util/token_regexp/op"
)

var queryFull = []interface{}{
	"create",
	op.Or("table", op.Seq("materialized", "view")),
	op.Opt(op.Seq("if", "not", "exists")),
	op.Seq(op.Opt(op.Seq(op.AnyToken(), ".")), op.AnyToken()), // tableIdentifier
	op.Opt(op.Seq("uuid", op.AnyToken())),
	op.CapturingGroup(
		op.Opt(op.Seq("on", "cluster", op.Opt(op.AnyToken()))),
	),
	op.MatchParentheses(),
	"engine",
	"=",
	op.CapturingGroup(
		op.AnyToken(),
		op.Opt(op.MatchParentheses()),
	),
}

func ExtractNameClusterEngine(createDdlSQL string) (onClusterClause, engineStr string, found bool) {
	tokens := clickhouse_lexer.StringToTokens(createDdlSQL)
	currMatcher := token_regexp.NewTokenRegexp(queryFull)
	results := currMatcher.FindAll(tokens)
	if results.Size() == 0 {
		// not matched
		return "", "", false
	}
	matchedPath := results.Index(0) // take the longest match
	capturingGroups := matchedPath.CapturingGroups()
	if capturingGroups.GroupsNum() != 2 {
		// somehow capturing groups didn't match 2 times
		return "", "", false
	}

	onClusterClause = capturingGroups.GroupToText(createDdlSQL, 0)
	engineStr = capturingGroups.GroupToText(createDdlSQL, 1)

	return onClusterClause, engineStr, true
}

//---

var engineQueryFull = []interface{}{
	op.CapturingGroup(
		op.AnyToken(),
		op.Opt(op.MatchParentheses()),
	),
}

func ExtractEngine(engineSQL string) (string, string, []string, bool) {
	tokens := clickhouse_lexer.StringToTokens(engineSQL)
	currMatcher := token_regexp.NewTokenRegexp(engineQueryFull)
	results := currMatcher.FindAll(tokens)
	if results.Size() == 0 {
		// not matched
		return "", "", nil, false
	}
	matchedPath := results.Index(0) // take the longest match
	capturingGroups := matchedPath.CapturingGroups()
	if capturingGroups.GroupsNum() != 1 {
		// somehow capturing groups didn't match 1 times
		return "", "", nil, false
	}

	resultEngineStr := capturingGroups.GroupToText(engineSQL, 0)

	engineTokens := clickhouse_lexer.StringToTokens(resultEngineStr)
	engineName := engineTokens[0].GetText()
	params := make([]string, 0)
	if len(engineTokens) >= 3 {
		// engineTokens[1] and the last token are the brackets around the parameters
		params = splitTopLevelParams(resultEngineStr, engineTokens[2:len(engineTokens)-1])
	}

	return resultEngineStr, engineName, params, true
}

// splitTopLevelParams splits parameter tokens by commas outside of nested brackets,
// so a parameter like a tuple of columns `(a, b)` stays whole, and returns the original text of each parameter.
func splitTopLevelParams(engineStr string, tokens []antlr.Token) []string {
	engineRunes := []rune(engineStr) // token positions are rune indexes
	params := make([]string, 0)
	appendParam := func(from, to int) {
		if from <= to {
			params = append(params, string(engineRunes[tokens[from].GetStart():tokens[to].GetStop()+1]))
		}
	}

	depth := 0
	paramStart := 0
	for i, token := range tokens {
		switch token.GetText() {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		case ",":
			if depth == 0 {
				appendParam(paramStart, i-1)
				paramStart = i + 1
			}
		}
	}
	appendParam(paramStart, len(tokens)-1)

	return params
}

//---

func ExtractEngineStrEngineParams(createDdlSQL string) (string, string, []string, bool) {
	_, engineStr, found := ExtractNameClusterEngine(createDdlSQL)
	if !found {
		return "", "", nil, false
	}
	resultEngineStr, engineName, params, isFound := ExtractEngine(engineStr)
	return resultEngineStr, engineName, params, isFound
}
