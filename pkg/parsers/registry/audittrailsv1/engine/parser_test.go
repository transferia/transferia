package engine

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/internal/metrics"
	"github.com/transferia/transferia/library/go/test/canon"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/parsers"
	"github.com/transferia/transferia/pkg/stats"
	"github.com/transferia/transferia/pkg/util/jsonx"
	"golang.org/x/exp/maps"
)

var rawLines []string

//go:embed parser_test.jsonl
var parserTest []byte

func init() {
	rawLines = strings.Split(string(parserTest), "\n")
}

func makeReadMessage(i int, rawLine string) parsers.Message {
	return parsers.Message{
		Offset:     uint64(i),
		SeqNo:      0,
		Key:        []byte("test_source_id"),
		CreateTime: time.Now(),
		WriteTime:  time.Now(),
		Value:      []byte(rawLine),
		Headers:    map[string]string{"some_field": "test"},
	}
}

func normalizeChangeItem(in abstract.ChangeItem) abstract.ChangeItem {
	m := in.AsMap()
	keys := maps.Keys(m)
	sort.Strings(keys)
	for i, key := range keys {
		in.ColumnNames[i] = key
		in.ColumnValues[i] = m[key]

		if key == "_timestamp" {
			in.ColumnValues[i] = "2022-12-15T22:13:38.403419294+03:00"
		}
	}
	in.CommitTime = 0
	return in
}

func TestNotElastic(t *testing.T) {
	var canonArr []interface{}
	for _, line := range rawLines {
		if line == "" {
			continue
		}
		parser, err := NewAuditTrailsV1ParserImpl(
			false,
			false,
			logger.Log,
			stats.NewSourceStats(metrics.NewRegistry()),
		)
		require.NoError(t, err)
		msg := makeReadMessage(0, line)
		result := parser.Do(msg, abstract.Partition{Partition: 0, Topic: "my-topic-name"})
		require.Len(t, result, 1)
		result[0] = normalizeChangeItem(result[0])
		canonArr = append(canonArr, result[0])
		fmt.Println(result[0].ToJSONString())
		abstract.Dump(result)
	}
	canon.SaveJSON(t, canonArr)
}

func TestElastic(t *testing.T) {
	var canonArr []interface{}
	for _, line := range rawLines {
		if line == "" {
			continue
		}
		parser, err := NewAuditTrailsV1ParserImpl(
			true,
			false,
			logger.Log,
			stats.NewSourceStats(metrics.NewRegistry()),
		)
		require.NoError(t, err)
		msg := makeReadMessage(0, line)
		result := parser.Do(msg, abstract.Partition{Partition: 0, Topic: "my-topic-name"})
		require.Len(t, result, 1)
		result[0] = normalizeChangeItem(result[0])
		canonArr = append(canonArr, result[0])
		fmt.Println(result[0].ToJSONString())
		abstract.Dump(result)
	}
	canon.SaveJSON(t, canonArr)
}

func TestNotElasticResourceMetadata(t *testing.T) {
	parser, err := NewAuditTrailsV1ParserImpl(
		false,
		false,
		logger.Log,
		stats.NewSourceStats(metrics.NewRegistry()),
	)
	require.NoError(t, err)

	const event = `{"event_id":"test-event","resource_metadata":{"path":[{"resource_type":"organization-manager.organization","resource_id":"org-id","resource_name":"org-name"},{"resource_type":"resource-manager.cloud","resource_id":"cloud-id","resource_name":"cloud-name"},{"resource_type":"resource-manager.folder","resource_id":"folder-id","resource_name":"folder-name"},{"resource_type":"compute.disk","resource_id":"disk-id"}]}}`
	msg := makeReadMessage(0, event)
	result := parser.Do(msg, abstract.Partition{Partition: 0, Topic: "my-topic-name"})
	require.Len(t, result, 1)

	m := result[0].AsMap()
	require.Equal(t, "org-id", m["org_id"])
	require.Equal(t, "org-name", m["org_name"])
	require.Equal(t, "cloud-id", m["cloud_id"])
	require.Equal(t, "cloud-name", m["cloud_name"])
	require.Equal(t, "folder-id", m["folder_id"])
	require.Equal(t, "folder-name", m["folder_name"])
}

func TestNotElasticResourceHierarchyJSONL(t *testing.T) {
	parser, err := NewAuditTrailsV1ParserImpl(false, false, logger.Log, stats.NewSourceStats(metrics.NewRegistry()))
	require.NoError(t, err)

	msg := makeReadMessage(7, strings.Join([]string{
		`{}`,
		`{"event_id":"first","cloud_id":"top-level","resource_metadata":{"path":[{"resource_type":"resource-manager.cloud","resource_id":"cloud-a"},{"resource_type":"compute.disk","resource_id":"disk-a"}]}}`,
		"",
		"invalid",
		`{"event_id":"second","resource_metadata":{"path":[null,{"resource_type":"resource-manager.cloud","resource_id":"cloud-b"}]}}`,
		`{"event_id":"third","cloud_id":"top-level","resource_metadata":{"path":[{"resource_type":"organization-manager.organization","resource_id":"org-c"},{"resource_type":"compute.disk","resource_id":"disk-c"},{"resource_type":"resource-manager.folder","resource_id":"folder-c","resource_name":"folder-name-c"}]}}`,
	}, "\n"))
	msg.Headers["_lb_extra_folder_id"] = "header"
	items := parser.Do(msg, abstract.Partition{Topic: "audit"})
	require.Len(t, items, 4)
	for i, item := range items {
		require.EqualValues(t, i, item.QueueMessageMeta.Index)
	}
	first := items[0].AsMap()
	require.Equal(t, "first", first["event_id"])
	require.Equal(t, "cloud-a", first["cloud_id"])
	require.Nil(t, first["org_id"])
	require.Nil(t, first["folder_id"])

	require.Equal(t, "audit_unparsed", items[1].Table)
	unparsed := items[1].AsMap()
	require.Equal(t, []byte("invalid"), unparsed["unparsed_row"])
	require.Equal(t, uint32(3), unparsed["_idx"])

	second := items[2].AsMap()
	require.Equal(t, "second", second["event_id"])
	require.Equal(t, "cloud-b", second["cloud_id"])
	third := items[3].AsMap()
	require.Equal(t, "third", third["event_id"])
	require.Equal(t, "org-c", third["org_id"])
	require.Nil(t, third["cloud_id"])
	require.Nil(t, third["cloud_name"])
	require.Equal(t, "folder-c", third["folder_id"])
	require.Equal(t, "folder-name-c", third["folder_name"])
}

func TestMakeHungarianNotationOnSaved(t *testing.T) {
	var canonArr []interface{}
	for _, line := range rawLines {
		if line == "" {
			continue
		}
		result, err := makeHungarianNotation(line)
		require.NoError(t, err)

		q, err := json.Marshal(result)
		require.NoError(t, err)
		fmt.Println(string(q))

		canonArr = append(canonArr, result)
	}
	canon.SaveJSON(t, canonArr)
}

func TestDetermineSuffix(t *testing.T) {
	checkCase := func(t *testing.T, jsonString, expectedSuffix string) {
		var myMap map[string]any
		err := jsonx.NewDefaultDecoder(strings.NewReader(jsonString)).Decode(&myMap)
		require.NoError(t, err)

		suffix := determineSuffix(myMap["k"])
		require.Equal(t, expectedSuffix, suffix)
	}

	checkCase(t, `{"k": 1}`, "num")
	checkCase(t, `{"k": "1"}`, "str")
	checkCase(t, `{"k": true}`, "bool")
	checkCase(t, `{"k": {}}`, "obj")

	checkCase(t, `{"k": [1]}`, "arr__num")
	checkCase(t, `{"k": ["1"]}`, "arr__str")
	checkCase(t, `{"k": [true]}`, "arr__bool")
	checkCase(t, `{"k": [{}]}`, "arr__obj")

	checkCase(t, `{"k": [[1]]}`, "arr__arr__num")
	checkCase(t, `{"k": [["1"]]}`, "arr__arr__str")
	checkCase(t, `{"k": [[true]]}`, "arr__arr__bool")
	checkCase(t, `{"k": [[{}]]}`, "arr__arr__obj")
}
