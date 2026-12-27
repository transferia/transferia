package parquet

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	gojson "github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	provider_s3 "github.com/transferia/transferia/pkg/providers/s3"
	"github.com/transferia/transferia/pkg/providers/s3/s3recipe"
	"github.com/transferia/transferia/tests/canon/validator"
	"github.com/transferia/transferia/tests/helpers/delivery"
	_ "github.com/transferia/transferia/tests/helpers/registration/s3"
	transferhelpers "github.com/transferia/transferia/tests/helpers/transfer"
)

func TestUnsopportedData(t *testing.T) {
	t.Setenv("YC", "1") // to not go to vanga
	absPath, err := filepath.Abs("unsupported_data")
	require.NoError(t, err)
	files, err := os.ReadDir(absPath)
	require.NoError(t, err)
	src := s3recipe.PrepareCfg(t, "canon-parquet-bad", "")
	testCasePath := "data"
	src.PathPrefix = testCasePath
	s3recipe.CreateBucket(t, src)
	s3recipe.PrepareTestCase(t, src, "data")
	for _, file := range files {
		t.Run(file.Name(), func(t *testing.T) {
			src.TableNamespace = "s3_source_parquet"
			src.TableName = file.Name()
			src.InputFormat = model.ParsingFormatPARQUET
			src.PathPattern = "data/" + file.Name()
			src.WithDefaults()

			transfer := transferhelpers.MakeTransfer(
				transferhelpers.TransferID,
				src,
				&model.MockDestination{
					SinkerFactory: validator.New(model.IsStrictSource(src)),
					Cleanup:       model.Drop,
				},
				abstract.TransferTypeSnapshotOnly,
			)
			_, err = delivery.ActivateErr(transfer)
			require.Error(t, err)
		})
	}
}

// rowsCutter will limit number of rows pushed to child sink
type rowsCutter struct {
	sink   abstract.Sinker
	pushed bool
}

func (r *rowsCutter) Close() error {
	if !r.pushed {
		return xerrors.New("where is my data Lebovsky?")
	}
	return r.sink.Close()
}

func (r *rowsCutter) Push(items []abstract.ChangeItem) error {
	var filteredRows []abstract.ChangeItem
	for _, row := range items {
		if row.IsRowEvent() {
			filteredRows = append(filteredRows, row)
		}
	}
	if len(filteredRows) == 0 {
		return nil
	}
	r.pushed = true
	if len(filteredRows) > 3 {
		return r.sink.Push(filteredRows[:3]) // funny cat face :3
	}
	return r.sink.Push(filteredRows)
}

func TestCanonSource(t *testing.T) {
	t.Setenv("YC", "1") // to not go to vanga
	absPath, err := filepath.Abs("data")
	require.NoError(t, err)
	files, err := os.ReadDir(absPath)
	require.NoError(t, err)
	src := s3recipe.PrepareCfg(t, "canon-parquet", "")
	testCasePath := "data"
	src.PathPrefix = testCasePath
	s3recipe.CreateBucket(t, src)
	s3recipe.PrepareTestCase(t, src, "data")

	for _, file := range files {
		t.Run(file.Name(), func(t *testing.T) {
			src.TableNamespace = "s3_source_parquet"
			src.TableName = file.Name()
			src.InputFormat = model.ParsingFormatPARQUET
			src.PathPattern = "data/" + file.Name()
			src.WithDefaults()

			save := validator.Canonizator(t)
			if file.Name() == "fixed_length_byte_array.parquet" {
				save = validator.CanonizatorWithJSONFormatter(t, formatFixedLengthByteArray)
			}
			transfer := transferhelpers.MakeTransfer(
				transferhelpers.TransferID,
				src,
				&model.MockDestination{
					SinkerFactory: func() abstract.Sinker {
						return &rowsCutter{
							sink: validator.New(
								model.IsStrictSource(src),
								validator.InitDone(t),
								validator.ValuesTypeChecker,
								save,
								validator.TypesystemChecker(provider_s3.ProviderType, func(colSchema abstract.ColSchema) string {
									clearType := strings.ReplaceAll(colSchema.OriginalType, "optional", "")
									re := regexp.MustCompile(`\(.*\)$`) // Matches the last parenthesis and its contents
									return re.ReplaceAllString(clearType, "")
								}),
							)(),
						}
					},
					Cleanup: model.Drop,
				},
				abstract.TransferTypeSnapshotOnly,
			)
			worker := delivery.Activate(t, transfer)
			defer worker.Close(t)
		})
	}
}

// JSON v2 writes a literal U+FFFD for invalid bytes. Encode only the affected
// column from its original bytes so a real U+FFFD stays distinguishable.
func formatFixedLengthByteArray(rows []abstract.ChangeItem, rawJSON []byte) ([]byte, error) {
	for i, row := range rows {
		j := row.ColumnNameIndex("flba_field")
		if j < 0 || j >= len(row.ColumnValues) {
			continue
		}
		value, ok := row.ColumnValues[j].(string)
		if !ok || utf8.ValidString(value) {
			continue
		}
		// go-json uses the JSON v1 escape for each malformed UTF-8 byte.
		encoded, err := gojson.Marshal(value)
		if err != nil {
			return nil, err
		}
		path := fmt.Sprintf("%d.ColumnValues.value.%d.value", i, j)
		rawJSON, err = sjson.SetRawBytes(rawJSON, path, encoded)
		if err != nil {
			return nil, err
		}
	}
	return rawJSON, nil
}

func TestFormatFixedLengthByteArray(t *testing.T) {
	rows := []abstract.ChangeItem{
		{ColumnNames: []string{"flba_field"}, ColumnValues: []any{"\x00\x00\x03\xff"}},
		{ColumnNames: []string{"flba_field"}, ColumnValues: []any{"\x00\x00\x03\uFFFD"}},
		{ColumnNames: []string{"other", "flba_field"}, ColumnValues: []any{"\uFFFD", "\xff\uFFFD\xfe"}},
	}
	var changes []abstract.TypedChangeItem
	for _, row := range rows {
		changes = append(changes, abstract.TypedChangeItem(row))
	}
	raw, err := json.Marshal(changes)
	require.NoError(t, err)
	// Exercise the JSON v2 spelling even when the test runs with JSON v1.
	input := strings.ReplaceAll(string(raw), `\ufffd`, "\uFFFD")
	got, err := formatFixedLengthByteArray(rows, []byte(input))
	require.NoError(t, err)
	require.Contains(t, string(got), `"value":"\u0000\u0000\u0003\ufffd"`)
	require.Contains(t, string(got), `"value":"\u0000\u0000\u0003�"`)
	require.Contains(t, string(got), `"value":"�"`)
	require.Contains(t, string(got), `"value":"\ufffd�\ufffd"`)
}
