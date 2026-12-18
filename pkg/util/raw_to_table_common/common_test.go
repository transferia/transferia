package raw_to_table_common

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/parsers"
)

func TestCommonConfigValidate(t *testing.T) {
	testCases := []struct {
		name    string
		cfg     CommonConfig
		wantErr bool
	}{
		{
			name: "ValidConfig",
			cfg: CommonConfig{
				IsKeyEnabled: true,
				KeyType:      Bytes,
				ValueType:    String,
			},
			wantErr: false,
		},
		{
			name: "InvalidKeyType",
			cfg: CommonConfig{
				IsKeyEnabled: true,
				KeyType:      DataType("blablabla"),
				ValueType:    Bytes,
			},
			wantErr: true,
		},
		{
			name: "InvalidValueType",
			cfg: CommonConfig{
				IsKeyEnabled: true,
				KeyType:      Bytes,
				ValueType:    DataType("blablabla"),
			},
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestBuildColumnValuesStringBuffers(t *testing.T) {
	cfg := CommonConfig{IsKeyEnabled: true, KeyType: String, ValueType: String}
	_, columns := BuildTableSchemaAndColumnNames(&cfg, false)
	build := func(key, value []byte) []any {
		row := BuildColumnValues(parsers.Message{Key: key, Value: value}, abstract.NewPartition("topic", 0),
			true, String, String, false, false, columns)
		return row[len(row)-2:]
	}

	batch := make([]byte, 1<<20)
	key := batch[len(batch)-3:]
	copy(key, "key")
	value := []byte("payload")
	fields := build(key, value)
	require.Equal(t, []any{"key", "payload"}, fields)
	require.NotSame(t, &key[0], unsafe.StringData(fields[0].(string)))
	require.Same(t, &value[0], unsafe.StringData(fields[1].(string)))
	require.Equal(t, []any{nil, nil}, build(nil, nil))
	require.Equal(t, []any{"", ""}, build([]byte{}, []byte{}))
}
