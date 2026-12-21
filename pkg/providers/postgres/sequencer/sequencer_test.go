package sequencer

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/transferia/transferia/pkg/abstract"
)

func TestSequences(t *testing.T) {
	sequences := NewSequencer()
	require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
		{ID: 1, LSN: 1}, {ID: 1, LSN: 2}, {ID: 1, LSN: 3},
	}))

	lastLsn, err := sequences.Pushed([]abstract.ChangeItem{
		{ID: 1, LSN: 1}, {ID: 1, LSN: 2},
	})
	require.NoError(t, err)
	require.Equal(t, lastLsn, uint64(0))

	require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
		{ID: 2, LSN: 12},
	}))

	lastLsn, err = sequences.Pushed([]abstract.ChangeItem{
		{ID: 2, LSN: 12},
	})

	require.NoError(t, err)
	require.Equal(t, lastLsn, uint64(0))

	lastLsn, err = sequences.Pushed([]abstract.ChangeItem{
		{ID: 1, LSN: 3},
	})

	require.NoError(t, err)
	require.Equal(t, lastLsn, uint64(3))

	_, err = sequences.Pushed([]abstract.ChangeItem{
		{ID: 1, LSN: 3},
	})
	require.Error(t, err)

	_, err = sequences.Pushed([]abstract.ChangeItem{
		{ID: 3, LSN: 1},
	})
	require.Error(t, err)
}

func TestPushedOffsets(t *testing.T) {
	t.Run("tx ordering and partial tx does not advance committed", func(t *testing.T) {
		sequences := NewSequencer()
		require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
			{ID: 1, LSN: 1}, {ID: 1, LSN: 2}, {ID: 1, LSN: 3},
		}))

		lastLsn, err := sequences.PushedOffsets([]uint64{1, 2})
		require.NoError(t, err)
		require.Equal(t, uint64(0), lastLsn)

		require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
			{ID: 2, LSN: 12},
		}))

		lastLsn, err = sequences.PushedOffsets([]uint64{12})
		require.NoError(t, err)
		require.Equal(t, uint64(0), lastLsn)

		lastLsn, err = sequences.PushedOffsets([]uint64{3})
		require.NoError(t, err)
		require.Equal(t, uint64(3), lastLsn)
	})

	t.Run("duplicate lsns within one tx", func(t *testing.T) {
		sequences := NewSequencer()
		require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
			{ID: 1, LSN: 10}, {ID: 1, LSN: 10}, {ID: 1, LSN: 11},
		}))
		require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
			{ID: 2, LSN: 20},
		}))

		lastLsn, err := sequences.PushedOffsets([]uint64{10, 10, 11})
		require.NoError(t, err)
		require.Equal(t, uint64(11), lastLsn)
	})

	t.Run("unknown lsn is error", func(t *testing.T) {
		sequences := NewSequencer()
		require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
			{ID: 1, LSN: 1},
		}))
		_, err := sequences.PushedOffsets([]uint64{2})
		require.Error(t, err)
	})

	t.Run("decreasing offsets is error", func(t *testing.T) {
		sequences := NewSequencer()
		require.NoError(t, sequences.StartProcessing([]abstract.ChangeItem{
			{ID: 1, LSN: 1}, {ID: 1, LSN: 2},
		}))
		_, err := sequences.PushedOffsets([]uint64{2, 1})
		require.Error(t, err)
	})
}

func TestMinPendingLSN(t *testing.T) {
	s := NewSequencer()
	check := func(expected uint64, expectedPending bool) {
		t.Helper()
		lsn, pending := s.MinPendingLSN()
		require.Equal(t, expected, lsn)
		require.Equal(t, expectedPending, pending)
	}
	check(0, false)
	items := []abstract.ChangeItem{{ID: 1, LSN: 20}, {ID: 1, LSN: 30}, {ID: 2, LSN: 10}, {ID: 2, LSN: 10}, {ID: 2, LSN: 40}}
	require.NoError(t, s.StartProcessing(items))
	check(10, true)
	_, err := s.PushedOffsets([]uint64{10})
	require.NoError(t, err)
	check(10, true)
	_, err = s.PushedOffsets([]uint64{10})
	require.NoError(t, err)
	check(20, true)
	_, err = s.Pushed(items[:2])
	require.NoError(t, err)
	check(40, true)
	_, err = s.PushedOffsets([]uint64{40, 41})
	require.Error(t, err)
	check(0, false)
	// The last transaction can receive new rows after all its earlier rows were delivered.
	require.NoError(t, s.StartProcessing([]abstract.ChangeItem{{ID: 2, LSN: 40}}))
	check(40, true)
	_, err = s.Pushed([]abstract.ChangeItem{{ID: 2, LSN: 40}})
	require.NoError(t, err)
	check(0, false)
}

func BenchmarkMinPendingLSN(b *testing.B) {
	s := NewSequencer()
	items := make([]abstract.ChangeItem, 10000)
	for i := range items {
		items[i] = abstract.ChangeItem{ID: uint32(i + 1), LSN: uint64(i + 1)}
	}
	require.NoError(b, s.StartProcessing(items))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.MinPendingLSN()
	}
}
