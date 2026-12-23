package filesplitter

import (
	"math"

	"github.com/transferia/transferia/pkg/abstract"
)

// Splitter manages file rotation for batched change-item writes (S3 snapshots,
// Iceberg parquet, etc.). It tracks row counts and approximate byte sizes per
// logical stream (identified by streamKey) and determines how many items fit
// into the current file before limits are hit.
type Splitter struct {
	counterByRef map[string]int
	rowsByRef    map[string]int
	bytesByRef   map[string]int

	maxItemsPerFile int
	maxBytesPerFile int
}

// New creates a splitter with the given per-file limits. Zero means unlimited.
func New(maxItemsPerFile, maxBytesPerFile int) *Splitter {
	return &Splitter{
		counterByRef:    make(map[string]int),
		rowsByRef:       make(map[string]int),
		bytesByRef:      make(map[string]int),
		maxItemsPerFile: maxItemsPerFile,
		maxBytesPerFile: maxBytesPerFile,
	}
}

// StartNewFile initializes or rotates to the next file for streamKey.
// On the first call for streamKey it sets the file index to 0; on later calls it
// increments the index and resets row/byte trackers for the new file.
// Returns the 0-based file index (same as KeyNumber after the call).
func (f *Splitter) StartNewFile(streamKey string) int {
	counter, ok := f.counterByRef[streamKey]
	if !ok {
		f.counterByRef[streamKey] = 0
		f.rowsByRef[streamKey] = 0
		f.bytesByRef[streamKey] = 0
		return 0
	}
	newCounter := counter + 1
	f.counterByRef[streamKey] = newCounter
	f.rowsByRef[streamKey] = 0
	f.bytesByRef[streamKey] = 0
	return newCounter
}

// CloseFile releases the file limits but keeps the next file number for this stream.
func (f *Splitter) CloseFile(streamKey string) {
	delete(f.rowsByRef, streamKey)
	delete(f.bytesByRef, streamKey)
}

// Reset starts a new batch with independent file numbering.
func (f *Splitter) Reset() {
	clear(f.counterByRef)
	clear(f.rowsByRef)
	clear(f.bytesByRef)
}

// KeyNumber returns the current 0-based file index for streamKey.
func (f *Splitter) KeyNumber(streamKey string) int {
	return f.counterByRef[streamKey]
}

// AddItems returns how many leading items from items can be written to the
// current file. Requires StartNewFile(streamKey) to have been called first.
func (f *Splitter) AddItems(streamKey string, items []*abstract.ChangeItem) int {
	return f.addItemsBounded(streamKey, len(items), func(i int) int {
		if items[i] == nil {
			return 0
		}
		return clampUint64ToInt(items[i].Size.Read)
	})
}

// AddChangeItemsValues is like AddItems but for value slices (avoids allocating a
// pointer slice when the caller already has []abstract.ChangeItem).
func (f *Splitter) AddChangeItemsValues(streamKey string, items []abstract.ChangeItem) int {
	return f.AddChangeItemsValuesBy(streamKey, items, func(item abstract.ChangeItem) int {
		return clampUint64ToInt(item.Size.Read)
	})
}

func (f *Splitter) AddChangeItemsValuesBy(streamKey string, items []abstract.ChangeItem, sizeOf func(abstract.ChangeItem) int) int {
	return f.addItemsBounded(streamKey, len(items), func(i int) int {
		return sizeOf(items[i])
	})
}

func (f *Splitter) CanAddChangeItemsValues(streamKey string, items []abstract.ChangeItem) bool {
	return f.CanAddChangeItemsValuesBy(streamKey, items, func(item abstract.ChangeItem) int {
		return clampUint64ToInt(item.Size.Read)
	})
}

func (f *Splitter) CanAddChangeItemsValuesBy(streamKey string, items []abstract.ChangeItem, sizeOf func(abstract.ChangeItem) int) bool {
	if _, ok := f.rowsByRef[streamKey]; !ok {
		return false
	}
	fits := f.Preview(streamKey)
	for i := range items {
		if !fits(sizeOf(items[i])) {
			return false
		}
	}
	return true
}

// Preview returns a per-file size check that accumulates accepted rows locally.
// The real counters are unchanged; an unopened stream starts empty.
func (f *Splitter) Preview(streamKey string) func(int) bool {
	rows, bytes := f.rowsByRef[streamKey], f.bytesByRef[streamKey]
	return func(itemBytes int) bool {
		itemBytes = nonNegative(itemBytes)
		if f.maxItemsPerFile > 0 && rows >= f.maxItemsPerFile ||
			f.maxBytesPerFile > 0 && rows > 0 && exceedsLimit(bytes, itemBytes, f.maxBytesPerFile) {
			return false
		}
		rows++
		bytes = saturatingAdd(bytes, itemBytes)
		return true
	}
}

func (f *Splitter) addItemsBounded(streamKey string, n int, sizeAt func(i int) int) int {
	if n == 0 {
		return 0
	}
	if _, ok := f.rowsByRef[streamKey]; !ok {
		return 0
	}

	hasRowLimit := f.maxItemsPerFile > 0
	hasByteLimit := f.maxBytesPerFile > 0

	if !hasRowLimit && !hasByteLimit {
		return n
	}

	count := 0
	for i := 0; i < n; i++ {
		if hasRowLimit && f.rowsByRef[streamKey] >= f.maxItemsPerFile {
			break
		}
		itemBytes := nonNegative(sizeAt(i))
		if hasByteLimit && f.rowsByRef[streamKey] > 0 && exceedsLimit(f.bytesByRef[streamKey], itemBytes, f.maxBytesPerFile) {
			break
		}

		f.rowsByRef[streamKey]++
		f.bytesByRef[streamKey] = saturatingAdd(f.bytesByRef[streamKey], itemBytes)
		count++
	}

	return count
}

func exceedsLimit(current, added, limit int) bool {
	return added > limit || current > limit-added
}

func saturatingAdd(left, right int) int {
	if right > 0 && left > math.MaxInt-right {
		return math.MaxInt
	}
	return left + right
}

func clampUint64ToInt(value uint64) int {
	if value > uint64(math.MaxInt) {
		return math.MaxInt
	}
	return int(value)
}

func nonNegative(value int) int {
	if value < 0 {
		return math.MaxInt
	}
	return value
}
