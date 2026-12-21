package sequencer

import "container/heap"

// pendingTransactions indexes the first undelivered LSN of each nonempty transaction.
// The heap avoids scanning every transaction when a batch is acknowledged.
type pendingTransactions []*lsnTransaction

var _ heap.Interface = (*pendingTransactions)(nil)

func (h pendingTransactions) Len() int { return len(h) }

func (h pendingTransactions) Less(i int, j int) bool {
	return h[i].firstPendingLSN() < h[j].firstPendingLSN()
}

func (h pendingTransactions) Swap(i int, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pendingIndexForMetrics = i
	h[j].pendingIndexForMetrics = j
}

func (h *pendingTransactions) Push(value any) {
	tx := value.(*lsnTransaction)
	tx.pendingIndexForMetrics = len(*h)
	*h = append(*h, tx)
}

func (h *pendingTransactions) Pop() any {
	last := len(*h) - 1
	tx := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	tx.pendingIndexForMetrics = -1
	return tx
}

func (h *pendingTransactions) updateAfterDelivery(tx *lsnTransaction, previousLSN uint64) {
	if tx.pendingIndexForMetrics < 0 {
		return
	}
	if len(tx.lsns) == 0 {
		heap.Remove(h, tx.pendingIndexForMetrics)
	} else if tx.firstPendingLSN() != previousLSN {
		heap.Fix(h, tx.pendingIndexForMetrics)
	}
}
