package replication_blocked_since

import (
	"sync"
	"time"

	"github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/pkg/errors/coded"
	"github.com/transferia/transferia/pkg/errors/codes"
)

// ReplicationBlockage tracks consecutive failed attempts within one running worker.
type ReplicationBlockage struct {
	mu      sync.Mutex
	values  metrics.GaugeVec
	current metrics.Gauge
	outcome string
	code    string
	stage   string
	since   int64
	attempt uint64

	lastErrorAt metrics.GaugeVec
}

func New(registry metrics.Registry) *ReplicationBlockage {
	b := &ReplicationBlockage{
		mu:      sync.Mutex{},
		current: nil,
		outcome: "",
		code:    "",
		stage:   "",
		since:   0,
		attempt: 0,
		values:  registry.GaugeVec("replication.blocked_since", []string{"outcome", "error_code", "responsibility", "stage"}),

		lastErrorAt: registry.GaugeVec("replication.last_error_at", nil),
	}
	b.lastErrorAt.With(nil).Set(0)
	b.set("clear", "none", "none", 0)
	return b
}

// The caller holds mu except during initial construction.
func (b *ReplicationBlockage) set(outcome, code, stage string, value int64) {
	if b.current == nil || b.outcome != outcome || b.code != code || b.stage != stage {
		if b.current != nil {
			b.current.Set(-1)
		}
		responsibility := coded.GetResponsibility(coded.Code(code))
		b.current = b.values.With(map[string]string{
			"outcome":        outcome,
			"error_code":     code,
			"responsibility": string(responsibility),
			"stage":          stage,
		})
		b.outcome = outcome
		b.code = code
		b.stage = stage
	}
	b.current.Set(float64(value))
}

func (b *ReplicationBlockage) Failed(code, stage string, fatal bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.attempt++
	b.lastErrorAt.With(nil).Set(float64(now.Unix()))
	if b.since == 0 {
		b.since = now.Unix()
	} else if !fatal && isRecoverableRead(code, stage) && !isRecoverableRead(b.code, b.stage) &&
		coded.GetResponsibility(coded.Code(b.code)) != coded.User {
		// A source reply cannot clear an earlier failure visible to the on-call alert.
		return
	}
	outcome := "retry"
	if fatal {
		outcome = "terminal"
	}
	if code == "" {
		code = codes.Unspecified.ID()
	}
	b.set(outcome, code, stage, b.since)
}

func isRecoverableRead(code, stage string) bool {
	return stage == "read" && (code == codes.NetworkUnreachable.ID() || code == codes.PostgresKeeperLockLost.ID())
}

// OnNextSuccessfulPush returns a recovery callback scoped to this attempt.
// Late completions from an older attempt cannot clear a more recent failure.
func (b *ReplicationBlockage) OnNextSuccessfulPush() func() {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.since == 0 {
		return nil
	}
	attempt := b.attempt
	return sync.OnceFunc(func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.attempt == attempt {
			b.since = 0
			b.set("clear", "none", "none", 0)
		}
	})
}

// Close releases the series of a worker hosted in a longer-lived process.
func (b *ReplicationBlockage) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.attempt++
	b.values.Reset()
	b.lastErrorAt.Reset()
}
