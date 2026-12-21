package replication_blocked_since

import (
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/categories"
)

type initializationError struct {
	error
	stage string
}

var _ xerrors.Wrapper = (*initializationError)(nil)

func (e *initializationError) Unwrap() error { return e.error }

func SourceInitError(err error) error {
	return &initializationError{error: err, stage: "source_init"}
}

func SinkInitError(err error) error {
	return &initializationError{error: err, stage: "sink_init"}
}

func FailureStage(err error) string {
	var initErr *initializationError
	if xerrors.As(err, &initErr) {
		return initErr.stage
	}
	var categorized categories.CategorizedError
	if xerrors.As(err, &categorized) {
		switch categorized.Category() {
		case categories.Source:
			return "read"
		case categories.Target:
			return "push"
		}
	}
	return "unknown"
}
