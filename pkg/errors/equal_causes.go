package errors

import (
	"runtime"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
)

// EqualCauses checks whether two errors have the same cause and code for retry warnings.
// A changed error code can carry a new diagnosis even when the cause frame is unchanged.
func EqualCauses(a error, b error) bool {
	if a == nil || b == nil {
		return false
	}
	var codeA, codeB coded.CodedError
	hasCodeA := xerrors.As(a, &codeA)
	hasCodeB := xerrors.As(b, &codeB)
	if hasCodeA != hasCodeB || (hasCodeA && codeA.Code() != codeB.Code()) {
		return false
	}
	frameA, exists := extractCauseFrame(a)
	if !exists {
		return false
	}
	frameB, exists := extractCauseFrame(b)
	if !exists {
		return false
	}
	return frameA.Function == frameB.Function && frameA.Line == frameB.Line
}

func extractCauseFrame(e error) (result runtime.Frame, exists bool) {
	xStackTrace := xerrors.StackTraceOfCause(e)
	if xStackTrace == nil {
		return runtime.Frame{}, false
	}
	rStackTrace := xStackTrace.StackTrace()
	if rStackTrace == nil {
		return runtime.Frame{}, false
	}
	frames := rStackTrace.Frames()
	if len(frames) == 0 {
		return runtime.Frame{}, false
	}
	return frames[0], true
}
