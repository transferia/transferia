// Package dblog defines the boundary between the MySQL provider and a
// snapshot implementation. It must not import the parent provider.
package dblog

// The same key policy is used for discovery and every reader. NewSnapshot
// is called only for lifecycle operations, never while probing capabilities.
type Factory interface {
	KeyPolicy
	NewSnapshot(Runtime) (Snapshot, error)
}

// A nil factory means this build cannot run a requested DBLog snapshot.
func NewFactory() Factory {
	return nil
}

// SystemTables returns only names reserved by the installed implementation.
func SystemTables() []string {
	return nil
}
