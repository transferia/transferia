# `errors`

A [category](categories/category.go) identifies the component. A code identifies the failure.
[`dterrors.FatalError`](../abstract/dterrors/error.go) prevents automatic restart.

Register each code once in [codes/error_codes.go](codes/error_codes.go).
Use [`coded.New` or `coded.Errorf`](coded/error.go) at the failure site and wrap with `%w` upstream.
Fatal logs and status messages use the outermost code.

## Responsibility

`coded.Register("yt", "access_denied").SetFault(coded.User)` marks every occurrence of this code as `user`.
Use `coded.Service` for Data Transfer errors. Omit [`SetFault`](coded/registry.go) for ambiguous cases (`unknown`).

Workers label `replication.blocked_since` using their built-in registry.
On registry changes in `trunk`, [CI](../../../error_responsibility.a.yaml) mirrors the registry to
`//home/data-transfer/fatal-errors/error_responsibility` on `kolmogorov` (`service` becomes `data_transfer`).
One transaction overwrites manual edits and deletes codes absent from Go.
DataLens uses the current mapping for historical errors. Missing codes resolve to `unknown`.

Update the [metric snapshot](../stats/replication_blocked_since/gotest/canondata/result.json) from the Arcadia root.

```sh
ya make -t -DDATA_TRANSFER_DISABLE_CGO -Z transfer_manager/go/pkg/stats/replication_blocked_since/gotest
```
