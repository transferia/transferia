# PostgreSQL DBLog snapshots

When DBLog is enabled and at least two snapshot workers are configured, activation
uses a sharded snapshot. A retry without resource cleanup reuses the plan and
saved chunk cursors. The next scheduled activation of a completed snapshot-only
transfer builds a fresh plan.
Manual Upload, Reupload, and AddTables keep their existing snapshot path.

## Reading chunks from a physical standby

Both single-worker and sharded DBLog snapshots automatically prefer a physical
standby for chunk queries. Each part independently selects a standby when
opening its pool and reuses it across chunks. A single-worker snapshot makes
one selection for the entire upload. Managed clusters pick a random available
asynchronous replica, or a random synchronous replica if none are asynchronous.
For explicit `Hosts`, HA discovery picks a random available standby. With no
available standby the worker reads from the primary. Slots, WAL readers,
signal writes and progress stay on the primary. The watermark probe also checks
`pg_class.relpersistence`: only permanent tables are read from a standby.
`UNLOGGED` tables are read from the primary even if the watermark is visible.

For **each** chunk the worker commits `L` on the primary, then waits up to five
seconds for that exact UUID in the table and transfer (or part) scope on the
standby. The first check is immediate. The delay between checks doubles from
1 ms to a maximum of 50 ms. Checks reuse a read-only `READ COMMITTED` transaction
so each statement gets a fresh snapshot. If the signal table DDL is still in
flight, a new transaction uses the remaining budget. The chunk read uses the
transaction that observed `L` and is not subject to the five-second wait limit.
If the check fails or times out, the worker reads this chunk from the primary
and tries the standby again for the next chunk. Cancellation and errors after
reading starts are propagated, not retried on another host. The worker writes
`H` (or `T`) only after a successful read. There is no prefetch across windows.

## Components of a sharded snapshot

A **part** is a primary-key range or a whole table assigned to a secondary
worker. A **chunk** is one SQL read within that part. The secondary reads
chunks and delivers changes from the part's slot. The main worker reads
the transfer's canonical slot in parallel and takes over WAL delivery for
each part as it finishes.

| Component | Role in the upload | Implementation |
| --- | --- | --- |
| `SnapshotLoader` and `DBLogSnapshotStorage` | On the main worker, the loader asks the PostgreSQL storage adapter to begin the snapshot, split tables and start the canonical WAL reader. Secondary workers claim parts from the coordinator and call the adapter's ordinary `LoadTable`. | [Loader](../../../worker/tasks/load_snapshot.go) · [PostgreSQL adapter](../dblog_snapshot_storage.go) |
| `Snapshot` and `Planner` | `BeginSnapshot` looks for an existing plan. `ShardTable` returns the saved parts on a retry or calls the planner to build new ones. Each `Part` describes which keys it owns. The SQL predicate and WAL routing both use those bounds. | [Snapshot](snapshot.go) · [Planner](plan.go) · [Part](part.go) |
| `OperationTablePart` and the coordinator | Each task's `Payload` stores the table, primary-key order and range bounds from the immutable `Part`. The coordinator tracks the worker assignment, counters and completion flag on the task. The loader reuses registered tasks on retry. | [Task record](../../../abstract/operation_table_part.go) · [Coordinator-backed task storage](../../../worker/tasks/table_part_provider/shared_memory/remote.go) |
| `snapshotBackend` and `dblog.Storage` | The backend opens PostgreSQL readers. For a secondary, it opens a slot dedicated to the assigned part and connects its WAL reader to the part loader. `IncrementalIterator` reads SQL chunks. `IncrementalAsyncSink` combines those rows with WAL and pushes the result to the destination. | [Backend](../dblog_snapshot_storage.go) · [Part loader](storage.go) · [Iterator](../../../dblog/incremental_iterator.go) · [Async sink](../../../dblog/incremental_async_sink.go) |
| `WALFilter` and `PartRouter` | Each secondary filters WAL for its assigned part. The main reader uses a filter containing all parts it has taken over. For a range, the router checks each key against the same half-open interval, `lower <= key < upper`. | [WAL filter](changes.go) · [Range router](part_router.go) |
| `mainShardedSink` | Receives WAL from the transfer's canonical slot. At a pending part's terminal marker it waits for the secondary's completion marker, adds the part to its filter and forwards subsequent changes for that part. | [Main reader](main_reader.go) · [Main sink](main_sharded_sink.go) |

## Planning

The configured initial cursor filters snapshot reads, not WAL routing. It is
not saved in the plan and must not change between attempts of the same
snapshot. A change before a part's slot opens may be absent from the result
if the cursor excludes the affected row from the snapshot read.

Legacy watermarks are scoped to the transfer, not to a snapshot attempt.
An existing transfer with a retained legacy slot and watermarks must keep
using one snapshot worker until that legacy state is retired deliberately.

Sharded DBLog requires standalone tables with primary keys. The provider checks
PostgreSQL partitioning and inheritance before destination cleanup, and the
main worker checks again at completion.
If any primary-key column lacks a local comparator that matches PostgreSQL
(for example `jsonb`, `inet`, or locale-aware text), the planner logs the reason
and assigns the whole table to one worker. Other tables can still use ranges.

## From snapshot reads to WAL delivery

The workers coordinate through watermarks in the source PostgreSQL table
`__data_transfer_signal_table`. Each part's markers are scoped by transfer ID
and part ID. The secondary brackets each SQL read with a low marker (`L`) and
a high marker (`H`, or `T` for the final read). When the main reader sees
`T` in its WAL stream, it checks the signal table for the secondary's completion
marker (`C`). [Watermarks](signal_table.go) · [Part signals](part_signal_table.go)

```mermaid
sequenceDiagram
    participant Main
    participant CP as Coordinator
    participant Worker as Part worker
    participant PG as PostgreSQL slots and signals
    participant Sink as Destination
    Main->>CP: Register parts or reuse saved tasks
    Main->>PG: Start the canonical WAL reader
    Worker->>CP: Claim a saved part
    Worker->>PG: Open part slot and mark ready (R)
    par Secondary scans the part
        loop Each chunk
            Worker->>PG: Read rows between L and H (T for the last chunk)
            Worker->>Sink: Submit snapshot rows not superseded by WAL
            Sink-->>Worker: Confirm write
            Worker->>PG: Save resume cursor (S)
        end
        Worker->>Sink: Submit remaining WAL for this part through T
        Sink-->>Worker: Confirm write
        Worker->>PG: Mark the part complete (C) and release its slot
        Worker->>CP: Mark the part task complete
    and Main reaches this part's T
        Main->>PG: Wait until C exists for this part
        Main->>Main: Add the part to the WAL filter
        Main->>Sink: Apply owned WAL through the end of the batch
        Sink-->>Main: Confirm write
        opt Last pending part
            Main->>CP: Set SnapshotState.Completed
        end
    end
```

The secondary waits for destination acknowledgment before saving the resume
cursor `S` or recording completion `C`. The main reader can take over the part
as soon as it reaches `T` and finds `C`. [Snapshot loader](../../../worker/tasks/load_snapshot.go)

Between a chunk's `L` and `H` (or terminal `T`), WAL supersedes snapshot
rows matching either the old or the new primary key. For a range scan,
`WALFilter.ResolveKeyImages` supplies both keys so `IncrementalAsyncSink`
can discard those snapshot rows. Then `WALFilter.Normalize` selects the WAL
changes owned by each reader. Routing requires the primary key, and an upsert
requires every writable column. If an update moves key 49 to 51 across a
boundary at 50, the lower range delivers a delete for 49 and the upper range
delivers an upsert for 51.
The WAL filter emits every owned row effect in input order, including repeated
writes to the same primary key.

With `REPLICA IDENTITY DEFAULT`, an `UPDATE` can omit unchanged TOAST values.
For an unchanged key in the chunk, the worker forwards the partial `UPDATE`
and rereads just the affected keys in a new `L`–`H` (or `L`–`T`) window.
Other rows stay under WAL reconciliation, including between windows. Conflicts
repeat the lookup without moving the cursor. The worker applies WAL through
the final window, writes the chunk, then saves `S` once. Unsharded DBLog
follows unwritten rows to their new keys. A move can cross the previous
cursor, so before acknowledging it the worker clears the resume bound in `S`.
A crash before the next checkpoint then restarts the table from the beginning.
Sharded key moves require a full
new image; use `REPLICA IDENTITY FULL` if the key can change.

## Recovery and completion

The secondary resumes its SQL scan from the key stored in `S`. If it finds
`R` for an unfinished part but the part's slot is missing, it stops because
the WAL needed to resume may have been lost. The task's `CompletedRows`
counts row events written to the destination during the current attempt,
including WAL. A retry resets this counter and resumes from the saved key.

On restart, main checks the signal table before opening the canonical slot. Each
part with `C` is already owned by main, including WAL replayed before its `T`.
Main waits at each remaining `T` until the worker records `C`. When a
snapshot-only attempt restores any completed parts, main also writes a fresh
recovery watermark and replays WAL through it before recording completion.
The coordinator stores `SnapshotState.Completed` under the transfer's
`postgres_dblog_snapshot` key. A snapshot-only transfer drops the canonical slot
after that state is saved. For a snapshot followed by replication, CDC continues
from the canonical slot.

`SnapshotState.OperationID` identifies the activation that created the plan. Main
records `CompletedByOperationID` when an activation completes it. A retry of the
completing activation keeps the saved plan and finishes finalization. A later
scheduled snapshot-only activation starts a fresh plan. Completed records saved
without `CompletedByOperationID` use the plan's `OperationID` for this comparison.

After the last handoff, polling commits the current window when the push returns.
Streaming can stop before acknowledging the batch. CDC resumes from the saved
slot position, so it can replay changes already applied to the destination.

Transfers predating snapshot-operation state resume from the existing replication
slot. When state exists, replication requires a valid, completed snapshot.
A missing canonical slot can be restored from its saved LSN with `pg_tm_aux`.
Without that recovery path, startup fails.

[Transfer snapshot state](state.go) · [Handoff and WAL replay tests](../../../../tests/e2e/pg2pg/dblog/dblog_test.go)
