# relay

A Kafka-like distributed message broker in Rust, built for the DE mini project.

Topics are append-only logs split into partitions. Producers publish batches,
consumers read at their own pace and can replay history, and partitions are
replicated across a cluster of brokers so an acknowledged write survives a
process dying.

**Status: working implementation of system design #2** — each partition has its
own leader, so writes spread across the cluster and a failure is isolated to the
partitions the dead broker led. Verified end to end on a real three-broker
cluster, including SIGKILL and recovery. Pieces that are deliberately stubbed sit
behind traits — see [Extension points](#extension-points).

## Quick start

```bash
cargo test --workspace          # 43 tests, no cluster needed
scripts/cluster.sh start        # three brokers on 127.0.0.1:9092-9094
cargo run --bin relay-demo      # workload exercising every requirement
scripts/cluster.sh clean        # stop and delete the logs on disk
```

The demo walks through partition leadership, concurrent batched publishing,
idempotent retries, independent consumers, replay, long polling, and the
replication state of each partition — printing what it is demonstrating as it
goes, so the output doubles as a demo script.

## Layout

| Crate | What lives there |
|---|---|
| `crates/protocol` | Wire types, framing, codec, partitioner, pooled connections |
| `crates/storage` | The append-only log: `PartitionLog` trait, in-memory and on-disk |
| `crates/broker` | Broker node: topics, replication, cluster layout, TCP server |
| `crates/client` | `Producer` and `Consumer`, plus leader-aware routing |

```
        TCP (length-prefixed frames)
                  |
              server.rs        accept loop, one task per connection
                  |
             handler.rs        one function per API verb
     /            |          \
 topic.rs    replication.rs   group.rs
 (logs,      (push to         (consumer
  long poll)  followers,       cursors)
      |       backfill)
 relay-storage    |
 (append-only)  cluster.rs     who leads what
```

## How the requirements are met

**Append-only log.** `PartitionLog::append` only ever adds; there is no delete
or update in the trait. Offsets are dense from 0 and never reused, which is what
makes replay and audit possible.

**Multiple simultaneous publishers.** Each partition has its own produce lock, so
producers writing to different partitions never contend. The demo runs four
concurrent producers.

**Batching.** `RecordBatch` is the unit of transfer, replication, and fsync. The
producer accumulates per partition and flushes on a record or byte threshold.

**Idempotency.** Batches carry `(producer_id, base_sequence)`. The broker
remembers the last sequence per producer per partition and answers a retry with
the offsets from the original append, without touching the log. This is what
makes "retry on timeout" and "no duplicate orders" compatible.

**Reads do not delete, and replay works.** Consumers hold their own cursor.
`seek_to_beginning()` re-reads the whole history; nothing on the broker changes.

**Long polling.** A fetch parks on a `Notify` per partition and wakes on the
append itself, not on a timer.

**Independent consumers.** No server-side state is written on a read unless a
consumer explicitly commits an offset under a group name.

**Replication.** Every partition is replicated to `replication_factor` brokers.
The leader appends, pushes to followers concurrently, and only advances the high
watermark once enough replicas have it. `Acks::Quorum` requires a majority, so a
committed record survives the loss of the leader.

**Surviving termination and reconciling.** Logs are fsynced before acknowledging
and recovered on startup, including discarding a torn tail from an unclean kill.
A follower that is behind reports where it actually is, and the leader backfills
it from its own log — driven both by live produces and by a background sync task,
so a restarted broker catches up even while the cluster is idle.

## The publish path

Design #2's lifecycle, and where each step lives:

| Step | Where |
|---|---|
| 1. Determine target partition | client — `Partitioner`, hashes the key |
| 2. Find the leader for that partition | client — `Client::leader_for`, from cached metadata |
| 3. Send to the partition leader | client — `Client::call_leader` |
| 4. Assign the next offset | broker — `PartitionLog::append` |
| 5. Append to the leader's local log | broker — same call, fsynced before it returns |
| 6. Replicate to follower replicas | broker — `Replicator::replicate`, pushed concurrently |
| 7. Wait for the required acks | broker — `Acks::Quorum` waits for a majority |
| 8. Mark as committed | broker — `Partition::commit_up_to` advances the high watermark |
| 9. Respond with partition + offset | broker — `Response::Produce` |

A broker that is asked to write a partition it does not lead refuses with
`NotLeader` **and names the real leader**, so a client with stale metadata
re-routes instead of writing to the wrong log.

## Design decisions

**Leadership is computed, not elected.** Every broker derives the same partition
assignment from the same pure function of (sorted member list, topic, partition),
so all brokers agree without exchanging a message. No coordination, no split
brain, trivially debuggable.

The cost is honest and worth stating in the presentation: **there is no automatic
failover.** If a partition's leader dies, that partition goes read-only until it
comes back. Followers keep serving reads. `leader_epoch` is already threaded
through the protocol so a real election can be dropped in later.

**Leader push, not follower pull.** Kafka has followers pull from the leader.
Pushing is simpler and lower latency on the happy path; the cost is that the
leader owns catch-up logic, which is `Replicator::backfill`.

**Quorum, not all replicas.** `Acks::Quorum` waits for a majority rather than
every replica, so one dead broker out of three is not an outage.

**JSON on the wire.** Readable in a tcpdump and in the demo. Everything goes
through two functions in `protocol::codec`, so swapping in bincode is a two-line
change.

**Topic layout is pushed, never guessed.** Design #2's stated cost is needing
cluster metadata about which partition has which leader. Leadership itself is
computed, but a topic's *shape* cannot be — so the broker that receives a
`CreateTopic` fans the layout out to every peer with `SyncTopic`, and a follower
that is asked to replicate a topic it has never heard of refuses rather than
inventing a partition count. A broker that was down at create time is repaired on
the replication path. Letting a replica guess produced a log that silently could
not accept the partitions it had invented away.

## Extension points

Each of these is a trait with a working implementation behind it, so the swap is
local:

| Want to change | Swap | Where |
|---|---|---|
| Leader election (Raft, bully) | `Assigner` | `broker/src/cluster.rs` |
| Design #1 vs #2 for comparison | `AssignmentStrategy` in config | `--single-leader 1` |
| Storage (mmap, tiered, retention) | `PartitionLog` | `storage/src/log.rs` |
| Wire format (bincode, protobuf) | `codec::{encode,decode}` | `protocol/src/codec.rs` |
| Partitioning (sticky, custom) | `Partitioner` | `protocol/src/partition.rs` |
| Replication strategy | `Replicator` | `broker/src/replication.rs` |

## Known gaps

Things that are stubbed or missing, stated plainly rather than hidden:

- **No leader failover.** Covered above: a partition whose leader dies goes
  read-only until that broker returns. Followers keep serving reads, and the
  other partitions are unaffected — which is the failure isolation design #2
  buys.
- **Consumer group offsets are in memory** and do not survive a broker restart.
  Consumer *groups* proper (partition assignment across members, rebalancing) are
  not implemented.
- **No retention or compaction.** One file per partition, growing forever.
  `log_start_offset` is already in the trait for when segments roll.
- **Idempotency state is in memory** and unbounded — no producer expiry, and it
  is lost on restart.
- **One in-flight batch per producer per partition** for dedup purposes.
- **Followers learn the committed point one round late.** A background sync task
  carries it, so the watermark converges within `replica_sync_interval_ms` when
  writes stop rather than never.

## Bugs found by testing against a real cluster

Worth keeping in the presentation — each one passed the in-process tests and only
showed up against three real broker processes:

- **Followers truncated in a healthy cluster.** The background sync task
  snapshotted the leader's log end; a produce advanced the log before the probe
  went out, and the stale snapshot made a perfectly current follower look like it
  had diverged *ahead*. The leader then truncated committed data off a good
  replica. Divergence is now judged against the leader's log end at decision
  time.
- **Long polling always waited the maximum.** The consumer polled every partition
  and waited for all of them, so a record arriving immediately was withheld until
  every idle partition timed out. `poll` now sweeps non-blocking first, then
  returns with the first partition to produce a record.
- **A retry could double-append.** The idempotency tracker was only updated after
  the ack check, so a batch that appended but fell short of its quorum was not
  recognized on retry. It is now recorded at append time, and a retry finishes
  the replication instead of writing a second copy.
- **A missed wakeup in the long poll.** `Notify::notified()` does not enroll a
  waiter until first polled, so an append landing in the gap woke nobody.

## Running a cluster by hand

```bash
cargo build --release
./target/release/relay-broker --config config/broker-1.json
./target/release/relay-broker --config config/broker-2.json
./target/release/relay-broker --config config/broker-3.json
```

Or without config files:

```bash
relay-broker --id 1 --listen 127.0.0.1:9092 \
             --peer 2=127.0.0.1:9093 --peer 3=127.0.0.1:9094 \
             --data-dir data/broker-1
```

To demonstrate resilience: `scripts/cluster.sh kill 2` (SIGKILL, no clean
shutdown), rerun the demo, then `scripts/cluster.sh start 2` and watch it
backfill.
