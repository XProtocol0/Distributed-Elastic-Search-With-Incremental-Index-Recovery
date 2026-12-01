# Distributed search with incremental index recovery

**Final project report · IITH Distributed Systems · Aviral Tyagi and Harsh Jaiswal**

## Problem and scope

When a replica loses contact with its primary, documents may be inserted, replaced or deleted while it is away. The replica must reconstruct the same searchable state, including deletions. Transferring every document after a brief outage wastes bandwidth and time. This project gives each shard a durable, ordered update log so a returning replica can request just the missing range. The evaluation compares that protocol with transferring a complete snapshot.

The implementation uses Python, gRPC and Protocol Buffers, SQLite, and an in-memory inverted index. The standard deployment has ten processes on one host under Docker Compose. For installation, runnable commands and expected output, see the [operator walkthrough](README.md#running-it).

## Architecture and data ownership

| Component | Responsibility |
|---|---|
| One coordinator | Routes each write to one primary using CRC32 of the document ID modulo the shard count. Queries one copy of every shard and merges their ranked hits. |
| Three primaries | Each owns one shard's write order, update log and index. Acknowledges durable writes and serves replication and snapshot requests. |
| Six replicas | Two per shard. Each pulls changes from its primary, maintains its own disk state and index, and can serve reads. |
| Single-node reference | Applies the recorded operations sequentially using the same index implementation. The checker compares shard contents and distributed query results against it. |

Each shard copy stores its own `update.log` and `state.db`. Log records have a four-byte length and a four-byte CRC32 followed by a serialized Protobuf entry containing the sequence number and operation. SQLite stores recovery metadata and snapshot documents. The running search index holds postings, term frequencies, lengths, document versions and tombstones. [Log format](src/dsearch/storage/update_log.py) · [Storage implementation](src/dsearch/shard/store.py) · [RPC contract](proto/dsearch/proto/search.proto)

## Write and replication flow

1. The client sends an operation with a nonempty document ID and a positive version. Insert and replace are versioned upserts with text. Delete carries no text. A given document ID and version must identify one operation.
2. The coordinator selects the primary. Under its write lock the primary assigns the next shard sequence number, appends the entry and flushes it to disk.
3. The index applies a newer document version. A delete leaves a tombstone with its version. A stale or duplicate version leaves the document unchanged. Both outcomes advance the shard sequence and are persisted before acknowledgement.
4. The reply includes the shard ID, sequence and whether the document changed. Each replica independently receives consecutive entries, flushes a batch to its log, applies it in memory and persists the last applied sequence.

**Example.** A replace for document `A` at version 4 followed by a delete at version 5 leaves a tombstone at version 5. Retrying the replace produces a new log entry with `applied=false`. The document stays deleted on the primary, on a caught-up replica and after replay. The document version resolves conflicts for one ID. The shard sequence locates all operations a replica still needs. [Write types](src/dsearch/index/operation.py) · [Primary](src/dsearch/shard/primary.py) · [Replica](src/dsearch/shard/replica.py)

## Recovery flow

```mermaid
flowchart TD
    Boot[Replica process starts] --> Restore[Load local snapshot and replay later local log entries]
    Restore --> Ask[Request entries after local applied_seq]
    Heal[Network reconnect] --> Ask
    Ask --> Range{Next required sequence retained?}
    Range -->|Yes| Replay[Apply consecutive missing entries in batches]
    Range -->|No| Fetch[Fetch primary document state at a fixed sequence]
    Fetch --> Install[Commit snapshot and sequence, reset log, rebuild in-memory index]
    Install --> Ask
    Replay --> Marker[Receive caught_up_seq marker]
    Marker --> Live[Continue consuming live writes]
```

On restart, a shard copy rebuilds from its **snapshot sequence** and replays the valid log tail after it. A network reconnect on a running replica resumes from its current **applied sequence**. For example, a replica at sequence 99 can catch up if the primary's first retained entry is 100. If the first retained entry is 101 and the primary has advanced, the primary returns `OUT_OF_RANGE` and the replica requests a snapshot. The snapshot stream carries versioned document records, including tombstones, at one sequence. Writes after that sequence arrive through replication.

By default a shard snapshots every 10,000 applied entries and keeps its update log. A positive `log_retention` allows truncation through `snapshot_seq - log_retention`. Shorter retention saves disk space and increases the chance that a long outage will require a full rebuild. The retained byte size depends on the entry sizes. [Storage and snapshot installation](src/dsearch/shard/store.py) · [Full rebuild tests](tests/integration/test_full_rebuild.py)

## Search flow and consistency

The coordinator asks one copy per shard for the document count, total document length and query-term document frequencies. It aggregates these statistics and sends them back to the selected copies for BM25 scoring. Each copy returns local top-k hits. The coordinator merges by descending score, breaking ties by document ID. Once writes settle and copies catch up, the distributed top-k matches the reference in order and score. [Search sequence diagram](README.md#search)

During statistics collection the coordinator can select another reachable copy. If a selected copy fails during scoring, the client receives `UNAVAILABLE` and can retry the whole search. A concurrent write between phases can also change which documents are scored. In a controlled one-shard check, inserting a second matching document between phases returned both hits with the earlier score of 0.28768. Repeating the query on the settled index gave both hits 0.18232. The implementation provides atomic replacement of one document's postings, but the two RPC rounds have no shared read snapshot.

## Verification and results

The functional check at commit `2c9d418` passed 157 unit, integration and property tests and one Docker integration test. The Docker run loaded 5,000 documents and sent 8,000 further operations while one replica was partitioned and another was killed. After recovery, all nine shard copies matched the reference across 15,000 document checks and 20 queries per copy. The two affected replicas replayed 1,060 and 1,018 entries respectively. The checker compares versions, text, tombstones, applied sequences and ranked hits. Its shared index code makes it a check on distributed behavior. Separate unit tests exercise the tokenizer and BM25 formula. [Test coverage and commands](README.md#tests) · [Convergence checker](src/dsearch/convergence.py)

| Evaluation question | Observed result |
|---|---|
| How much does replay save at 100,000 documents? | In one Linux process trial with 1,000 missed updates, network catch-up took 0.060 s incrementally and 3.538 s with a full rebuild. Including startup and local recovery, the times were 2.895 s and 6.377 s. Both restored copies matched the primary. |
| Does retaining fewer log entries save space? | After 50,000 mixed updates, the unrestricted log occupied 12.8 MB. With snapshots every 5,000 and retention of 5,000 entries, it occupied 1.1 MB. |
| Does sharding preserve results and improve latency? | With 50,000 documents and settled writes, exact top-10 results matched at one through four shards. Median process latency fell from 29.20 ms to 10.32 ms in the Linux check. |

The original macOS evaluation used three recovery trials per point. Its 95–170× speedup refers to network catch-up at 100,000 documents and 1,000 missed entries. Total restart speedup was 2.3–3.1× there. The Linux check above sampled a smaller set of configurations. [Evaluation design, results and reproduction commands](eval/REPORT.md)

## Demonstration and interpretation

Follow the [start, load and verify commands](README.md#start-load-search-and-verify), then the [partition-and-crash demonstration](README.md#demonstrate-a-replica-partition-and-crash). For a viva, show the query result before the outage, the recovery sessions after healing, and the final reference comparison. For incremental catch-up, the session's replay count should equal `caught_up_seq - from_seq`. A replica marked live has reached its catch-up marker. After writes stop, compare its applied sequence with its primary's to establish that it is current.

## Limitations and next steps

- **Availability.** The coordinator and primaries have fixed roles. A primary outage interrupts writes to that shard until it returns. Replicas can serve reads and can lag while replication is in progress. The protocol sets no maximum lag.
- **Search consistency.** A bounded retry of both phases could improve availability during a mid-query failure. A consistent read view per shard across the two phases would address the observed statistics mismatch during writes.
- **Operations.** The Docker benchmark's host-side cleanup can fail on Linux when a container owns its data directory. Isolate each benchmark point as described in the evaluation guide. Running benchmark containers with compatible file ownership would simplify repeat runs.
- **Scale.** Changing the shard count changes document routing. Redistributing existing data requires reindexing. The measurements cover a single host and the tested corpus and workload.

## Viva questions

**When is full recovery cheaper?** In the original 20,000-document experiment, incremental recovery won on total restart time at 10,000 missed entries, and full recovery won at 20,000. Those measurements bracket the crossover for that workload. The operational protocol chooses full recovery when required history is missing. The benchmark can also force it for comparison.

**Why does a fast network catch-up give a smaller end-to-end gain?** A restarted replica first opens its local state and reconstructs the index. At 100,000 documents that local work took most of the incremental restart time.

**What establishes convergence?** After writes stop, wait for all replicas to reach their primary's sequence, replay the acknowledged operations into the reference, and compare each copy's documents and search results. This verifies the exercised histories. The property tests extend coverage by generating reordered, repeated and interrupted histories.
