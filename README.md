# Distributed Search Engine with Incremental Index Recovery

A small distributed search engine modelled on Elasticsearch. Documents are hash-partitioned across shards. Each shard
keeps its own inverted index and has a primary and replicas. A coordinator answers queries by scatter-gather and ranks
with BM25 using cluster-wide statistics. When a replica comes back after a crash or a network partition, it replays
the missing entries if the primary still retains them. Otherwise it installs a snapshot and resumes replication.

IITH Distributed Systems course project by Aviral Tyagi and Harsh Jaiswal. Start with [Running it](#running-it) for a working cluster. The [project report](VIVA_REPORT.md) explains the design and verification results. The [evaluation report](eval/REPORT.md) gives the benchmark methodology and measurements.

## Results at a glance

These figures come from the original single-host evaluation. Recovery speedups below measure the network catch-up phase.

- **Convergence:** a replica is partitioned and another crashed while replaces and deletes continue. After they
  recover, every copy matches a single-node reference with **zero differences** in documents, versions, tombstones
  and query results (order and exact scores).
- **Recovery is incremental:** with 1,000 missed updates, network catch-up takes 0.03–0.05 s whether the index holds 5k or
  100k documents. A full rebuild of a 100k-doc shard takes 3.3 s (real processes) to 8.2 s (Docker): 95–170× slower.
- **Correct merged search:** for every shard count from 1 to 4, the merged top-10 equals the single-node reference in
  order and score. Median latency falls from 19.5 ms (1 shard) to 7.3 ms (4 shards).
- **Bounded log:** without truncation the update log grows by 175–257 bytes per update; with truncation after
  snapshots it stayed around 1–2 MB in the measured workload.

## Architecture

```mermaid
flowchart LR
    client([Client / scripts]) -- "Write, Search" --> coord[Coordinator]
    subgraph s0 [Shard 0]
        p0[(Primary)] -. "Replicate stream" .-> r01[(Replica 1)] & r02[(Replica 2)]
    end
    subgraph s1 [Shard 1]
        p1[(Primary)] -.-> r11[(Replica 1)] & r12[(Replica 2)]
    end
    subgraph s2 [Shard 2]
        p2[(Primary)] -.-> r21[(Replica 1)] & r22[(Replica 2)]
    end
    coord -- "Write to one primary by document hash" --> p0 & p1 & p2
    coord -- "GetStats, SearchShard" --> p0 & p1 & p2
```

Every node is a separate process (a container under Docker Compose) and every call is gRPC. The protocol is defined in
[proto/dsearch/proto/search.proto](proto/dsearch/proto/search.proto).

| Component | Code | Role |
|---|---|---|
| Coordinator | [coordinator/](src/dsearch/coordinator/) | Routes each write to its shard's primary. Runs two-phase scatter-gather search and merges the shards' top-k. |
| Shard primary | [shard/primary.py](src/dsearch/shard/primary.py) | Gives each update the next sequence number, logs and applies it, then acknowledges. Serves replication and snapshots. |
| Replica | [shard/replica.py](src/dsearch/shard/replica.py) | Pulls from the primary, applies strictly in sequence order, recovers incrementally after a disconnect. |
| Node storage | [shard/store.py](src/dsearch/shard/store.py), [storage/](src/dsearch/storage/) | On every copy: an append-only update log, SQLite holding the applied seq and the latest snapshot, and the in-memory index. |
| Index and ranking | [index/](src/dsearch/index/) | Inverted index with per-document versions and tombstones; BM25 over global statistics. |
| Reference | [reference/single_node.py](src/dsearch/reference/single_node.py) | The same index code in one process, fed the same operations. The oracle for every correctness check. |
| Convergence checker | [convergence.py](src/dsearch/convergence.py) | Compares every copy of a running cluster, and the cluster's search results, with the reference. |

### Writes and replication

```mermaid
sequenceDiagram
    participant C as Client
    participant Co as Coordinator
    participant P as Primary (shard k)
    participant R as Replica
    C->>Co: Write(doc_id, version, text | delete)
    Co->>P: Write (shard = crc32(doc_id) % N)
    P->>P: seq += 1, append to log + fsync
    P->>P: apply if version is newer, then persist applied_seq
    P-->>Co: seq, applied?
    Co-->>C: shard, seq, applied?
    R->>P: Replicate(from_seq = applied_seq)
    P-->>R: missed entries in batches, then caught_up_seq
    P-->>R: live entries as they are written
    R->>R: per batch: log + fsync, apply, persist applied_seq
```

- **Versions and tombstones.** Every write carries a per-document version. It is applied only if newer than the stored
  version, including a tombstone's. A duplicate or an older request arriving out of order is a logged no-op. A delete keeps a
  tombstone `(doc_id, version)` that is logged, replicated and replayed like any other update. A late, older insert
  therefore can't bring a deleted document back. A replace removes the old postings and adds the new ones with no
  search in between.
- **Durability order.** Log and fsync, then apply to the index, then persist the applied seq. The applied seq is never
  ahead of the index. Replaying an entry twice leaves the same state.
- **Asynchronous replication.** The primary acknowledges once its own copy is durable. Each replica keeps one stream
  open to its primary: catch-up from its applied seq, a `caught_up_seq` marker, then live entries. Any gap or
  out-of-order seq drops the stream, and the replica reconnects from its applied seq.

### Recovery

- **Restart:** each shard copy loads its snapshot and replays its own log after it. A restarting replica then asks its primary for entries
  after its applied seq, which is exactly what it missed while down.
- **Partition:** HTTP/2 keepalive pings break a silent connection within seconds. The replica keeps retrying and
  catches up incrementally once the network heals.
- **Full rebuild, only when unavoidable:** with log truncation enabled, the primary keeps a fixed number of entries
  behind each snapshot. If a replica needs entries that were truncated, it fetches the primary's state at one seq,
  installs it crash-safely, and continues incrementally from there. Every full rebuild is logged at WARNING and
  counted in the node's status.

### Search

```mermaid
sequenceDiagram
    participant Co as Coordinator
    participant S as One copy of each shard
    Co->>S: GetStats(query terms)  (in parallel)
    S-->>Co: doc count, total length, per-term df
    Co->>Co: sum into global stats
    Co->>S: SearchShard(query, global stats, k)  (same copies)
    S-->>Co: local top-k
    Co->>Co: merge by (-score, doc_id) → global top-k
```

Once writes settle and the selected copies have caught up, global BM25 gives the same top-k document IDs and scores as the single-node reference. Ties are ordered by `doc_id`. The coordinator prefers primaries by default. With `round_robin`, successive queries rotate across copies. During statistics collection, an unreachable copy triggers a retry on the next copy. Both phases report the sequence number of the index they read. If a write lands on a shard between the phases, or the selected copy fails during scoring, the coordinator reruns both phases, trying failed copies last, so statistics and hits always come from the same index. It makes up to three attempts within the client's deadline. If the index changes on every attempt, the query fails with `ABORTED`. If no copy can answer, it fails with `UNAVAILABLE`. It never returns mixed or partial results.

## Running it

Run these commands from the repository root in a POSIX shell. The Makefile expects Make and Python 3.12 with `venv` support. The Docker path also needs a running Docker Engine with Compose v2. Dependency installation and the first corpus download require network access.

```sh
make venv
. .venv/bin/activate
make proto
make corpus
```

`make proto` generates the gRPC bindings. `make corpus` extracts 100,000 abstracts into `data/corpus.jsonl` and reuses the downloaded parquet on subsequent runs. For Python 3.11, use `python3.11 -m venv .venv`, activate it as above and run `python -m pip install -e ".[dev,eval,data]"` before the two remaining Make targets.

### Start, load, search and verify

The example assumes a fresh demo cluster and an unused operations file. It starts one coordinator and three shards with two replicas each. Only the coordinator publishes a host port. Shard service names resolve inside the Compose network. [Compose topology](config/docker.toml)

```sh
make cluster-up
docker compose ps
docker compose run --rm tools python scripts/cluster_status.py --wait-replicas 60
docker compose run --rm tools python scripts/load_data.py --limit 5000 --ops data/run/demo-ops.jsonl
python scripts/run_queries.py --coordinator 127.0.0.1:50050 "solar system" --k 5
docker compose run --rm tools python scripts/run_workload.py --count 1000 --rate 300 --ops data/run/demo-ops.jsonl
docker compose run --rm tools python scripts/cluster_status.py --wait-replicas 60
docker compose run --rm tools python scripts/check_convergence.py --ops data/run/demo-ops.jsonl
```

Compose should list ten running services. Status should list nine shard copies, with six live replicas whose applied sequences match their respective primaries after writes stop. Search prints ranked IDs and scores. The final check should exit 0 and report `0 differences`. The host and tools container share `data/`. Keep the operations file with its cluster data so the reference can reconstruct the run.

Use `docker compose down` to stop the services and keep their node volumes. Resume with `make cluster-up` and continue with the same operations file. **For an intentional reset**, `make cluster-down` deletes the node volumes. The host corpus and operations files survive the reset. Choose a new operations filename for the next fresh load.

### Demonstrate a replica partition and crash

From the activated host environment, run this independent scenario on port 50061. Reserve the project name `dsearch-demo-fault` for this demonstration. Each use of `--fresh` deletes that project's old volumes and starts a new operations file.

```sh
DSEARCH_COORDINATOR_PORT=50061 python scripts/fault_scenario.py --project dsearch-demo-fault --fresh --docs 5000 --churn 8000 --rate 300
docker compose -p dsearch-demo-fault down
```

The script partitions `shard0-replica1` and kills `shard1-replica2` during writes, reconnects and restarts them, waits for replication, then checks recovery counters and compares every copy with the reference. Look for `scenario PASSED`.

| Script | What it does |
|---|---|
| `prepare_corpus.py` | Downloads Simple English Wikipedia and writes the abstracts corpus. |
| `load_data.py` | Inserts the corpus through the coordinator and starts the ops file (each acknowledged operation, for the reference). |
| `run_workload.py` | Seeded churn: replaces, deletes, re-inserts, plus stale and duplicate re-sends. Appends to the ops file. |
| `inject_fault.py` | `kill`, `start`, `disconnect`, `connect`, `freeze`, `unfreeze` a Compose service. |
| `cluster_status.py` | Every copy's applied and logged seq, log size, recovery sessions and full rebuilds. |
| `check_convergence.py` | Rebuilds the reference from the ops file and compares every copy and the search results with it. Exit 0 means zero differences. |
| `run_queries.py` | Runs queries through the coordinator and prints hits and latency. |
| `fault_scenario.py` | The full partition-and-crash scenario above, ending with the convergence check. |

Use `--coordinator` with the load, workload and query clients. The status and convergence scripts read the shard topology from `--config` or `DSEARCH_CONFIG`. Run those two inside the Compose network when using the Docker topology. Run fault-injection scripts on the host.

### Without Docker

For a complete process-based demo, run `python -m pytest -v tests/integration/test_process_cluster.py` after setup. The test generates its own corpus, starts the coordinator and shard processes on loopback, loads and queries data, crashes and restarts a replica, checks convergence and shuts down the processes.

- `python -m dsearch.coordinator` and `python -m dsearch.shard` run one node each, configured as below.
- [dsearch.process_cluster.ProcessCluster](src/dsearch/process_cluster.py) starts a whole cluster as local OS
  processes, with real `SIGKILL` crashes. The evaluation and the process tests use it.
- [dsearch.local_cluster.LocalCluster](src/dsearch/local_cluster.py) runs a whole cluster inside one Python process
  on localhost ports. Most integration tests use it.

### Configuration

Each node reads an optional TOML file at `$DSEARCH_CONFIG`, holding the shared topology (see
[config/cluster.example.toml](config/cluster.example.toml)). `DSEARCH_*` environment variables override it.

| Variable | Default | Meaning |
|---|---|---|
| `DSEARCH_NODE_ID`, `DSEARCH_ROLE`, `DSEARCH_SHARD_ID` | `node-0`, `coordinator`, none | Node identity; role is `coordinator`, `primary` or `replica` |
| `DSEARCH_HOST`, `DSEARCH_PORT` | `127.0.0.1`, `50051` | Listen address |
| `DSEARCH_NUM_SHARDS`, `DSEARCH_REPLICAS_PER_SHARD` | `3`, `2` | Must match the `[[shards]]` topology |
| `DSEARCH_DATA_DIR` | `data` | The node stores its log and SQLite state in `<data_dir>/<node_id>/` |
| `DSEARCH_SNAPSHOT_EVERY` | `10000` | Applied entries between snapshots (0 = off) |
| `DSEARCH_LOG_RETENTION` | `0` | Log entries kept behind each snapshot (0 = never truncate) |
| `DSEARCH_SEARCH_PREFERENCE` | `primary` | `primary` or `round_robin` over a shard's copies |
| `DSEARCH_RPC_TIMEOUT` | `5.0` | Seconds per coordinator-to-shard call |
| `DSEARCH_KEEPALIVE_TIME`, `DSEARCH_KEEPALIVE_TIMEOUT` | `5.0`, `5.0` | HTTP/2 ping interval and ack timeout (partition detection) |
| `DSEARCH_LOG_LEVEL` | `INFO` | Python log level |
| `DSEARCH_FORCE_FULL_REBUILD` | `0` | Replica does a full rebuild on first connect. Evaluation baseline only |

In Compose, host variables only reach a container when the Compose file passes them through. For example, set `DSEARCH_SEARCH_PREFERENCE=round_robin` when starting the coordinator to rotate reads. For shared settings such as `snapshot_every` and `log_retention`, edit `config/docker.toml` and run `make cluster-up` to rebuild the image and recreate the services.

## Tests

```sh
make test          # unit, integration and property tests
make test-docker   # requires Docker, data/corpus.jsonl and a free host port 50060
```

The Docker test uses the disposable Compose project `dsearch-test` and removes its node volumes and test operations file. A skipped Docker test means the container scenario was not exercised.

| What is checked | Where |
|---|---|
| Versions, stale/duplicate/reordered writes, tombstones blocking re-inserts | [tests/unit/test_index_versions.py](tests/unit/test_index_versions.py), [tests/property/test_index_properties.py](tests/property/test_index_properties.py) |
| Replace is atomic for search, including a replicated batch | [tests/unit/test_replace_atomic.py](tests/unit/test_replace_atomic.py) |
| BM25, tokenizer, routing | [tests/unit/](tests/unit/) |
| Durability order, crash between steps, idempotent replay, torn log tails | [tests/unit/test_durability_order.py](tests/unit/test_durability_order.py), [test_log_replay.py](tests/unit/test_log_replay.py), [test_update_log.py](tests/unit/test_update_log.py), [test_batch_writes.py](tests/unit/test_batch_writes.py), [tests/property/test_store_recovery.py](tests/property/test_store_recovery.py) |
| Replication and exact catch-up counts (only the missed range is replayed) | [tests/integration/test_replication.py](tests/integration/test_replication.py), [tests/unit/test_primary_catchup.py](tests/unit/test_primary_catchup.py) |
| Global-stats search matches the reference in order and score | [tests/integration/test_scatter_gather.py](tests/integration/test_scatter_gather.py), [tests/property/test_cluster_search.py](tests/property/test_cluster_search.py) |
| **Convergence after a disconnect during replaces and deletes** | [tests/integration/test_convergence.py](tests/integration/test_convergence.py), [tests/property/test_convergence.py](tests/property/test_convergence.py), [tests/property/test_replication_convergence.py](tests/property/test_replication_convergence.py) |
| Silent network partition (black-holing TCP proxy) | [tests/integration/test_partition.py](tests/integration/test_partition.py) |
| Real `SIGKILL` crashes of separate processes | [tests/integration/test_process_cluster.py](tests/integration/test_process_cluster.py) |
| Log truncation and full rebuild | [tests/unit/test_store_truncation.py](tests/unit/test_store_truncation.py), [tests/integration/test_full_rebuild.py](tests/integration/test_full_rebuild.py) |
| Docker Compose partition-and-crash scenario | [tests/docker/test_cluster_convergence.py](tests/docker/test_cluster_convergence.py) |

The Hypothesis tests generate random insert, replace and delete sequences, including duplicates and reorderings, and
disconnect a replica at a random point. Every one is checked against the single-node reference.

## Evaluation

Recovery time (incremental replay vs full rebuild), update-log growth, and query latency as shards are added, each
measured on real processes and on Docker. Full results, method and limitations: [eval/REPORT.md](eval/REPORT.md).

| | |
|---|---|
| ![Recovery vs index size](eval/plots/recovery_vs_index_size.png) | ![Recovery vs missed updates](eval/plots/recovery_vs_missed.png) |
| ![Update-log growth](eval/plots/log_growth.png) | ![Query latency](eval/plots/query_latency.png) |

For commands, Linux work-directory guidance and the distinction between catch-up and total restart time, see [Reproducing the evaluation](eval/REPORT.md#reproducing).

### Troubleshooting

| Symptom | What to check |
|---|---|
| Python cannot import `dsearch` or generated protobuf modules | Activate the project environment, install the editable package and run `make proto` from the repository root. |
| Coordinator port already in use | Set `DSEARCH_COORDINATOR_PORT` to a free port before bringing up Compose. Pass the same port to host clients with `--coordinator 127.0.0.1:PORT`. |
| Load reports that its operations file exists | Continue the existing run with `run_workload.py`. A fresh load requires fresh shard data and an unused operations file. |
| A replica stays behind | Stop churn, run the status command with `--wait-replicas`, and inspect `docker compose logs shard0-replica1 shard0-primary` for the affected pair. A missing log range triggers a full rebuild. |
| Convergence reports differences | Verify the ops filename belongs to this cluster, wait for all replicas to catch up, then repeat the check while writes are idle. |

## Scope and limitations

- **No primary failover.** There is no leader election. While a shard's primary is down, writes to that shard fail with
  `UNAVAILABLE`, and searches use its replicas. Writes resume when the primary restarts from its own log.
- **Replication is asynchronous.** A write is acknowledged once the primary's copy is durable. A search on a replica can
  briefly miss the newest writes until it catches up.
- **Versions come from the client** (like Elasticsearch's external versioning), and the index is held in memory on
  every copy.
- All experiments ran on one laptop; see the limitations in [eval/REPORT.md](eval/REPORT.md).

## Repository layout

```
proto/dsearch/proto/search.proto   gRPC services and messages (the source of truth)
src/dsearch/
  coordinator/                     routing, scatter-gather search, coordinator server
  shard/                           primary, replica, node storage, shard server
  storage/                         update log, log entry encoding, SQLite state
  index/                           tokenizer, inverted index, BM25, operations
  reference/                       single-node reference
  convergence.py                   convergence checker
  workload.py, ops_file.py         workload driver and the record of sent operations
  local_cluster.py, process_cluster.py   whole clusters for tests and evaluation
scripts/                           cluster, data, fault-injection and checking scripts
eval/                              evaluation scripts, plots, results/summary.md, REPORT.md
tests/                             unit/, property/, integration/, docker/
config/                            cluster topologies (example, Docker)
Dockerfile, docker-compose.yml, Makefile
```
