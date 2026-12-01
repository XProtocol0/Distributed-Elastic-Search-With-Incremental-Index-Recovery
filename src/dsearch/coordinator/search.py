"""Two-phase scatter-gather search with global BM25 statistics.

Phase 1: ask one copy of every shard for its share of the stats for the
         query's terms (trying the shard's copies in preference order) and
         sum them into global stats.
Phase 2: ask the same copies for their local top-k scored with the global
         stats, then merge into the global top-k by (-score, doc_id).

Both replies carry the seq of the index they were read from. If a write
landed on a shard between the phases, or a copy failed in phase 2, both
phases are rerun (bounded attempts, within the request's deadline), so
stats and hits always describe the same index.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
import logging
import time
from dataclasses import dataclass

import grpc

from dsearch.config import SearchPreference, ShardTopology
from dsearch.index.bm25 import CorpusStats
from dsearch.index.inverted_index import SearchHit
from dsearch.index.tokenizer import query_terms
from dsearch.proto import search_pb2, search_pb2_grpc
from dsearch.wire import hits_from_proto, stats_from_proto, stats_to_proto

MAX_SEARCH_ATTEMPTS = 3

log = logging.getLogger(__name__)


class ShardUnavailableError(Exception):
    """No copy of a shard could serve its part of the search."""


class PhaseTwoError(ShardUnavailableError):
    """The copy chosen in phase 1 failed in phase 2; the search can be rerun."""

    def __init__(self, message: str, address: str) -> None:
        super().__init__(message)
        self.address = address


class IndexChangedError(Exception):
    """A shard's index changed between the two phases on every attempt."""


@dataclass(frozen=True)
class _ShardStats:
    address: str
    stats: CorpusStats
    index_seq: int


@dataclass(frozen=True)
class SearchResult:
    hits: list[SearchHit]
    copies_read: list[str]  # address of the copy read for each shard, by shard id


def merge_top_k(per_shard: list[list[SearchHit]], k: int) -> list[SearchHit]:
    """Merge per-shard top-k lists (each sorted by -score, doc_id) into the global top-k."""
    merged = heapq.merge(*per_shard, key=lambda h: (-h.score, h.doc_id))
    return list(itertools.islice(merged, k))


class ScatterGather:
    def __init__(
        self,
        shards: tuple[ShardTopology, ...],
        preference: SearchPreference,
        rpc_timeout: float,
        channel_options: list[tuple[str, int]] | None = None,
    ) -> None:
        self._shards = sorted(shards, key=lambda s: s.shard_id)
        self._channel_options = channel_options or []  # keepalive
        self._preference = preference
        self._timeout = rpc_timeout
        self._next_copy = {s.shard_id: 0 for s in self._shards}  # round-robin cursors
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, search_pb2_grpc.ShardStub] = {}

    def stub(self, address: str) -> search_pb2_grpc.ShardStub:
        """Shared channel per shard-node address, created on first use."""
        if address not in self._stubs:
            self._channels[address] = grpc.aio.insecure_channel(address, options=self._channel_options)
            self._stubs[address] = search_pb2_grpc.ShardStub(self._channels[address])
        return self._stubs[address]

    async def close(self) -> None:
        for channel in self._channels.values():
            await channel.close()

    def copy_order(self, shard: ShardTopology, failed: frozenset[str] = frozenset()) -> list[str]:
        """The shard's copies in the order to try them for one query. Copies that
        already failed during this query go last (still tried if nothing else answers)."""
        copies = [shard.primary, *shard.replicas]
        if self._preference is not SearchPreference.PRIMARY:
            start = self._next_copy[shard.shard_id] % len(copies)
            self._next_copy[shard.shard_id] += 1
            copies = copies[start:] + copies[:start]
        return [c for c in copies if c not in failed] + [c for c in copies if c in failed]

    async def search(self, query: str, k: int, timeout: float | None = None) -> SearchResult:
        """Global top-k for `query`, identical to the single-node reference.

        Reruns both phases if a shard's index changed between them or a copy
        failed in phase 2, up to MAX_SEARCH_ATTEMPTS and within `timeout`
        seconds (the client's remaining deadline; None = no overall limit).
        Raises ShardUnavailableError or IndexChangedError when out of attempts.
        """
        if k <= 0 or not query_terms(query):
            return SearchResult([], [])
        deadline = None if timeout is None else time.monotonic() + timeout
        failed: set[str] = set()  # copies that failed in phase 2, tried last on a rerun
        attempt = 1
        while True:
            try:
                phase1 = await asyncio.gather(
                    *(self._stats_from_first_reachable(shard, query, deadline, frozenset(failed))
                      for shard in self._shards)
                )
                return await self._search_phase2(query, k, phase1, deadline)
            except (PhaseTwoError, IndexChangedError) as exc:
                if isinstance(exc, PhaseTwoError):
                    failed.add(exc.address)
                if attempt >= MAX_SEARCH_ATTEMPTS or self._expired(deadline):
                    raise
                attempt += 1
                log.warning("%s; rerunning both phases (attempt %d)", exc, attempt)

    async def search_on_copies(self, query: str, k: int, copies: list[str]) -> SearchResult:
        """Like `search`, but read exactly `copies[shard_id]` for each shard, with no
        failover or retry. Used by the convergence checker to test one replica at a time."""
        if k <= 0 or not query_terms(query):
            return SearchResult([], [])
        phase1 = await asyncio.gather(
            *(self._stats_from_copy(shard.shard_id, address, query, None)
              for shard, address in zip(self._shards, copies))
        )
        return await self._search_phase2(query, k, phase1, None)

    async def _search_phase2(
        self, query: str, k: int, phase1: list[_ShardStats], deadline: float | None
    ) -> SearchResult:
        """Score on the copies chosen in phase 1 with the summed stats, then merge.
        Raises IndexChangedError if any copy's index moved since phase 1."""
        copies = [s.address for s in phase1]
        global_stats = CorpusStats.merge([s.stats for s in phase1])
        per_shard = await asyncio.gather(
            *(
                self._search_copy(shard.shard_id, s.address, query, global_stats, k, deadline)
                for shard, s in zip(self._shards, phase1)
            )
        )
        changed = [
            f"shard {shard.shard_id} copy {s.address} seq {s.index_seq}->{seq}"
            for shard, s, (_, seq) in zip(self._shards, phase1, per_shard)
            if seq != s.index_seq
        ]
        if changed:
            raise IndexChangedError("index changed between search phases: " + ", ".join(changed))
        hits = merge_top_k([hits for hits, _ in per_shard], k)
        log.debug("search q=%r k=%d copies=%s -> %d hits", query, k, copies, len(hits))
        return SearchResult(hits, copies)

    def _rpc_timeout(self, deadline: float | None) -> float:
        """Per-call timeout: the configured one, capped by the query's deadline."""
        if deadline is None:
            return self._timeout
        return max(0.0, min(self._timeout, deadline - time.monotonic()))

    @staticmethod
    def _expired(deadline: float | None) -> bool:
        return deadline is not None and time.monotonic() >= deadline

    async def _stats_from_copy(
        self, shard_id: int, address: str, query: str, deadline: float | None
    ) -> _ShardStats:
        try:
            reply = await self.stub(address).GetStats(
                search_pb2.StatsRequest(query=query), timeout=self._rpc_timeout(deadline)
            )
        except grpc.aio.AioRpcError as exc:
            raise ShardUnavailableError(f"shard {shard_id} copy {address}: {exc.code().name}") from exc
        return _ShardStats(address, stats_from_proto(reply.stats), reply.index_seq)

    async def _stats_from_first_reachable(
        self, shard: ShardTopology, query: str, deadline: float | None, failed: frozenset[str]
    ) -> _ShardStats:
        for address in self.copy_order(shard, failed):
            if self._expired(deadline):
                break
            try:
                return await self._stats_from_copy(shard.shard_id, address, query, deadline)
            except ShardUnavailableError as exc:
                log.warning("%s; trying next copy", exc)
        raise ShardUnavailableError(f"no copy of shard {shard.shard_id} answered")

    async def _search_copy(
        self, shard_id: int, address: str, query: str, global_stats: CorpusStats, k: int,
        deadline: float | None,
    ) -> tuple[list[SearchHit], int]:
        """(local top-k, index_seq the hits were read from)."""
        request = search_pb2.ShardSearchRequest(
            query=query, global_stats=stats_to_proto(global_stats), k=k
        )
        try:
            reply = await self.stub(address).SearchShard(request, timeout=self._rpc_timeout(deadline))
        except grpc.aio.AioRpcError as exc:
            # Switching copies now would mix one copy's stats with another's postings,
            # so the caller reruns both phases instead.
            raise PhaseTwoError(
                f"shard {shard_id} copy {address} failed between search phases: {exc.code().name}", address
            ) from exc
        return hits_from_proto(reply.hits), reply.index_seq
