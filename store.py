"""Thread-safe ledger for the gateway route-metrics demo.

Business semantics (see task statement):

* Gateway alerting only needs site-wide request / 5xx totals.  Route detail is
  a temporary troubleshooting watch-list of at most ``MAX_ROSTER_PATHS`` paths.
* Every batch is booked against the roster that is active when the batch is
  applied.  A batch is applied under one lock acquisition, so all events in the
  same batch are attributed to the same roster generation.
* Every event increments the site totals and exactly one detail bucket:
  - a path present in the active roster -> that roster entry's series;
  - any other path -> the permanent ``__other__`` bucket.
* Roster replacement is a whole-table swap:
  - paths still present reuse their existing series sequence (counts keep
    accumulating);
  - brand-new paths get a fresh monotonic ``route_seq`` starting at zero;
  - a path removed and later re-added also gets a fresh, distinguishable
    sequence (the old series is retained in the ledger history);
  - the ``__other__`` bucket and site totals are never reset.
* Any invalid roster submission (too many paths, duplicates, bad values) is
  rejected atomically: the previous roster and all counters stay untouched.

Void semantics (load-test误报作废):

* Every accepted batch gets a monotonic ``batch_id`` (returned in the report
  receipt).  The operator voids mis-reported batches by submitting a group of
  ids to ``void_batches``.
* The process keeps void details (the original attribution) for at most the
  most recent ``batch_retention`` successful batches (default 1000).  Older
  batches are *expired*: their ids are forgotten.
* A void group is validated and applied under one lock acquisition:
  - any expired or unknown id -> the WHOLE group is rejected, nothing is
    deducted;
  - otherwise every not-yet-voided batch in the group is deducted at the same
    instant (整组扣减同时生效);
  - re-voiding an already voided batch is an idempotent no-op (只扣一次).
* Deductions reuse the batch's original attribution: site totals, the exact
  ``(path, seq)`` series booked at ingestion time, and the ``__other__``
  bucket.  If a path was removed and re-added since, the old batch deducts
  from the OLD (retired) series only; the new sequence is untouched.
* Gross counters (what /metrics exports as ``*_total``) are never decremented;
  voids accumulate in separate void-ledgers and the *effective* values
  (gross - voided) are exported as gauges.  Once deducted, an amount stays
  deducted even after the batch record itself expires.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

MAX_ROSTER_PATHS = 20
MAX_PATH_LENGTH = 2048
MAX_BATCH_EVENTS = 10000

# Void bookkeeping: only the most recent N successful batches keep their
# attribution (and thus stay voidable).  Older batches are expired.
DEFAULT_BATCH_RETENTION = 1000
MAX_VOID_IDS = 10000
# How many batch records the /api/state payload embeds for the dashboard.
STATE_BATCH_LIST_LIMIT = 50

OTHER_ROUTE = "__other__"
OTHER_SEQ = 0


class RosterError(ValueError):
    """Roster submission rejected; state must remain unchanged."""


class BatchError(ValueError):
    """Batch submission rejected; state must remain unchanged."""


class VoidError(ValueError):
    """Void group rejected (expired/unknown/invalid ids); nothing deducted."""


def is_5xx(status: int) -> bool:
    return 500 <= status <= 599


@dataclass
class Series:
    """One distinguishable route series.

    A series identity is ``(path, seq)``.  Reusing the same ``seq`` across
    roster swaps means "the same watched route, counts continue"; a new ``seq``
    means a new watch epoch (first sight or re-add after removal).

    ``requests`` / ``five_xx`` are gross received counts (never decremented);
    ``voided_*`` accumulate deductions from voided batches.  The *effective*
    count exported as a gauge is ``requests - voided_requests``.
    """

    path: str
    seq: int
    born_generation: int
    requests: int = 0
    five_xx: int = 0
    voided_requests: int = 0
    voided_5xx: int = 0
    active: bool = True
    closed_generation: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "seq": self.seq,
            "requests": self.requests,
            "5xx": self.five_xx,
            "voided_requests": self.voided_requests,
            "voided_5xx": self.voided_5xx,
            "effective_requests": self.requests - self.voided_requests,
            "effective_5xx": self.five_xx - self.voided_5xx,
            "active": self.active,
            "born_generation": self.born_generation,
            "closed_generation": self.closed_generation,
        }


@dataclass
class BatchRecord:
    """Void details of one accepted batch (kept for the retention window)."""

    batch_id: int
    booked_at: str
    generation: int
    events: int
    # Original per-bucket deltas: [{"bucket", "path", "seq", "requests", "5xx"}]
    attribution: list[dict[str, Any]] = field(default_factory=list)
    voided: bool = False
    voided_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.batch_id,
            "booked_at": self.booked_at,
            "generation": self.generation,
            "events": self.events,
            "voided": self.voided,
            "voided_at": self.voided_at,
            "attribution": self.attribution,
        }


@dataclass(frozen=True)
class RoutePoint:
    path: str
    seq: int
    requests: int
    five_xx: int
    effective_requests: int
    effective_5xx: int


@dataclass(frozen=True)
class Snapshot:
    """A single point-in-time copy of roster + counters.

    The Prometheus renderer builds one exposition document from exactly one
    snapshot, which is what makes "one scrape = one time point" true.  Gross
    counters and void deductions are copied under the same lock, so the
    ``*_effective`` gauges in one document are always consistent with the
    ``*_total`` counters next to them.
    """

    snapshot_id: str
    captured_ts: float
    captured_at: str
    generation: int
    roster: tuple[tuple[str, int], ...]
    site_requests: int
    site_5xx: int
    site_effective_requests: int
    site_effective_5xx: int
    other_requests: int
    other_5xx: int
    other_effective_requests: int
    other_effective_5xx: int
    routes: tuple[RoutePoint, ...]


class MetricsStore:
    def __init__(self, batch_retention: int = DEFAULT_BATCH_RETENTION) -> None:
        if batch_retention < 1:
            raise ValueError("batch_retention must be >= 1")
        self._lock = threading.RLock()
        self._site_requests = 0
        self._site_5xx = 0
        self._other_requests = 0
        self._other_5xx = 0
        # Void accumulators: gross counters never decrease; deductions live
        # here and are subtracted to compute the *_effective gauges.  They are
        # never rolled back, so a deduction survives batch-record expiry.
        self._void_site_requests = 0
        self._void_site_5xx = 0
        self._void_other_requests = 0
        self._void_other_5xx = 0
        self._voided_batches = 0
        self._seq_counter = 0          # monotonic route-sequence allocator
        self._generation = 0           # roster swap generation
        self._snapshot_counter = 0
        self._batches = 0              # == highest issued batch id
        self._events = 0
        self._batch_retention = batch_retention
        self._batch_records: OrderedDict[int, BatchRecord] = OrderedDict()
        self._series: dict[int, Series] = {}       # seq -> full history
        self._active_by_path: dict[str, Series] = {}
        self._roster: list[tuple[str, int]] = []   # ordered (path, seq)

    # ------------------------------------------------------------------ #
    # Validation (pure, no mutation)
    # ------------------------------------------------------------------ #

    @staticmethod
    def validate_paths(paths: Any) -> list[str]:
        if not isinstance(paths, list):
            raise RosterError(
                "名单必须是路径数组，例如 [\"/api/orders\", \"/api/pay\"]"
            )
        if len(paths) > MAX_ROSTER_PATHS:
            raise RosterError(
                f"明细名单最多 {MAX_ROSTER_PATHS} 条路径，本次提交 {len(paths)} 条；"
                "超限换表整份拒绝，原名单与计数保持不变"
            )
        cleaned: list[str] = []
        seen: set[str] = set()
        for index, path in enumerate(paths, start=1):
            if not isinstance(path, str):
                raise RosterError(f"第 {index} 条路径不是字符串: {path!r}")
            if path == "":
                raise RosterError(f"第 {index} 条路径为空字符串")
            if len(path) > MAX_PATH_LENGTH:
                raise RosterError(
                    f"第 {index} 条路径长度超过 {MAX_PATH_LENGTH} 字符"
                )
            if path in seen:
                raise RosterError(
                    f"名单中存在重复路径 {path!r}；重复名单整份拒绝"
                )
            seen.add(path)
            cleaned.append(path)
        return cleaned

    @staticmethod
    def validate_events(events: Any) -> list[dict[str, Any]]:
        if isinstance(events, dict):
            # Convenience: a single event object.
            events = [events]
        if not isinstance(events, list):
            raise BatchError(
                "上报内容必须是事件数组，例如 "
                '[{"path":"/api/orders","status":200}]'
            )
        if len(events) == 0:
            raise BatchError("批次不能为空")
        if len(events) > MAX_BATCH_EVENTS:
            raise BatchError(
                f"单批最多 {MAX_BATCH_EVENTS} 条事件，本次 {len(events)} 条"
            )
        normalized: list[dict[str, Any]] = []
        for index, event in enumerate(events, start=1):
            if not isinstance(event, dict):
                raise BatchError(f"第 {index} 笔事件不是 JSON 对象")
            path = event.get("path")
            status = event.get("status")
            if not isinstance(path, str) or path == "":
                raise BatchError(f"第 {index} 笔事件缺少有效的 path 字符串")
            if len(path) > MAX_PATH_LENGTH:
                raise BatchError(f"第 {index} 笔事件的 path 过长")
            # bool is a subclass of int in Python; reject it explicitly.
            if isinstance(status, bool) or not isinstance(status, int):
                raise BatchError(
                    f"第 {index} 笔事件的 status 必须是 HTTP 状态码整数"
                )
            if not 100 <= status <= 599:
                raise BatchError(
                    f"第 {index} 笔事件 status={status} 不在 HTTP 状态码 "
                    "100..599 范围内"
                )
            normalized.append({"path": path, "status": status})
        return normalized

    @staticmethod
    def validate_void_ids(raw: Any) -> list[int]:
        """Normalize a void-group submission to a deduped list of batch ids."""
        if not isinstance(raw, list):
            raise VoidError(
                '作废请求必须是批次号数组，例如 {"batch_ids":[12,13]}'
            )
        if not raw:
            raise VoidError("批次号数组不能为空")
        if len(raw) > MAX_VOID_IDS:
            raise VoidError(f"单次最多提交 {MAX_VOID_IDS} 个批次号")
        ids: list[int] = []
        seen: set[int] = set()
        for index, item in enumerate(raw, start=1):
            if isinstance(item, bool):
                raise VoidError(f"第 {index} 个批次号非法: {item!r}")
            if isinstance(item, int):
                batch_id = item
            elif isinstance(item, str) and item.isdigit():
                batch_id = int(item)
            else:
                raise VoidError(f"第 {index} 个批次号不是正整数: {item!r}")
            if batch_id < 1:
                raise VoidError(f"第 {index} 个批次号必须 ≥ 1: {batch_id}")
            if batch_id not in seen:
                seen.add(batch_id)
                ids.append(batch_id)
        return ids

    # ------------------------------------------------------------------ #
    # Mutations
    # ------------------------------------------------------------------ #

    def apply_batch(self, raw_events: Any) -> dict[str, Any]:
        # Full validation first, so a bad batch never partially books.
        events = self.validate_events(raw_events)
        with self._lock:
            generation = self._generation
            roster_seq = dict(self._roster)  # one roster for the whole batch
            touched: dict[tuple[str, int], dict[str, int]] = {}

            for event in events:
                path = event["path"]
                status = event["status"]
                status_5xx = is_5xx(status)

                # Site-wide totals: every event, no exceptions.
                self._site_requests += 1
                if status_5xx:
                    self._site_5xx += 1

                seq = roster_seq.get(path)
                if seq is None:
                    # Not on this batch's roster -> permanent "other" bucket.
                    self._other_requests += 1
                    if status_5xx:
                        self._other_5xx += 1
                    key = (OTHER_ROUTE, OTHER_SEQ)
                else:
                    series = self._series[seq]
                    series.requests += 1
                    if status_5xx:
                        series.five_xx += 1
                    key = (path, seq)

                bucket = touched.setdefault(
                    key, {"requests": 0, "5xx": 0}
                )
                bucket["requests"] += 1
                if status_5xx:
                    bucket["5xx"] += 1

            self._batches += 1
            self._events += len(events)
            batch_id = self._batches

            attribution = [
                {
                    "bucket": "other" if path == OTHER_ROUTE else "route",
                    "path": path,
                    "seq": seq,
                    "requests": delta["requests"],
                    "5xx": delta["5xx"],
                }
                for (path, seq), delta in sorted(
                    touched.items(), key=lambda item: (item[0][1], item[0][0])
                )
            ]
            # Keep the void details (original attribution) for the retention
            # window; evict the oldest record beyond the limit.  An evicted
            # batch can no longer be voided, but any deduction it already
            # contributed stays in the void accumulators (继续生效).
            self._batch_records[batch_id] = BatchRecord(
                batch_id=batch_id,
                booked_at=datetime.now(timezone.utc).isoformat(),
                generation=generation,
                events=len(events),
                attribution=[dict(entry) for entry in attribution],
            )
            while len(self._batch_records) > self._batch_retention:
                self._batch_records.popitem(last=False)
            return {
                "batch_id": batch_id,
                "accepted": len(events),
                "roster_generation": generation,
                "roster": [{"path": p, "seq": s} for p, s in self._roster],
                "attribution": attribution,
                "site": {
                    "requests": self._site_requests,
                    "5xx": self._site_5xx,
                },
            }

    def void_batches(self, raw_ids: Any) -> dict[str, Any]:
        """Void a group of batches: deduct their original attribution once.

        The whole group is validated and applied under one lock acquisition,
        so a concurrent /metrics snapshot sees either all of the group's
        deductions or none of them (整组扣减同时生效).
        """
        ids = self.validate_void_ids(raw_ids)
        with self._lock:
            missing = [bid for bid in ids if bid not in self._batch_records]
            if missing:
                # Whole-group rejection: nothing is deducted at all.
                expired = [b for b in missing if 1 <= b <= self._batches]
                unknown = [b for b in missing if b not in expired]
                if self._batch_records:
                    window = (
                        f"当前可作废窗口 #{next(iter(self._batch_records))}"
                        f" ~ #{next(reversed(self._batch_records))}"
                    )
                else:
                    window = "当前没有留存任何可作废批次"
                parts = []
                if expired:
                    parts.append(
                        f"批次号 {expired} 已过期（本进程仅保留最近 "
                        f"{self._batch_retention} 个成功批次的作废明细；{window}）"
                    )
                if unknown:
                    parts.append(
                        f"批次号 {unknown} 未知（本进程成功入账的最大批次号为 "
                        f"#{self._batches}）"
                    )
                raise VoidError("；".join(parts) + "。整组拒绝：本组未扣减任何计数")

            newly: list[int] = []
            already: list[int] = []
            deducted_requests = 0
            deducted_5xx = 0
            now_iso = datetime.now(timezone.utc).isoformat()
            for batch_id in ids:
                record = self._batch_records[batch_id]
                if record.voided:
                    # Idempotent: a batch is only ever deducted once.
                    already.append(batch_id)
                    continue
                record.voided = True
                record.voided_at = now_iso
                self._voided_batches += 1
                newly.append(batch_id)
                # Deduct along the ORIGINAL attribution: a retired series
                # keeps its own void ledger, so re-added paths (new seq) are
                # never touched by old batches.
                for entry in record.attribution:
                    req = entry["requests"]
                    fx = entry["5xx"]
                    deducted_requests += req
                    deducted_5xx += fx
                    self._void_site_requests += req
                    self._void_site_5xx += fx
                    if entry["bucket"] == "other":
                        self._void_other_requests += req
                        self._void_other_5xx += fx
                    else:
                        series = self._series[entry["seq"]]
                        series.voided_requests += req
                        series.voided_5xx += fx
            return {
                "voided": newly,
                "already_voided": already,
                "deducted": {
                    "requests": deducted_requests,
                    "5xx": deducted_5xx,
                },
                "site": {
                    "requests": self._site_requests,
                    "5xx": self._site_5xx,
                    "effective_requests": (
                        self._site_requests - self._void_site_requests
                    ),
                    "effective_5xx": self._site_5xx - self._void_site_5xx,
                },
                "voided_totals": {
                    "batches": self._voided_batches,
                    "requests": self._void_site_requests,
                    "5xx": self._void_site_5xx,
                },
            }

    def set_roster(self, raw_paths: Any) -> dict[str, Any]:
        # Validation outside the lock; nothing is mutated unless valid.
        paths = self.validate_paths(raw_paths)
        with self._lock:
            new_generation = self._generation + 1
            new_roster: list[tuple[str, int]] = []

            for path in paths:
                continuing = self._active_by_path.get(path)
                if continuing is not None:
                    # Still on the list -> same series, counts keep accumulating.
                    new_roster.append((path, continuing.seq))
                else:
                    # New path, or removed-then-readded -> distinguishable new seq.
                    self._seq_counter += 1
                    seq = self._seq_counter
                    series = Series(
                        path=path,
                        seq=seq,
                        born_generation=new_generation,
                    )
                    self._series[seq] = series
                    self._active_by_path[path] = series
                    new_roster.append((path, seq))

            new_path_set = set(paths)
            for path, series in list(self._active_by_path.items()):
                if path not in new_path_set:
                    series.active = False
                    series.closed_generation = new_generation
                    del self._active_by_path[path]

            self._roster = new_roster
            self._generation = new_generation
            return self._state_locked()

    # ------------------------------------------------------------------ #
    # Reads
    # ------------------------------------------------------------------ #

    def snapshot(self) -> Snapshot:
        """Copy roster + counters + void deductions at one instant (/metrics)."""
        with self._lock:
            self._snapshot_counter += 1
            snapshot_id = f"snap-{self._snapshot_counter}"
            captured_ts = time.time()
            route_points = []
            for path, seq in self._roster:
                series = self._series[seq]
                route_points.append(
                    RoutePoint(
                        path=path,
                        seq=seq,
                        requests=series.requests,
                        five_xx=series.five_xx,
                        effective_requests=(
                            series.requests - series.voided_requests
                        ),
                        effective_5xx=series.five_xx - series.voided_5xx,
                    )
                )
            return Snapshot(
                snapshot_id=snapshot_id,
                captured_ts=captured_ts,
                captured_at=datetime.fromtimestamp(
                    captured_ts, tz=timezone.utc
                ).isoformat(),
                generation=self._generation,
                roster=tuple(self._roster),
                site_requests=self._site_requests,
                site_5xx=self._site_5xx,
                site_effective_requests=(
                    self._site_requests - self._void_site_requests
                ),
                site_effective_5xx=self._site_5xx - self._void_site_5xx,
                other_requests=self._other_requests,
                other_5xx=self._other_5xx,
                other_effective_requests=(
                    self._other_requests - self._void_other_requests
                ),
                other_effective_5xx=self._other_5xx - self._void_other_5xx,
                routes=tuple(route_points),
            )

    def state(self) -> dict[str, Any]:
        with self._lock:
            return self._state_locked()

    def _state_locked(self) -> dict[str, Any]:
        roster = []
        for path, seq in self._roster:
            series = self._series[seq]
            roster.append(
                {
                    "path": path,
                    "seq": seq,
                    "requests": series.requests,
                    "5xx": series.five_xx,
                    "voided_requests": series.voided_requests,
                    "voided_5xx": series.voided_5xx,
                    "effective_requests": (
                        series.requests - series.voided_requests
                    ),
                    "effective_5xx": series.five_xx - series.voided_5xx,
                    "born_generation": series.born_generation,
                }
            )
        retained_ids = list(self._batch_records)
        return {
            "ok": True,
            "server_time": datetime.now(timezone.utc).isoformat(),
            "max_roster_paths": MAX_ROSTER_PATHS,
            "roster_generation": self._generation,
            "roster_size": len(self._roster),
            "roster": roster,
            "other": {
                "path": OTHER_ROUTE,
                "seq": OTHER_SEQ,
                "requests": self._other_requests,
                "5xx": self._other_5xx,
                "voided_requests": self._void_other_requests,
                "voided_5xx": self._void_other_5xx,
                "effective_requests": (
                    self._other_requests - self._void_other_requests
                ),
                "effective_5xx": self._other_5xx - self._void_other_5xx,
            },
            "site": {
                "requests": self._site_requests,
                "5xx": self._site_5xx,
                "effective_requests": (
                    self._site_requests - self._void_site_requests
                ),
                "effective_5xx": self._site_5xx - self._void_site_5xx,
            },
            "void": {
                "retention": self._batch_retention,
                "retained": len(retained_ids),
                "oldest_retained_id": retained_ids[0] if retained_ids else None,
                "newest_retained_id": retained_ids[-1] if retained_ids else None,
                "voided_batches": self._voided_batches,
                "voided_requests": self._void_site_requests,
                "voided_5xx": self._void_site_5xx,
            },
            # Newest first, capped: the full retention window can be 1000
            # records, the dashboard only renders the recent tail.
            "batches": [
                record.to_dict()
                for record in list(self._batch_records.values())[
                    -STATE_BATCH_LIST_LIMIT:
                ][::-1]
            ],
            "ledger": {
                "batches": self._batches,
                "events": self._events,
                "series": [
                    self._series[seq].to_dict()
                    for seq in sorted(self._series)
                ],
            },
        }
