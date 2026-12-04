#!/usr/bin/env python3
"""End-to-end self-check for the gateway route-metrics service.

Runs against a LIVE server (default http://127.0.0.1:8000) over real HTTP,
including the server-side real /metrics scraper.  Standard library only;
uses prometheus_client's parser when it is importable for extra checks.

Covers the void feature: batch ids in report receipts, group void with
original-attribution deduction, idempotent re-void, whole-group rejection
(unknown / expired / malformed ids), remove+re-add seq isolation, batch
expiry past the 1000-batch retention window (deductions persist), and
concurrent report+roster+void+scrape atomicity (parity invariants).

Usage:
    python3 tests/selfcheck.py [--base-url http://127.0.0.1:8000]

Exit code 0 = every assertion passed.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

try:
    from prometheus_client.parser import text_string_to_metric_families

    HAVE_PARSER = True
except Exception:
    HAVE_PARSER = False

PASS_COUNT = 0
FAILURES: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    global PASS_COUNT
    if condition:
        PASS_COUNT += 1
        print(f"  PASS  {name}")
    else:
        FAILURES.append(f"{name} :: {detail}")
        print(f"  FAIL  {name}  {detail}")


def http_request(method: str, url: str, body=None, raw: bytes | None = None,
                 headers: dict | None = None, timeout: float = 10.0):
    """Return (status_code, json_or_None, text, response_headers)."""
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    data = None
    if raw is not None:
        data = raw
        hdrs.setdefault("Content-Type", "application/json")
    elif body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", errors="replace")
            resp_headers = {k: v for k, v in resp.headers.items()}
            status = resp.status
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", errors="replace")
        resp_headers = {k: v for k, v in (exc.headers or {}).items()}
        status = exc.code
    parsed = None
    if text:
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = None
    return status, parsed, text, resp_headers


class Client:
    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def get(self, path: str):
        return http_request("GET", f"{self.base}{path}")

    def post(self, path: str, body=None, raw=None):
        return http_request("POST", f"{self.base}{path}", body=body, raw=raw)


def parse_metrics(text: str):
    samples = []
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            samples.append((sample.name, dict(sample.labels), sample.value))
    return samples


def find_sample(samples, name, **labels):
    for sname, labs, value in samples:
        if sname == name and all(labs.get(k) == v for k, v in labels.items()):
            return value
    return None


def metric_value(text, name, labels=None):
    """Extract one sample value from an exposition body (regex fallback)."""
    pattern = re.escape(name)
    if labels:
        lbl = ",".join(f'{k}="{v}"' for k, v in labels.items())
        pattern += r"\{" + re.escape(lbl).replace(r"\=", "=") + r"\}\s+(\d+(?:\.\d+)?)"
    else:
        pattern += r"\s+(\d+(?:\.\d+)?)"
    match = re.search(r"^" + pattern + r"\s*$", text, re.MULTILINE)
    return float(match.group(1)) if match else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("BASE_URL", "http://127.0.0.1:8000"))
    args = parser.parse_args()
    cli = Client(args.base_url)
    print(f"== selfcheck against {cli.base} (prom parser: {HAVE_PARSER}) ==")

    # Wait for health.
    healthy = False
    for _ in range(50):
        status, data, _, _ = cli.get("/api/health")
        if status == 200 and data and data.get("ok"):
            healthy = True
            break
        time.sleep(0.2)
    check("GET /api/health 200", healthy)
    if not healthy:
        print("server not reachable; aborting")
        return 2

    status, page, html, _ = cli.get("/")
    check("GET / serves dashboard", status == 200 and "网关路由指标台" in html,
          f"status={status}")
    status, _, js, _ = cli.get("/static/app.js")
    check("GET /static/app.js 200", status == 200 and "scrape" in js, f"status={status}")

    prefix = f"/selfcheck-{os.getpid()}-{int(time.time() * 1000)}"
    A = f"{prefix}/orders"
    B = f"{prefix}/pay"
    C = f"{prefix}/users"
    X = f"{prefix}/unknown"

    # Baseline (server may be fresh; delta-based assertions stay valid).
    _, base_state, _, _ = cli.get("/api/state")
    base_site_req = base_state["site"]["requests"]
    base_site_5 = base_state["site"]["5xx"]
    base_other_req = base_state["other"]["requests"]
    base_other_5 = base_state["other"]["5xx"]
    base_gen = base_state["roster_generation"]

    # ------------------------------------------------------------------ #
    print("\n[1] first roster: [A, B]")
    status, data, _, _ = cli.post("/api/roster", {"paths": [A, B]})
    check("roster submit 200", status == 200 and data.get("ok"), f"status={status} body={data}")
    gen1 = data["roster_generation"]
    check("generation incremented by exactly 1", gen1 == base_gen + 1, f"gen={gen1} base={base_gen}")
    seq_a1 = next(e["seq"] for e in data["roster"] if e["path"] == A)
    seq_b1 = next(e["seq"] for e in data["roster"] if e["path"] == B)
    check("two entries with distinct seqs", seq_a1 != seq_b1 and len(data["roster"]) == 2)

    # ------------------------------------------------------------------ #
    print("\n[2] batch 1 booked under roster gen1")
    b1 = [
        {"path": A, "status": 200},
        {"path": A, "status": 500},
        {"path": B, "status": 503},
        {"path": X, "status": 404},
        {"path": X, "status": 201},
    ]
    status, data, _, _ = cli.post("/api/report", {"events": b1})
    check("batch1 accepted 5", status == 200 and data.get("accepted") == 5, str(data)[:300])
    check("receipt carries integer batch_id",
          isinstance(data.get("batch_id"), int) and data["batch_id"] >= 1,
          str(data.get("batch_id")))
    b1_id = data["batch_id"]
    check("batch1 booked at gen1 (same roster)", data.get("roster_generation") == gen1,
          f"got {data.get('roster_generation')}")
    attr = {(a["path"], a["seq"]): a for a in data["attribution"]}
    check("A attribution delta +2 req / +1 5xx",
          attr.get((A, seq_a1), {}).get("requests") == 2
          and attr.get((A, seq_a1), {}).get("5xx") == 1, str(attr))
    check("B attribution delta +1 / +1",
          attr.get((B, seq_b1), {}).get("requests") == 1
          and attr.get((B, seq_b1), {}).get("5xx") == 1, str(attr))
    check("X -> other delta +2 / 0",
          attr.get(("__other__", 0), {}).get("requests") == 2
          and attr.get(("__other__", 0), {}).get("5xx") == 0, str(attr))

    _, st, _, _ = cli.get("/api/state")
    check("site requests +5", st["site"]["requests"] == base_site_req + 5,
          f"{st['site']['requests']} vs {base_site_req + 5}")
    check("site 5xx +2", st["site"]["5xx"] == base_site_5 + 2,
          f"{st['site']['5xx']} vs {base_site_5 + 2}")
    ra = next(e for e in st["roster"] if e["path"] == A)
    rb = next(e for e in st["roster"] if e["path"] == B)
    check("A series counts 2/1", (ra["requests"], ra["5xx"]) == (2, 1), str(ra))
    check("B series counts 1/1", (rb["requests"], rb["5xx"]) == (1, 1), str(rb))
    check("other counts +2/0",
          (st["other"]["requests"], st["other"]["5xx"]) == (base_other_req + 2, base_other_5))

    # ------------------------------------------------------------------ #
    print("\n[3] batch 2 same roster")
    b2 = [{"path": A, "status": 502}, {"path": B, "status": 200}, {"path": X, "status": 500}]
    status, data, _, _ = cli.post("/api/report", b2)  # bare array accepted
    check("bare-array batch accepted", status == 200 and data.get("accepted") == 3, str(data)[:200])
    check("batch ids increment by 1", data.get("batch_id") == b1_id + 1,
          f"b1={b1_id} b2={data.get('batch_id')}")
    _, st, _, _ = cli.get("/api/state")
    check("void retention defaults to 1000", st["void"]["retention"] == 1000,
          str(st["void"]))
    check("invariant: effective == gross - voided (site/other)",
          st["site"]["effective_requests"]
          == st["site"]["requests"] - st["void"]["voided_requests"]
          and st["site"]["effective_5xx"]
          == st["site"]["5xx"] - st["void"]["voided_5xx"]
          and st["other"]["effective_requests"]
          == st["other"]["requests"] - st["other"]["voided_requests"])
    check("state lists newest batch as unvoided",
          st["batches"][0]["id"] == data["batch_id"]
          and st["batches"][0]["voided"] is False
          and st["batches"][0]["events"] == 3, str(st["batches"][0])[:200])
    ra = next(e for e in st["roster"] if e["path"] == A)
    rb = next(e for e in st["roster"] if e["path"] == B)
    check("A accumulated to 3/2", (ra["requests"], ra["5xx"]) == (3, 2), str(ra))
    check("B accumulated to 2/1", (rb["requests"], rb["5xx"]) == (2, 1), str(rb))
    check("other accumulated to +3/1 vs baseline",
          (st["other"]["requests"], st["other"]["5xx"]) ==
          (base_other_req + 3, base_other_5 + 1), str(st["other"]))
    check("site totals after 8 events: +8/+4",
          (st["site"]["requests"], st["site"]["5xx"]) ==
          (base_site_req + 8, base_site_5 + 4), str(st["site"]))

    # ------------------------------------------------------------------ #
    print("\n[4] roster swap [A, C]: A continues, C starts at zero")
    status, data, _, _ = cli.post("/api/roster", [A, C])
    check("roster swap 200", status == 200 and data.get("ok"), str(data)[:200])
    gen2 = data["roster_generation"]
    check("generation +1", gen2 == gen1 + 1)
    entries = {e["path"]: e for e in data["roster"]}
    check("A keeps SAME seq (counts continue)", entries[A]["seq"] == seq_a1,
          f"{entries[A]['seq']} vs {seq_a1}")
    seq_c1 = entries[C]["seq"]
    check("C gets a brand-new higher seq", seq_c1 > seq_a1 and seq_c1 > seq_b1,
          f"seq_c={seq_c1} a={seq_a1} b={seq_b1}")
    check("C starts at zero", entries[C]["requests"] == 0 and entries[C]["5xx"] == 0,
          str(entries[C]))
    check("B removed from active roster", all(e["path"] != B for e in data["roster"]))
    check("A counts survived swap (3/2)",
          (entries[A]["requests"], entries[A]["5xx"]) == (3, 2), str(entries[A]))

    print("\n[5] batch 3: B now unlisted -> other; C and A booked")
    b3 = [{"path": B, "status": 200}, {"path": C, "status": 500}, {"path": A, "status": 200}]
    status, data, _, _ = cli.post("/api/report", {"events": b3})
    check("batch3 accepted", status == 200 and data["accepted"] == 3, str(data)[:200])
    attr = {(a["path"], a["seq"]): a for a in data["attribution"]}
    check("B (removed) now books to other +1/0",
          attr.get(("__other__", 0), {}).get("requests") == 1
          and attr.get(("__other__", 0), {}).get("5xx") == 0, str(attr))
    check("C new seq gets +1/1",
          attr.get((C, seq_c1), {}).get("requests") == 1
          and attr.get((C, seq_c1), {}).get("5xx") == 1, str(attr))
    check("A continuing seq gets +1/0",
          attr.get((A, seq_a1), {}).get("requests") == 1
          and attr.get((A, seq_a1), {}).get("5xx") == 0, str(attr))
    _, st, _, _ = cli.get("/api/state")
    check("A now 4/2 (continued accumulation)",
          (next(e for e in st["roster"] if e["path"] == A)["requests"],
           next(e for e in st["roster"] if e["path"] == A)["5xx"]) == (4, 2))
    check("C now 1/1",
          (next(e for e in st["roster"] if e["path"] == C)["requests"],
           next(e for e in st["roster"] if e["path"] == C)["5xx"]) == (1, 1))
    check("other cumulative +4/1 vs baseline",
          (st["other"]["requests"], st["other"]["5xx"]) ==
          (base_other_req + 4, base_other_5 + 1), str(st["other"]))
    check("site after 11 events +11/+5",
          (st["site"]["requests"], st["site"]["5xx"]) ==
          (base_site_req + 11, base_site_5 + 5), str(st["site"]))

    # ------------------------------------------------------------------ #
    print("\n[6] clear roster, then re-add A -> distinguishable new sequence")
    status, data, _, _ = cli.post("/api/roster", [])
    check("empty roster accepted", status == 200 and data["roster_size"] == 0, str(data)[:160])
    gen3 = data["roster_generation"]
    status, data, _, _ = cli.post("/api/roster", {"paths": [A]})
    check("re-add A accepted", status == 200 and data.get("ok"), str(data)[:200])
    gen4 = data["roster_generation"]
    seq_a2 = data["roster"][0]["seq"]
    check("re-added A gets NEW seq > old", seq_a2 > seq_a1, f"new={seq_a2} old={seq_a1}")
    check("new A series starts at zero",
          data["roster"][0]["requests"] == 0 and data["roster"][0]["5xx"] == 0)
    _, st, _, _ = cli.get("/api/state")
    old_series = next(s for s in st["ledger"]["series"] if s["seq"] == seq_a1)
    new_series = next(s for s in st["ledger"]["series"] if s["seq"] == seq_a2)
    check("old A seq retained with 4/2 and closed",
          (old_series["requests"], old_series["5xx"], old_series["active"]) == (4, 2, False),
          str(old_series))
    check("new A seq active at 0/0",
          (new_series["requests"], new_series["5xx"], new_series["active"]) == (0, 0, True),
          str(new_series))

    status, data, _, _ = cli.post("/api/report", {"events": [{"path": A, "status": 500}]})
    check("report to re-added A uses new seq",
          data["attribution"][0]["seq"] == seq_a2
          and data["attribution"][0]["5xx"] == 1, str(data["attribution"]))
    _, st, _, _ = cli.get("/api/state")
    new_series = next(s for s in st["ledger"]["series"] if s["seq"] == seq_a2)
    old_series = next(s for s in st["ledger"]["series"] if s["seq"] == seq_a1)
    check("new seq now 1/1; old seq untouched 4/2",
          (new_series["requests"], new_series["5xx"]) == (1, 1)
          and (old_series["requests"], old_series["5xx"]) == (4, 2),
          f"new={new_series} old={old_series}")
    final_site_req = base_site_req + 12
    final_site_5 = base_site_5 + 6
    check("site totals after 12 events +12/+6",
          (st["site"]["requests"], st["site"]["5xx"]) ==
          (final_site_req, final_site_5), str(st["site"]))
    current_gen = st["roster_generation"]

    # ------------------------------------------------------------------ #
    print("\n[7] over-limit / invalid roster -> whole-table rejection")
    too_many = [f"{prefix}/p{i}" for i in range(21)]
    status, data, _, _ = cli.post("/api/roster", {"paths": too_many})
    check("21 paths -> 400", status == 400 and data.get("rejected") is True,
          f"status={status}")
    check("error mentions max 20", "20" in (data.get("error") or ""), data.get("error", ""))
    check("rejection payload carries current roster",
          data.get("current", {}).get("roster_generation") == current_gen
          and [e["path"] for e in data["current"]["roster"]] == [A],
          str(data.get("current", {}).get("roster"))[:200])
    _, st_after, _, _ = cli.get("/api/state")
    check("roster unchanged after over-limit",
          st_after["roster_generation"] == current_gen
          and [e["path"] for e in st_after["roster"]] == [A]
          and st_after["roster"][0]["seq"] == seq_a2)

    for label, bad in [("duplicate", [A, A]), ("non-string", [123]),
                       ("empty-string", [""]), ("wrong-type", "not-a-list")]:
        status, data, _, _ = cli.post("/api/roster", {"paths": bad} if not isinstance(bad, str) else bad)
        check(f"invalid roster rejected: {label}", status == 400 and not data.get("ok"),
              f"status={status} data={str(data)[:160]}")
    _, st_after, _, _ = cli.get("/api/state")
    check("roster still unchanged after invalid submissions",
          st_after["roster_generation"] == current_gen
          and [e["path"] for e in st_after["roster"]] == [A])

    print("\n[8] invalid batch rejected atomically")
    before = cli.get("/api/state")[1]["site"]
    status, data, _, _ = cli.post("/api/report", {"events": [{"path": A, "status": 999}]})
    check("status 999 -> 400", status == 400 and not data.get("ok"), str(data)[:160])
    status, data, _, _ = cli.post("/api/report", {"events": [{"path": A}]})
    check("missing status -> 400", status == 400, str(data)[:160])
    status, data, _, _ = cli.post("/api/report", {"events": [{"path": "x", "status": True}]})
    check("bool status -> 400", status == 400, str(data)[:160])
    after = cli.get("/api/state")[1]["site"]
    check("no counters changed by rejected batches", before == after, f"before={before} after={after}")

    # Malformed JSON body.
    status, data, _, _ = cli.post("/api/report", raw=b"{not json")
    check("malformed JSON -> 400", status == 400, f"status={status}")

    # ------------------------------------------------------------------ #
    print("\n[9] /metrics exposition is a consistent snapshot")
    status, _metrics_json, metrics_text, mheaders = cli.get("/metrics")
    check("/metrics 200", status == 200, f"status={status}")
    check("content type prometheus", "text/plain" in mheaders.get("Content-Type", "")
          and "version=0.0.4" in mheaders.get("Content-Type", ""),
          mheaders.get("Content-Type", ""))
    snap_id = mheaders.get("X-Snapshot-Id")
    check("snapshot headers present", bool(snap_id) and mheaders.get("X-Roster-Generation") == str(current_gen),
          f"{mheaders.get('X-Snapshot-Id')} gen={mheaders.get('X-Roster-Generation')}")

    def value_line(name, labels=None):
        pattern = re.escape(name)
        if labels:
            lbl = ",".join(f'{k}="{v}"' for k, v in labels.items())
            pattern += r"\{" + re.escape(lbl).replace(r"\=", "=") + r"\}\s+(\d+(?:\.\d+)?)"
        else:
            pattern += r"\s+(\d+(?:\.\d+)?)"
        match = re.search(r"^" + pattern + r"\s*$", metrics_text, re.MULTILINE)
        return float(match.group(1)) if match else None

    check("site requests line == state",
          value_line("gateway_site_requests_total") == final_site_req,
          f"line={value_line('gateway_site_requests_total')} expected={final_site_req}")
    check("site 5xx line == state",
          value_line("gateway_site_5xx_total") == final_site_5,
          f"line={value_line('gateway_site_5xx_total')} expected={final_site_5}")
    check("current A new-seq line present with 1",
          value_line("gateway_route_requests_total",
                     {"route": A, "route_seq": str(seq_a2)}) == 1,
          "new A series line missing/wrong")
    check("current A new-seq 5xx line present with 1",
          value_line("gateway_route_5xx_total",
                     {"route": A, "route_seq": str(seq_a2)}) == 1,
          "new A 5xx line missing/wrong")
    other_expected = base_other_req + 4
    check("__other__ seq0 line present",
          value_line("gateway_route_requests_total",
                     {"route": "__other__", "route_seq": "0"}) == other_expected,
          f"other line={value_line('gateway_route_requests_total', {'route': '__other__', 'route_seq': '0'})} expected={other_expected}")
    check("retired A old seq not exported",
          value_line("gateway_route_requests_total",
                     {"route": A, "route_seq": str(seq_a1)}) is None,
          "old seq should not be in current roster export")
    check("retired B/C paths not exported",
          value_line("gateway_route_requests_total", {"route": B, "route_seq": str(seq_b1)}) is None
          and value_line("gateway_route_requests_total", {"route": C, "route_seq": str(seq_c1)}) is None,
          "retired routes must leave the detail export")
    check("roster_generation gauge == current",
          value_line("gateway_roster_generation") == current_gen,
          str(value_line("gateway_roster_generation")))
    check("roster_size gauge == 1", value_line("gateway_roster_size") == 1)
    check("HELP/TYPE headers emitted",
          "# TYPE gateway_site_requests_total counter" in metrics_text
          and "# TYPE gateway_route_requests_total counter" in metrics_text)
    check("effective gauge TYPE lines emitted",
          "# TYPE gateway_site_requests_effective gauge" in metrics_text
          and "# TYPE gateway_site_5xx_effective gauge" in metrics_text
          and "# TYPE gateway_route_requests_effective gauge" in metrics_text
          and "# TYPE gateway_route_5xx_effective gauge" in metrics_text)
    # Quiescent point: state and /metrics describe the same ledger.
    _, stv, _, _ = cli.get("/api/state")
    voided_req = stv["void"]["voided_requests"]
    voided_5 = stv["void"]["voided_5xx"]
    voided_other = stv["other"]["voided_requests"]
    voided_a2 = next(
        s for s in stv["ledger"]["series"] if s["seq"] == seq_a2
    )["voided_requests"]
    check("site effective gauges == counters - voided",
          value_line("gateway_site_requests_effective") == final_site_req - voided_req
          and value_line("gateway_site_5xx_effective") == final_site_5 - voided_5)
    check("route A effective gauge == counter - series voided",
          value_line("gateway_route_requests_effective",
                     {"route": A, "route_seq": str(seq_a2)}) == 1 - voided_a2)
    check("other effective gauge == counter - voided",
          value_line("gateway_route_requests_effective",
                     {"route": "__other__", "route_seq": "0"})
          == other_expected - voided_other)

    if HAVE_PARSER:
        samples = parse_metrics(metrics_text)
        check("prometheus parser: site sample",
              find_sample(samples, "gateway_site_requests_total") == final_site_req)
        check("prometheus parser: A seq label",
              find_sample(samples, "gateway_route_requests_total",
                          route=A, route_seq=str(seq_a2)) == 1)
        gen_sample = find_sample(samples, "gateway_roster_generation")
        check("parser generation matches header", gen_sample == current_gen, str(gen_sample))
    else:
        print("  (prometheus_client not importable; parser checks skipped)")

    # ------------------------------------------------------------------ #
    print("\n[10] one-shot real scrape captures the same snapshot")
    status, data, _, _ = cli.post("/api/scrape/once")
    check("scrape/once HTTP 200", status == 200 and data.get("ok"), str(data)[:200])
    result = data["result"]
    check("scrape result ok & real HTTP 200", result.get("ok") is True
          and result.get("http_status") == 200, result.get("error", ""))
    check("scrape recorded snapshot id", bool(result.get("snapshot_id")))
    parsed = result["parsed"]
    _, state_now, _, _ = cli.get("/api/state")
    check("scraped site counts equal state at quiescent point",
          parsed["site_requests"] == state_now["site"]["requests"]
          and parsed["site_5xx"] == state_now["site"]["5xx"],
          f"scraped={parsed['site_requests']}/{parsed['site_5xx']} state="
          f"{state_now['site']['requests']}/{state_now['site']['5xx']}")
    check("scraped effective counts equal state effective",
          parsed["site_requests_effective"] == state_now["site"]["effective_requests"]
          and parsed["site_5xx_effective"] == state_now["site"]["effective_5xx"],
          f"scraped_eff={parsed['site_requests_effective']}/{parsed['site_5xx_effective']} "
          f"state_eff={state_now['site']['effective_requests']}/{state_now['site']['effective_5xx']}")
    scraped_a = next((r for r in parsed["routes"] if r["route"] == A and r["route_seq"] == seq_a2), None)
    check("scraped roster contains A new seq with paired 5xx",
          scraped_a is not None and scraped_a["requests"] == 1 and scraped_a["5xx"] == 1,
          str(scraped_a))
    check("scrape raw body equals a fresh /metrics shape (parseable)",
          "gateway_site_requests_total" in result.get("raw", ""))

    # ------------------------------------------------------------------ #
    print("\n[11] background scrape start / pause")
    status, data, _, _ = cli.post("/api/scrape/start", {"interval": 0.5})
    check("start returns running", status == 200 and data.get("state") == "running", str(data)[:200])
    deadline = time.time() + 6
    latest_id = None
    while time.time() < deadline:
        _, st, _, _ = cli.get("/api/scrape/status")
        if st.get("latest") and st["latest"]["id"] >= result["id"] + 2:
            latest_id = st["latest"]["id"]
            break
        time.sleep(0.15)
    check("background loop produced fresh scrapes", latest_id is not None, f"latest={latest_id}")

    status, data, _, _ = cli.post("/api/scrape/pause")
    check("pause returns paused", status == 200 and data.get("state") == "paused", str(data)[:200])
    _, st_paused, _, _ = cli.get("/api/scrape/status")
    frozen_id = st_paused["latest"]["id"]
    time.sleep(1.4)  # > 2 intervals; no new scrape may appear after pause
    _, st_after_pause, _, _ = cli.get("/api/scrape/status")
    check("no scrape after pause (snapshot frozen)",
          st_after_pause["state"] == "paused" and st_after_pause["latest"]["id"] == frozen_id,
          f"frozen={frozen_id} now={st_after_pause['latest']['id']} state={st_after_pause['state']}")

    # ------------------------------------------------------------------ #
    print("\n[12] concurrency: reporting + roster swaps while scraping")
    cli.post("/api/scrape/start", {"interval": 0.2})  # resume fast loop
    stop_at = time.time() + 4.0
    errors: list[str] = []
    metric_docs: list[dict] = []
    lock = threading.Lock()
    rng = random.Random(42)
    churn_paths = [A, C, f"{prefix}/dyn1", f"{prefix}/dyn2", X]
    roster_modes = [
        [A],
        [A, C],
        [f"{prefix}/dyn1"],
        [A, f"{prefix}/dyn1", f"{prefix}/dyn2"],
        [C, f"{prefix}/dyn2"],
        [],
    ]

    def reporter():
        while time.time() < stop_at:
            events = []
            for _ in range(rng.randint(1, 5)):
                p = rng.choice(churn_paths)
                s = rng.choice([200, 200, 201, 404, 500, 502, 503])
                events.append({"path": p, "status": s})
            status, data, _, _ = cli.post("/api/report", {"events": events})
            if status != 200 or not data.get("ok"):
                with lock:
                    errors.append(f"report {status}: {str(data)[:120]}")
            time.sleep(0.01)

    def roster_changer():
        i = 0
        while time.time() < stop_at:
            mode = roster_modes[i % len(roster_modes)]
            i += 1
            status, data, _, _ = cli.post("/api/roster", {"paths": mode})
            if status != 200 or not data.get("ok"):
                with lock:
                    errors.append(f"roster {status}: {str(data)[:120]}")
            time.sleep(0.05)

    def metrics_hammer():
        while time.time() < stop_at:
            status, _metrics_json, text, headers = cli.get("/metrics")
            if status != 200:
                with lock:
                    errors.append(f"metrics status {status}")
                continue
            gen_header = headers.get("X-Roster-Generation")
            try:
                if HAVE_PARSER:
                    samples = parse_metrics(text)
                    gen_sample = find_sample(samples, "gateway_roster_generation")
                    with lock:
                        metric_docs.append({"gen_header": gen_header, "gen_sample": gen_sample})
            except Exception as exc:  # parser must never choke on our output
                with lock:
                    errors.append(f"parse: {type(exc).__name__}: {exc}")

    with ThreadPoolExecutor(max_workers=3) as pool:
        futs = [pool.submit(reporter), pool.submit(roster_changer), pool.submit(metrics_hammer)]
        for f in futs:
            f.result()

    cli.post("/api/scrape/pause")
    check("concurrent writers produced no API errors", not errors,
          "; ".join(errors[:5]))
    check("metrics hammer captured many consistent docs", len(metric_docs) > 20,
          f"docs={len(metric_docs)}")
    mismatches = [d for d in metric_docs
                 if d["gen_sample"] is None
                 or float(d["gen_sample"]) != float(d["gen_header"])]
    check("each /metrics doc: header gen == body gen (single snapshot)",
          not mismatches, f"mismatches={len(mismatches)} e.g. {mismatches[:2]}")

    # Inspect every captured scrape record for paired route samples.
    _, st_sc, _, _ = cli.get("/api/scrape/status")
    bad_captures = []
    checked_captures = 0
    for summary in st_sc.get("history", []):
        rid = summary["id"]
        status, data, _, _ = cli.get(f"/api/scrape/results/{rid}")
        if status != 200:
            bad_captures.append(f"result {rid} fetch {status}")
            continue
        result = data["result"]
        if not result.get("ok"):
            continue
        checked_captures += 1
        parsed = result["parsed"]
        if any(r.get("5xx") is None for r in parsed["routes"]):
            bad_captures.append(f"capture {rid} unpaired route samples")
        if parsed.get("roster_generation") is None or result.get("roster_generation_header") is None \
                or int(parsed["roster_generation"]) != int(result["roster_generation_header"]):
            bad_captures.append(f"capture {rid} gen mismatch")
    check("captured scrapes internally consistent", not bad_captures and checked_captures > 0,
          f"checked={checked_captures} bad={bad_captures[:3]}")

    # Quiescent final cross-check.
    status, data, _, _ = cli.post("/api/scrape/once")
    _, st_final, _, _ = cli.get("/api/state")
    rp = data["result"]["parsed"]
    check("final scrape matches final state",
          rp["site_requests"] == st_final["site"]["requests"]
          and rp["site_5xx"] == st_final["site"]["5xx"],
          f"scrape={rp['site_requests']}/{rp['site_5xx']} "
          f"state={st_final['site']['requests']}/{st_final['site']['5xx']}")

    # Leave the scraper paused and report.
    cli.post("/api/scrape/pause")

    # ------------------------------------------------------------------ #
    print("\n[13] void a group: gross counters kept, effective gauges drop")
    status, data, _, _ = cli.post("/api/roster", {"paths": [A, C]})
    check("roster [A, C] for void tests", status == 200 and data.get("ok"), str(data)[:160])
    seq_a_v = next(e["seq"] for e in data["roster"] if e["path"] == A)
    seq_c_v = next(e["seq"] for e in data["roster"] if e["path"] == C)

    _, st0, _, _ = cli.get("/api/state")
    site0, other0, void0 = st0["site"], st0["other"], st0["void"]
    a0 = next(e for e in st0["roster"] if e["path"] == A)
    c0 = next(e for e in st0["roster"] if e["path"] == C)

    # v1: A +2 req/+1 5xx, other +1 req ; v2: C +1 req/+1 5xx
    _, d1, _, _ = cli.post("/api/report", {"events": [
        {"path": A, "status": 500}, {"path": A, "status": 200},
        {"path": X, "status": 404}]})
    v1 = d1["batch_id"]
    _, d2, _, _ = cli.post("/api/report", {"events": [{"path": C, "status": 503}]})
    v2 = d2["batch_id"]
    check("void-test batch ids consecutive", v2 == v1 + 1, f"v1={v1} v2={v2}")

    status, dv, _, _ = cli.post("/api/void", {"batch_ids": [v1, v2]})
    check("void group 200", status == 200 and dv.get("ok"), f"status={status} {str(dv)[:200]}")
    check("voided == [v1, v2]", dv.get("voided") == [v1, v2], str(dv.get("voided")))
    check("already_voided empty on first void", dv.get("already_voided") == [])
    check("deducted 4 requests / 2 5xx",
          dv.get("deducted") == {"requests": 4, "5xx": 2}, str(dv.get("deducted")))
    check("void receipt shows effective site",
          dv["site"]["effective_requests"] == site0["effective_requests"]
          and dv["site"]["effective_5xx"] == site0["effective_5xx"], str(dv["site"]))

    _, st1, _, _ = cli.get("/api/state")
    check("gross site counters UNCHANGED by void (+4 kept)",
          st1["site"]["requests"] == site0["requests"] + 4
          and st1["site"]["5xx"] == site0["5xx"] + 2, str(st1["site"]))
    check("site effective back to pre-booking baseline",
          st1["site"]["effective_requests"] == site0["effective_requests"]
          and st1["site"]["effective_5xx"] == site0["effective_5xx"], str(st1["site"]))
    a1 = next(e for e in st1["roster"] if e["path"] == A)
    c1 = next(e for e in st1["roster"] if e["path"] == C)
    check("A gross kept +2/+1, effective back to baseline",
          (a1["requests"], a1["5xx"]) == (a0["requests"] + 2, a0["5xx"] + 1)
          and (a1["effective_requests"], a1["effective_5xx"])
          == (a0["effective_requests"], a0["effective_5xx"]), str(a1))
    check("C gross kept +1/+1, effective back to baseline",
          (c1["requests"], c1["5xx"]) == (c0["requests"] + 1, c0["5xx"] + 1)
          and (c1["effective_requests"], c1["effective_5xx"])
          == (c0["effective_requests"], c0["effective_5xx"]), str(c1))
    check("other gross kept +1/0, effective back to baseline",
          st1["other"]["requests"] == other0["requests"] + 1
          and st1["other"]["effective_requests"] == other0["effective_requests"],
          str(st1["other"]))
    check("void totals: +2 batches, +4 requests, +2 5xx",
          st1["void"]["voided_batches"] == void0["voided_batches"] + 2
          and st1["void"]["voided_requests"] == void0["voided_requests"] + 4
          and st1["void"]["voided_5xx"] == void0["voided_5xx"] + 2, str(st1["void"]))
    check("batch record marked voided with timestamp",
          next(b for b in st1["batches"] if b["id"] == v1)["voided"] is True
          and next(b for b in st1["batches"] if b["id"] == v1)["voided_at"])

    # Idempotency: re-void deducts nothing further.
    status, dv2, _, _ = cli.post("/api/void", {"batch_ids": [v1]})
    check("re-void 200 (idempotent)", status == 200 and dv2.get("ok"), f"status={status}")
    check("re-void: voided empty, already_voided=[v1]",
          dv2.get("voided") == [] and dv2.get("already_voided") == [v1], str(dv2)[:200])
    check("re-void deducted 0", dv2.get("deducted") == {"requests": 0, "5xx": 0})
    _, st1b, _, _ = cli.get("/api/state")
    check("重复作废只扣一次: effective/void totals unchanged",
          st1b["site"]["effective_requests"] == st1["site"]["effective_requests"]
          and st1b["void"]["voided_requests"] == st1["void"]["voided_requests"]
          and st1b["void"]["voided_batches"] == st1["void"]["voided_batches"])

    # /metrics: counters gross, gauges effective.
    status, _, mtext1, _ = cli.get("/metrics")
    check("counter still gross after void",
          metric_value(mtext1, "gateway_site_requests_total") == site0["requests"] + 4)
    check("site effective gauge dropped",
          metric_value(mtext1, "gateway_site_requests_effective")
          == site0["effective_requests"]
          and metric_value(mtext1, "gateway_site_5xx_effective")
          == site0["effective_5xx"])
    check("route A effective gauge back to baseline",
          metric_value(mtext1, "gateway_route_requests_effective",
                       {"route": A, "route_seq": str(seq_a_v)})
          == a0["effective_requests"])
    check("route C effective 5xx gauge back to baseline",
          metric_value(mtext1, "gateway_route_5xx_effective",
                       {"route": C, "route_seq": str(seq_c_v)})
          == c0["effective_5xx"])
    check("other effective gauge back to baseline",
          metric_value(mtext1, "gateway_route_requests_effective",
                       {"route": "__other__", "route_seq": "0"})
          == other0["effective_requests"])

    # ------------------------------------------------------------------ #
    print("\n[14] void group with unknown ids -> whole-group rejection")
    _, d3, _, _ = cli.post("/api/report", {"events": [{"path": X, "status": 200}]})
    v3 = d3["batch_id"]
    _, stb, _, _ = cli.get("/api/state")
    unknown_id = stb["ledger"]["batches"] + 1000

    status, dr, _, _ = cli.post("/api/void", {"batch_ids": [v3, unknown_id]})
    check("mixed valid+unknown -> 400 rejected", status == 400 and dr.get("rejected") is True,
          f"status={status} {str(dr)[:160]}")
    check("error mentions 未知", "未知" in (dr.get("error") or ""), dr.get("error", ""))
    _, sta, _, _ = cli.get("/api/state")
    check("rejected group deducted nothing",
          sta["site"]["effective_requests"] == stb["site"]["effective_requests"]
          and sta["void"]["voided_batches"] == stb["void"]["voided_batches"])
    check("valid id in rejected group still unvoided",
          next(b for b in sta["batches"] if b["id"] == v3)["voided"] is False)

    for label, body in [("empty list", {"batch_ids": []}),
                        ("non-list field", {"batch_ids": 5}),
                        ("bool id", {"batch_ids": [True]}),
                        ("zero id", {"batch_ids": [0]}),
                        ("non-numeric string", {"batch_ids": ["abc"]}),
                        ("bare non-list body", 7)]:
        status, dd, _, _ = cli.post("/api/void", body)
        check(f"invalid void rejected: {label}", status == 400 and not dd.get("ok"),
              f"status={status} {str(dd)[:120]}")

    status, dd, _, _ = cli.post("/api/void", {"batch_ids": [str(v3)]})
    check("digit-string id accepted", status == 200 and dd.get("voided") == [v3],
          str(dd)[:200])

    _, d4, _, _ = cli.post("/api/report", {"events": [{"path": X, "status": 200}]})
    v4 = d4["batch_id"]
    _, stc, _, _ = cli.get("/api/state")
    status, dd, _, _ = cli.post("/api/void", {"batch_ids": [v4, v4]})
    check("duplicate ids in one group deduct once",
          status == 200 and dd.get("deducted") == {"requests": 1, "5xx": 0}, str(dd)[:200])
    _, std, _, _ = cli.get("/api/state")
    check("duplicate group: voided_requests +1 only",
          std["void"]["voided_requests"] == stc["void"]["voided_requests"] + 1)

    # ------------------------------------------------------------------ #
    print("\n[15] remove+re-add path: old batch void hits old seq only")
    _, d5, _, _ = cli.post("/api/report", {"events": [
        {"path": A, "status": 200}, {"path": A, "status": 500}]})
    v5 = d5["batch_id"]
    check("v5 booked on current A seq", d5["attribution"][0]["seq"] == seq_a_v)
    cli.post("/api/roster", {"paths": [C]})           # remove A
    status, dr2, _, _ = cli.post("/api/roster", {"paths": [A, C]})  # re-add A
    seq_a_new = next(e["seq"] for e in dr2["roster"] if e["path"] == A)
    check("re-added A gets fresh seq", seq_a_new > seq_a_v, f"{seq_a_new} vs {seq_a_v}")
    _, d6, _, _ = cli.post("/api/report", {"events": [{"path": A, "status": 200}]})
    check("new batch uses new seq", d6["attribution"][0]["seq"] == seq_a_new)

    _, stx, _, _ = cli.get("/api/state")
    old0 = next(s for s in stx["ledger"]["series"] if s["seq"] == seq_a_v)
    new0 = next(s for s in stx["ledger"]["series"] if s["seq"] == seq_a_new)
    status, dv5, _, _ = cli.post("/api/void", {"batch_ids": [v5]})
    check("void old-seq batch 200", status == 200 and dv5.get("ok")
          and dv5.get("deducted") == {"requests": 2, "5xx": 1}, str(dv5)[:200])
    _, sty, _, _ = cli.get("/api/state")
    old1 = next(s for s in sty["ledger"]["series"] if s["seq"] == seq_a_v)
    new1 = next(s for s in sty["ledger"]["series"] if s["seq"] == seq_a_new)
    check("old (retired) seq voided +2/+1 along original attribution",
          old1["voided_requests"] == old0["voided_requests"] + 2
          and old1["voided_5xx"] == old0["voided_5xx"] + 1, str(old1))
    check("old seq effective dropped by exactly the batch delta",
          old1["effective_requests"] == old0["effective_requests"] - 2
          and old1["effective_5xx"] == old0["effective_5xx"] - 1)
    check("new seq UNTOUCHED by old batch void",
          new1["voided_requests"] == 0 and new1["voided_5xx"] == 0
          and new1["effective_requests"] == new0["effective_requests"] == 1, str(new1))
    check("site effective dropped by 2/1",
          sty["site"]["effective_requests"] == stx["site"]["effective_requests"] - 2
          and sty["site"]["effective_5xx"] == stx["site"]["effective_5xx"] - 1)

    status, _, mtext2, _ = cli.get("/metrics")
    check("new seq effective gauge exported == 1",
          metric_value(mtext2, "gateway_route_requests_effective",
                       {"route": A, "route_seq": str(seq_a_new)}) == 1)
    check("retired old seq absent from counter export",
          metric_value(mtext2, "gateway_route_requests_total",
                       {"route": A, "route_seq": str(seq_a_v)}) is None)
    check("retired old seq absent from gauge export",
          metric_value(mtext2, "gateway_route_requests_effective",
                       {"route": A, "route_seq": str(seq_a_v)}) is None)

    # ------------------------------------------------------------------ #
    print("\n[16] batch expiry: oldest records evicted, deductions persist")
    _, ste, _, _ = cli.get("/api/state")
    retention = ste["void"]["retention"]
    check("retention is 1000", retention == 1000, str(retention))

    _, d7, _, _ = cli.post("/api/report", {"events": [{"path": X, "status": 500}]})
    v7 = d7["batch_id"]
    status, dv7, _, _ = cli.post("/api/void", {"batch_ids": [v7]})
    check("void v7 (1 req / 1 5xx) before it expires",
          status == 200 and dv7.get("deducted") == {"requests": 1, "5xx": 1}, str(dv7)[:160])
    _, d8, _, _ = cli.post("/api/report", {"events": [{"path": X, "status": 200}]})
    v8 = d8["batch_id"]  # never voided; will also expire

    _, stf, _, _ = cli.get("/api/state")
    voided_req_total = stf["void"]["voided_requests"]
    voided_5xx_total = stf["void"]["voided_5xx"]
    voided_batches_total = stf["void"]["voided_batches"]

    push = retention + 10  # evict v7, v8 and everything older

    def push_one(_idx):
        s, d, _, _ = cli.post("/api/report", {"events": [{"path": X, "status": 200}]})
        return s == 200 and d.get("ok")

    with ThreadPoolExecutor(max_workers=8) as pool:
        push_results = list(pool.map(push_one, range(push)))
    check(f"pushed {push} tiny batches to force eviction", all(push_results))

    _, stg, _, _ = cli.get("/api/state")
    check("retained window pinned at retention limit",
          stg["void"]["retained"] == retention, str(stg["void"]["retained"]))
    check("v7/v8 expired out of the window",
          stg["void"]["oldest_retained_id"] > v8,
          f"oldest={stg['void']['oldest_retained_id']} v8={v8}")
    check("state batch list capped at 50", len(stg["batches"]) <= 50)

    status, de1, _, _ = cli.post("/api/void", {"batch_ids": [v8]})
    check("void expired (never-voided) id -> 400", status == 400 and de1.get("rejected") is True,
          f"status={status}")
    check("error mentions 过期", "过期" in (de1.get("error") or ""), de1.get("error", ""))

    valid_id = stg["void"]["newest_retained_id"]
    status, de2, _, _ = cli.post("/api/void", {"batch_ids": [v7, valid_id]})
    check("mixed expired+valid -> 400 whole group", status == 400 and de2.get("rejected") is True)
    _, sti, _, _ = cli.get("/api/state")
    check("valid id in expired-mixed group NOT deducted",
          sti["void"]["voided_requests"] == stg["void"]["voided_requests"]
          and next(b for b in sti["batches"] if b["id"] == valid_id)["voided"] is False)

    check("批次过期后已扣减继续生效: void totals survive eviction",
          sti["void"]["voided_requests"] == voided_req_total
          and sti["void"]["voided_5xx"] == voided_5xx_total
          and sti["void"]["voided_batches"] == voided_batches_total,
          f"{sti['void']} vs {voided_req_total}/{voided_5xx_total}/{voided_batches_total}")
    check("site effective == gross - voided (deduction persists)",
          sti["site"]["effective_requests"]
          == sti["site"]["requests"] - voided_req_total
          and sti["site"]["effective_5xx"] == sti["site"]["5xx"] - voided_5xx_total)
    status, _, mtext3, _ = cli.get("/metrics")
    check("metrics effective gauge == state effective after expiry",
          metric_value(mtext3, "gateway_site_requests_effective")
          == sti["site"]["effective_requests"]
          and metric_value(mtext3, "gateway_site_5xx_effective")
          == sti["site"]["effective_5xx"])

    # ------------------------------------------------------------------ #
    print("\n[17] concurrency: report + roster + void + scrape hammer")
    # The voider books pairs of 1-event batches on a path that is never on
    # the roster (books to __other__), then voids each pair as one group.
    # Every group therefore deducts exactly 2 requests / 0 5xx atomically,
    # so (gross - effective) parity must stay constant in every snapshot.
    _, _, mtext_par, _ = cli.get("/metrics")
    site_par = int(metric_value(mtext_par, "gateway_site_requests_total")
                   - metric_value(mtext_par, "gateway_site_requests_effective")) % 2
    other_par = int(metric_value(mtext_par, "gateway_route_requests_total",
                                 {"route": "__other__", "route_seq": "0"})
                    - metric_value(mtext_par, "gateway_route_requests_effective",
                                   {"route": "__other__", "route_seq": "0"})) % 2
    five_xx_const = (metric_value(mtext_par, "gateway_site_5xx_total")
                     - metric_value(mtext_par, "gateway_site_5xx_effective"))

    cli.post("/api/scrape/start", {"interval": 0.2})
    stop_at2 = time.time() + 4.0
    errors2: list[str] = []
    docs2: list[tuple] = []
    lock2 = threading.Lock()
    rng2 = random.Random(7)
    V = f"{prefix}/voidpair"
    roster_modes2 = [[A], [A, C], [C], []]  # V is never on the roster

    def reporter2():
        while time.time() < stop_at2:
            events = [
                {"path": rng2.choice([A, C, X]),
                 "status": rng2.choice([200, 200, 500, 503])}
                for _ in range(rng2.randint(1, 4))
            ]
            status, data, _, _ = cli.post("/api/report", {"events": events})
            if status != 200 or not data.get("ok"):
                with lock2:
                    errors2.append(f"report {status}: {str(data)[:120]}")
            time.sleep(0.01)

    def roster_changer2():
        i = 0
        while time.time() < stop_at2:
            status, data, _, _ = cli.post(
                "/api/roster", {"paths": roster_modes2[i % len(roster_modes2)]})
            i += 1
            if status != 200 or not data.get("ok"):
                with lock2:
                    errors2.append(f"roster {status}: {str(data)[:120]}")
            time.sleep(0.05)

    def voider():
        while time.time() < stop_at2:
            s1, r1, _, _ = cli.post("/api/report", {"events": [{"path": V, "status": 200}]})
            s2, r2, _, _ = cli.post("/api/report", {"events": [{"path": V, "status": 200}]})
            if s1 != 200 or s2 != 200:
                with lock2:
                    errors2.append(f"voider report {s1}/{s2}")
                continue
            sv, dvv, _, _ = cli.post(
                "/api/void", {"batch_ids": [r1["batch_id"], r2["batch_id"]]})
            if sv != 200 or not dvv.get("ok") \
                    or dvv.get("deducted", {}).get("requests") != 2:
                with lock2:
                    errors2.append(f"void {sv}: {str(dvv)[:120]}")
            time.sleep(0.02)

    def metrics_hammer2():
        while time.time() < stop_at2:
            status, _j, text, headers = cli.get("/metrics")
            if status != 200:
                with lock2:
                    errors2.append(f"metrics status {status}")
                continue
            try:
                doc = (
                    metric_value(text, "gateway_site_requests_total"),
                    metric_value(text, "gateway_site_requests_effective"),
                    metric_value(text, "gateway_site_5xx_total"),
                    metric_value(text, "gateway_site_5xx_effective"),
                    metric_value(text, "gateway_route_requests_total",
                                 {"route": "__other__", "route_seq": "0"}),
                    metric_value(text, "gateway_route_requests_effective",
                                 {"route": "__other__", "route_seq": "0"}),
                    headers.get("X-Roster-Generation"),
                    metric_value(text, "gateway_roster_generation"),
                )
                with lock2:
                    docs2.append(doc)
            except Exception as exc:
                with lock2:
                    errors2.append(f"parse: {type(exc).__name__}: {exc}")

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(reporter2), pool.submit(roster_changer2),
                pool.submit(voider), pool.submit(metrics_hammer2)]
        for f in futs:
            f.result()
    cli.post("/api/scrape/pause")

    check("void concurrency produced no API errors", not errors2,
          "; ".join(errors2[:5]))
    check("hammer captured many docs", len(docs2) > 20, f"docs={len(docs2)}")
    bad_range = [d for d in docs2
                 if not (0 <= d[1] <= d[0] and 0 <= d[3] <= d[2] and 0 <= d[5] <= d[4])]
    check("every doc: 0 <= effective <= gross", not bad_range, str(bad_range[:2]))
    bad_gen = [d for d in docs2 if d[6] is None or d[7] is None or float(d[6]) != d[7]]
    check("every doc: header gen == body gen", not bad_gen, str(bad_gen[:2]))
    bad_par = [d for d in docs2
               if int(d[0] - d[1]) % 2 != site_par or int(d[4] - d[5]) % 2 != other_par]
    check("group deduction atomic: (gross-effective) parity constant",
          not bad_par, f"bad={len(bad_par)} e.g. {bad_par[:2]}")
    bad_5xx = [d for d in docs2 if (d[2] - d[3]) != five_xx_const]
    check("5xx gross-effective constant (voider deducts 0 5xx)",
          not bad_5xx, f"bad={len(bad_5xx)}")

    # Quiescent final cross-check including effective values.
    status, data, _, _ = cli.post("/api/scrape/once")
    _, stz, _, _ = cli.get("/api/state")
    rp2 = data["result"]["parsed"]
    check("final scrape matches state (gross + effective)",
          rp2["site_requests"] == stz["site"]["requests"]
          and rp2["site_5xx"] == stz["site"]["5xx"]
          and rp2["site_requests_effective"] == stz["site"]["effective_requests"]
          and rp2["site_5xx_effective"] == stz["site"]["effective_5xx"],
          f"scrape={rp2['site_requests']}/{rp2['site_requests_effective']} "
          f"state={stz['site']['requests']}/{stz['site']['effective_requests']}")
    cli.post("/api/scrape/pause")

    print("\n" + "=" * 64)
    print(f"selfcheck result: {PASS_COUNT} passed, {len(FAILURES)} failed "
          f"(parser={HAVE_PARSER})")
    if FAILURES:
        print("FAILURES:")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
