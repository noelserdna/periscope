#!/usr/bin/env python3
"""Compares two periscope instances that index the same components from the same node:

  pages  — every stream page, byte for byte, for each component × filter × opt-ins × order × page size, pinned at the
           lower of the two indexed tips;
  bench  — latency of the endpoints on kept-alive connections (p50 / p90 / max, ms);
  mem    — VmRSS / RssAnon / VmHWM of two PIDs, sampled every N seconds into a JSON-lines file.

  compare_versions.py pages A_PORT B_PORT config.json
  compare_versions.py bench PORT config.json [label]
  compare_versions.py mem PID_A PID_B OUT.jsonl SECONDS
"""
import http.client, itertools, json, statistics, sys, time


def call(c, path, body):
    c.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
    r = c.getresponse()
    return r.status, r.read()


def pages(a, b, cfg):
    ca, cb = http.client.HTTPConnection("127.0.0.1", a, timeout=60), http.client.HTTPConnection("127.0.0.1", b, timeout=60)
    # strictly below both tips: at the tip itself `ledger_state` is the full ledger state, below it only the version,
    # so an instance that is one batch ahead would differ in `ledger_state` only
    tip = min(json.loads(call(c, "/status/gateway-status", {})[1])["ledger_state"]["state_version"] for c in (ca, cb)) - 1
    comps = [c if isinstance(c, str) else c["address"] for c in cfg["components"]]
    opts = [{}, {"receipt_events": True}, {"receipt_events": True, "raw_hex": True}, {"receipt_fee_summary": True},
            {"receipt_events": True, "raw_hex": True, "receipt_fee_summary": True}]
    n = same = items = 0
    bytes_total = 0
    diffs = []
    for comp, kind, opt, order, limit in itertools.product(comps, ["event_global_emitters_filter", "affected_global_entities_filter"],
                                                          opts, ["Asc", "Desc"], [100, 7]):
        q = {kind: [comp], "opt_ins": opt, "order": order, "limit_per_page": limit, "at_ledger_state": {"state_version": tip}}
        while True:
            sa, pa = call(ca, "/stream/transactions", q)
            sb, pb = call(cb, "/stream/transactions", q)
            n += 1
            bytes_total += len(pa)
            if sa == sb and pa == pb:
                same += 1
            else:
                diffs.append({"q": q, "codes": [sa, sb], "len": [len(pa), len(pb)]})
            v = json.loads(pa)
            items += len(v.get("items", []))
            if not v.get("next_cursor"):
                break
            q = dict(q, cursor=v["next_cursor"])
    # the live view (no at_ledger_state), only if both tips are equal
    print(json.dumps({"pinned_at": tip, "pages": n, "identical": same, "items_served": items, "bytes": bytes_total, "diffs": diffs[:5]}))


def bench(port, cfg, label):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    oath = [x["address"] for x in cfg["components"] if "Oath" in x.get("name", "")]
    rl = oath[0] if oath else cfg["components"][0]["address"]
    st, body = call(c, "/stream/transactions", {"affected_global_entities_filter": [rl], "order": "Desc", "limit_per_page": 100})
    items = json.loads(body)["items"]
    intent = items[0]["intent_hash"]
    tip = json.loads(call(c, "/status/gateway-status", {})[1])["ledger_state"]["state_version"]
    cases = [
        ("/status/gateway-status", {}, 200),
        ("/lite/health", {}, 100),
        ("/stream/transactions", {"affected_global_entities_filter": [rl], "from_ledger_state": {"state_version": tip + 1}, "order": "Asc", "limit_per_page": 100}, 200),
        ("/stream/transactions", {"affected_global_entities_filter": [rl], "order": "Desc", "limit_per_page": 100, "opt_ins": {"receipt_events": True}}, 50),
        ("/stream/transactions", {"affected_global_entities_filter": [rl], "order": "Desc", "limit_per_page": 100, "opt_ins": {"receipt_events": True, "raw_hex": True}}, 50),
        ("/stream/transactions", {"affected_global_entities_filter": [rl], "order": "Asc", "limit_per_page": 100, "opt_ins": {"receipt_events": True, "raw_hex": True, "receipt_fee_summary": True}}, 50),
        ("/transaction/status", {"intent_hash": intent}, 30),
        ("/transaction/committed-details", {"intent_hash": intent, "opt_ins": {"receipt_events": True, "receipt_output": True, "receipt_fee_summary": True, "receipt_state_changes": True}}, 30),
        ("/state/entity/details", {"addresses": [rl]}, 20),
    ]
    for path, body, n in cases:
        ts = []
        size = code = None
        for _ in range(n):
            t = time.perf_counter()
            code, d = call(c, path, body)
            ts.append((time.perf_counter() - t) * 1000)
            size = len(d)
        ts.sort()
        name = path + (" " + ",".join(k for k, v in body.get("opt_ins", {}).items() if v) if "opt_ins" in body else "") + (" tip(empty)" if "from_ledger_state" in body else "") + (" " + body.get("order", "") if path == "/stream/transactions" else "")
        print(json.dumps({"label": label, "case": name, "code": code, "bytes": size, "n": n, "p50": round(statistics.median(ts), 3),
                          "p90": round(ts[int(len(ts) * 0.9)], 3), "max": round(ts[-1], 3)}))


def mem(pa, pb, out, secs):
    def read(pid):
        d = {}
        for l in open(f"/proc/{pid}/status"):
            k, _, v = l.partition(":")
            if k in ("VmRSS", "RssAnon", "VmHWM", "Threads"):
                d[k] = int(v.split()[0])
        return d
    with open(out, "a") as f:
        while True:
            try:
                f.write(json.dumps({"t": int(time.time()), "a": read(pa), "b": read(pb)}) + "\n")
                f.flush()
            except FileNotFoundError:
                return
            time.sleep(secs)


if __name__ == "__main__":
    m = sys.argv[1]
    if m == "pages":
        pages(int(sys.argv[2]), int(sys.argv[3]), json.load(open(sys.argv[4])))
    elif m == "bench":
        bench(int(sys.argv[2]), json.load(open(sys.argv[3])), sys.argv[4] if len(sys.argv) > 4 else str(sys.argv[2]))
    elif m == "mem":
        mem(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], int(sys.argv[5]))
