#!/usr/bin/env python3
"""Compatibility check: reads a component's stream the way a typical client does (from a state version, Asc, 100 per
page, receipt events, cursor + at_ledger_state), from gateway-lite and from the public Gateway, up to a common state
version, and compares what the client would get: state version, intent hash, confirmed_at and the component's own
events (name + data). Also compares committed-details and transaction/status for a random sample of the
transactions.

  compare_stream.py <lite url> <component>... [--from N] [--sample K]

  e.g. compare_stream.py http://127.0.0.1:5208 component_tdx_2_1... --from 45000000 --sample 5
"""
import json, sys, time, urllib.request, urllib.error, random

PUBLIC = "https://stokenet.radixdlt.com"


def post(base, path, body):
    r = urllib.request.Request(base + path, data=json.dumps(body).encode(),
                               headers={"content-type": "application/json", "user-agent": "gateway-lite-compare"})
    t = time.time()
    try:
        with urllib.request.urlopen(r, timeout=60) as f:
            return f.status, json.load(f), time.time() - t
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}"), time.time() - t


def stream(base, comp, frm, at):
    out, pages, secs = [], 0, 0.0
    body = {"from_ledger_state": {"state_version": frm}, "at_ledger_state": {"state_version": at}, "order": "Asc",
            "limit_per_page": 100, "event_global_emitters_filter": [comp], "opt_ins": {"receipt_events": True}}
    while True:
        c, r, s = post(base, "/stream/transactions", body)
        pages += 1
        secs += s
        assert c == 200, (base, c, r)
        for it in r["items"]:
            rc = it["receipt"]
            if (rc.get("status") or it.get("transaction_status")) != "CommittedSuccess":
                continue
            evs = [(e["name"], e["data"]) for e in rc.get("events") or []
                   if e["emitter"].get("entity", {}).get("entity_address") == comp]
            out.append((it["state_version"], it.get("intent_hash"), it.get("confirmed_at"), evs))
        if not r.get("next_cursor"):
            return out, pages, secs
        body["cursor"] = r["next_cursor"]
        body["at_ledger_state"] = {"state_version": r["ledger_state"]["state_version"]}


def main():
    args = sys.argv[1:]
    lite = args.pop(0)
    frm = int(args[args.index("--from") + 1]) if "--from" in args else 1
    k = int(args[args.index("--sample") + 1]) if "--sample" in args else 5
    comps = [a for a in args if a.startswith("component_")]
    at = min(post(lite, "/status/gateway-status", {})[1]["ledger_state"]["state_version"],
             post(PUBLIC, "/status/gateway-status", {})[1]["ledger_state"]["state_version"])
    total = {"txs": 0, "events": 0, "diff": 0, "details_ok": 0, "details_diff": 0}
    for comp in comps:
        a, pa, sa = stream(lite, comp, frm, at)
        b, pb, sb = stream(PUBLIC, comp, frm, at)
        same = a == b
        total["txs"] += len(a)
        total["events"] += sum(len(x[3]) for x in a)
        total["diff"] += 0 if same else 1
        print(json.dumps({"component": comp, "at": at, "lite_txs": len(a), "public_txs": len(b), "same": same,
                          "lite_pages": pa, "lite_s": round(sa, 2), "public_pages": pb, "public_s": round(sb, 2)}))
        if not same:
            for x, y in zip(a, b):
                if x != y:
                    print("  first difference:", json.dumps(x)[:800], "|", json.dumps(y)[:800])
                    break
        for sv, ih, _, _ in random.sample(a, min(k, len(a))):
            o = {"receipt_fee_summary": True, "receipt_output": True, "receipt_state_changes": True, "receipt_events": True}
            ca, da, _ = post(lite, "/transaction/committed-details", {"intent_hash": ih, "opt_ins": o})
            cb, db, _ = post(PUBLIC, "/transaction/committed-details", {"intent_hash": ih, "opt_ins": o})
            ta, tb = da.get("transaction", {}), db.get("transaction", {})
            ra, rb = ta.get("receipt", {}), tb.get("receipt", {})
            checks = {
                "fields": all(ta.get(f) == tb.get(f) for f in ("state_version", "epoch", "round", "fee_paid", "confirmed_at",
                                                              "intent_hash", "payload_hash", "transaction_status")),
                "fee_summary": ra.get("fee_summary") == rb.get("fee_summary"),
                "events": ra.get("events") == rb.get("events"),
                "output_hex": [x.get("hex") for x in ra.get("output") or []] == [x.get("hex") for x in rb.get("output") or []],
                "new_global_entities": (ra.get("state_updates") or {}).get("new_global_entities") == (rb.get("state_updates") or {}).get("new_global_entities"),
                "error_message": ra.get("error_message") == rb.get("error_message"),
            }
            sa_, sta, _ = post(lite, "/transaction/status", {"intent_hash": ih})
            sb_, stb, _ = post(PUBLIC, "/transaction/status", {"intent_hash": ih})
            checks["status"] = (sta.get("status"), sta.get("intent_status")) == (stb.get("status"), stb.get("intent_status"))
            ok = ca == cb == 200 and all(checks.values())
            total["details_ok" if ok else "details_diff"] += 1
            if not ok:
                print("  details differ", sv, ih, ca, cb, {c: v for c, v in checks.items() if not v})
    print(json.dumps({"total": total}))


main()
