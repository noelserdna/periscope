#!/usr/bin/env python3
"""Records a test fixture for periscope: a slice of the Stokenet ledger from a node's Core API, the Engine State
API answers the indexer needs for it, and the public Gateway's stream for the same components and range.

It runs periscope against a recording proxy (127.0.0.1, a free port) with `stop_at_state_version`, so that exactly the
requests the indexer makes are recorded, then asks the public Gateway. Everything recorded is public Stokenet data.

  record_fixtures.py --bin target/release/periscope --core http://127.0.0.1:23333/core \
      --engine http://127.0.0.1:23336/engine-state --from 47115400 --to 47118400 --lookback 300 \
      --component component_tdx_2_1... [--component ...] --out tests/fixtures/oath.json.gz

Read-only for the node: a few stream batches and some Engine State reads.
"""
import argparse, json, os, subprocess, sys, tempfile, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PUBLIC = "https://stokenet.radixdlt.com"


def trim(t):
    """Keeps only what periscope reads from a Core API stream transaction (smaller fixtures)."""
    sid = t["resultant_state_identifiers"]
    t["resultant_state_identifiers"] = {"state_version": sid["state_version"]}
    r = t.get("receipt", {})
    if t["ledger_transaction"]["type"] == "RoundUpdate":
        keep = {"status": r.get("status")}
        if r.get("next_epoch") is not None:
            keep["next_epoch"] = {"epoch": r["next_epoch"].get("epoch")}
        t["receipt"] = keep
        return t
    for k in ["costing_parameters", "fee_source", "fee_destination"]:
        r.pop(k, None)
    su = r.get("state_updates", {})
    for k in ["created_substates", "updated_substates", "deleted_substates"]:
        su[k] = [{"substate_id": {"entity_type": x["substate_id"].get("entity_type"), "entity_address": x["substate_id"].get("entity_address")}}
                 for x in su.get(k, [])]
    for k in list(su):
        if k not in ["created_substates", "updated_substates", "deleted_substates", "new_global_entities"]:
            su.pop(k)
    return t


def canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))


def post(url, body, timeout=60):
    rq = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json",
                                                                             "User-Agent": "radix-inferencia-research"})
    try:
        with urllib.request.urlopen(rq, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--core", required=True)
    ap.add_argument("--engine", required=True)
    ap.add_argument("--from", dest="frm", type=int, required=True)
    ap.add_argument("--to", type=int, required=True)
    ap.add_argument("--lookback", type=int, default=300)
    ap.add_argument("--component", action="append", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--public", default=PUBLIC)
    a = ap.parse_args()

    txs, engine, lock = {}, {}, threading.Lock()

    class H(BaseHTTPRequestHandler):
        def log_message(self, *x):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            if self.path.startswith("/core"):
                up = a.core + self.path[len("/core"):]
            else:
                up = a.engine + self.path[len("/engine-state"):]
            code, resp = post(up, body)
            with lock:
                if self.path == "/core/stream/transactions" and code == 200:
                    for t in resp.get("transactions", []):
                        sv = t["resultant_state_identifiers"]["state_version"]
                        if sv <= a.to:
                            txs[sv] = t
                    resp["transactions"] = [t for t in resp.get("transactions", []) if t["resultant_state_identifiers"]["state_version"] <= a.to]
                elif self.path.startswith("/engine-state"):
                    engine[self.path + " " + canon(body)] = [code, resp]
            out = json.dumps(resp).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    d = tempfile.mkdtemp(prefix="gl-record-")
    cfg = {"core_api": f"http://127.0.0.1:{port}/core", "engine_state_api": f"http://127.0.0.1:{port}/engine-state",
           "listen": "127.0.0.1:0", "data_dir": "data", "start_state_version": a.frm, "lookback_versions": a.lookback,
           "stop_at_state_version": a.to, "poll_ms": 200, "components": a.component}
    # tiny_http needs a fixed port: pick one
    import socket
    s = socket.socket(); s.bind(("127.0.0.1", 0)); lp = s.getsockname()[1]; s.close()
    cfg["listen"] = f"127.0.0.1:{lp}"
    json.dump(cfg, open(os.path.join(d, "config.json"), "w"))
    p = subprocess.Popen([a.bin, os.path.join(d, "config.json")], stderr=subprocess.DEVNULL)
    try:
        for _ in range(600):
            time.sleep(1)
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{lp}/lite/health", timeout=5) as r:
                    h = json.loads(r.read())
            except urllib.error.HTTPError as e:
                h = json.loads(e.read())
            except Exception:
                continue
            if h.get("indexed_state_version", 0) >= a.to:
                break
        else:
            sys.exit("periscope did not reach --to")
    finally:
        p.kill()
        p.wait()
    srv.shutdown()

    public = {}
    for c in a.component:
        public[c] = {}
        for kind in ["emitter", "affected"]:
            body = {"from_ledger_state": {"state_version": a.frm}, "at_ledger_state": {"state_version": a.to}, "order": "Asc",
                    "limit_per_page": 100, "opt_ins": {"receipt_events": True}}
            if kind == "affected":
                body["affected_global_entities_filter"] = [c]
                body["opt_ins"]["raw_hex"] = True
            else:
                body["event_global_emitters_filter"] = [c]
            items = []
            while True:
                code, r = post(a.public + "/stream/transactions", body)
                if code != 200:
                    sys.exit(f"public gateway {code}: {r}")
                items += r["items"]
                if not r.get("next_cursor"):
                    break
                body["cursor"] = r["next_cursor"]
            public[c][kind] = items
    fx = {"range": [a.frm, a.to], "lookback": a.lookback, "components": a.component,
          "stream": [trim(txs[k]) for k in sorted(txs)], "engine": engine, "public": public,
          "recorded": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "network": "stokenet"}
    import gzip
    with gzip.GzipFile(a.out, "wb", mtime=0) as f:
        f.write(json.dumps(fx, separators=(",", ":")).encode())
    print(json.dumps({"out": a.out, "transactions": len(fx["stream"]), "engine_answers": len(engine),
                      "public_items": {c[-8:]: {k: len(v) for k, v in x.items()} for c, x in public.items()},
                      "bytes": os.path.getsize(a.out)}))


if __name__ == "__main__":
    main()
