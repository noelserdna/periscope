#!/usr/bin/env python3
"""Memory of periscope variants under the same read load, offline. Every variant serves a copy of
the same index with the node unreachable (pages come from the index only), so the node is not loaded at all.

  mem_blast.py WORKDIR INDEX_DIR CONFIG.json OUT.jsonl label=BINARY[,ENV=VAL...] ...

INDEX_DIR holds index.jsonl + cursor.json (format 2; a format 3 binary converts it at start).
Per variant: RSS after load of the index, during and after a burst of stream pages (8 concurrent clients, every
component × filter × opt-ins, Desc and Asc, 100 per page), and after 30 s / 120 s idle.
"""
import http.client, itertools, json, os, shutil, signal, socket, subprocess, sys, threading, time

work, index_dir, cfg_path, out_path = sys.argv[1:5]
variants = sys.argv[5:]
cfg0 = json.load(open(cfg_path))
comps = [c if isinstance(c, str) else c["address"] for c in cfg0["components"]]
out = open(out_path, "a")


def status(pid):
    d = {}
    for l in open(f"/proc/{pid}/status"):
        k, _, v = l.partition(":")
        if k in ("VmRSS", "RssAnon", "VmHWM", "Threads"):
            d[k] = int(v.split()[0]) // 1024 if k != "Threads" else int(v.split()[0])
    return d


def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


def queries():
    opts = [{"receipt_events": True}, {"receipt_events": True, "raw_hex": True}, {"receipt_events": True, "raw_hex": True, "receipt_fee_summary": True}]
    for comp, kind, opt, order in itertools.product(comps, ["event_global_emitters_filter", "affected_global_entities_filter"], opts, ["Asc", "Desc"]):
        yield {kind: [comp], "opt_ins": opt, "order": order, "limit_per_page": 100}


def client(port, qs, stats):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    for q in qs:
        while True:
            c.request("POST", "/stream/transactions", json.dumps(q), {"Content-Type": "application/json"})
            r = c.getresponse(); b = r.read()
            stats[0] += len(b); stats[1] += 1
            v = json.loads(b)
            if not v.get("next_cursor"):
                break
            q = dict(q, cursor=v["next_cursor"])


for spec in variants:
    label, rest = spec.split("=", 1)
    parts = rest.split(",")
    binary, env = parts[0], dict(os.environ)
    for e in parts[1:]:
        k, v = e.split("=", 1)
        env[k] = v
    d = os.path.join(work, label)
    if os.path.isdir(d):
        shutil.rmtree(d)
    os.makedirs(os.path.join(d, "data"))
    for f in ["index.jsonl", "cursor.json"]:
        shutil.copy(os.path.join(index_dir, f), os.path.join(d, "data", f))
    port = free_port()
    cfg = dict(cfg0, core_api="http://127.0.0.1:1/core", engine_state_api="http://127.0.0.1:1/engine-state", listen=f"127.0.0.1:{port}")
    cfg.pop("public_gateway", None)
    json.dump(cfg, open(os.path.join(d, "config.json"), "w"))
    t0 = time.time()
    p = subprocess.Popen([binary, os.path.join(d, "config.json")], stderr=open(os.path.join(d, "stderr.log"), "w"), env=env)
    while True:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c.request("POST", "/stream/transactions", json.dumps({"affected_global_entities_filter": [comps[0]], "limit_per_page": 1}), {"Content-Type": "application/json"})
            if c.getresponse().status == 200:
                break
        except Exception:
            pass
        time.sleep(0.05)
    ready = time.time() - t0
    rec = {"label": label, "ready_s": round(ready, 2), "loaded": status(p.pid)}
    stats = [0, 0]
    qs = list(queries())
    peak = {"VmRSS": 0, "RssAnon": 0}
    done = threading.Event()

    def sample():
        while not done.is_set():
            s = status(p.pid)
            for k in peak:
                peak[k] = max(peak[k], s[k])
            time.sleep(0.2)
    threading.Thread(target=sample, daemon=True).start()
    tb = time.time()
    for rnd in range(3):
        ths = [threading.Thread(target=client, args=(port, qs[k::8], stats)) for k in range(8)]
        for t in ths: t.start()
        for t in ths: t.join()
    done.set()
    rec["burst"] = {"seconds": round(time.time() - tb, 1), "pages": stats[1], "MB_served": stats[0] // 2**20, "peak_MB": peak}
    rec["after_burst"] = status(p.pid)
    time.sleep(30)
    rec["idle_30s"] = status(p.pid)
    time.sleep(90)
    rec["idle_120s"] = status(p.pid)
    p.send_signal(signal.SIGKILL); p.wait()
    out.write(json.dumps(rec) + "\n"); out.flush()
    print(json.dumps(rec))
