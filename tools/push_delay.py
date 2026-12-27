#!/usr/bin/env python3
"""Stream delay as a client sees it: from the proposer's timestamp of a transaction to the moment a client
of periscope has it, for several ways of following the stream at once:

  sse       GET /lite/stream/subscribe (new version)
  longpoll  POST /stream/transactions Asc with lite_wait_ms (new version)
  poll:N    POST /stream/transactions Asc every N ms (any version)

  push_delay.py OUT.jsonl SECONDS FILTER_COMPONENT sse=PORT longpoll=PORT poll300=PORT [poll300=PORT2 ...]

Each line: {"how", "port", "state_version", "confirmed_ms", "recv_ms", "delay_ms"}. Clocks: proposer timestamp (the
validators') against this machine's clock (NTP): the absolute values carry that offset, the differences between
methods do not.
"""
import datetime, http.client, json, socket, sys, threading, time

out_path, secs, comp = sys.argv[1], float(sys.argv[2]), sys.argv[3]
lock = threading.Lock()
out = open(out_path, "a")
end = time.time() + secs


def conf_ms(item):
    s = item["confirmed_at"].replace("Z", "+00:00")
    return int(datetime.datetime.fromisoformat(s).timestamp() * 1000)


def rec(how, port, item):
    now = int(time.time() * 1000)
    c = conf_ms(item)
    with lock:
        out.write(json.dumps({"how": how, "port": port, "state_version": item["state_version"], "confirmed_ms": c, "recv_ms": now,
                              "delay_ms": now - c}) + "\n")
        out.flush()


def tip(port):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    c.request("POST", "/status/gateway-status", "{}", {"Content-Type": "application/json"})
    return json.loads(c.getresponse().read())["ledger_state"]["state_version"]


def poll(port, every_ms, wait_ms=0):
    how = f"longpoll" if wait_ms else f"poll{every_ms}"
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    nxt = tip(port) + 1
    while time.time() < end:
        q = {"affected_global_entities_filter": [comp], "order": "Asc", "from_ledger_state": {"state_version": nxt}, "limit_per_page": 100}
        if wait_ms:
            q["lite_wait_ms"] = wait_ms
        try:
            c.request("POST", "/stream/transactions", json.dumps(q), {"Content-Type": "application/json"})
            v = json.loads(c.getresponse().read())
        except Exception:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
            time.sleep(0.5)
            continue
        for it in v.get("items", []):
            rec(how, port, it)
            nxt = it["state_version"] + 1
        if not wait_ms:
            time.sleep(every_ms / 1000)


def sse(port):
    s = socket.create_connection(("127.0.0.1", port))
    s.sendall(f"GET /lite/stream/subscribe?affected={comp} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
    f = s.makefile("rb")
    s.settimeout(30)
    while time.time() < end:
        try:
            line = f.readline()
        except socket.timeout:
            continue
        if not line:
            return
        if line.startswith(b"data: "):
            rec("sse", port, json.loads(line[6:]))


ts = []
for a in sys.argv[4:]:
    how, port = a.split("=")
    port = int(port)
    if how == "sse":
        ts.append(threading.Thread(target=sse, args=(port,), daemon=True))
    elif how == "longpoll":
        ts.append(threading.Thread(target=poll, args=(port, 0, 10000), daemon=True))
    elif how.startswith("poll"):
        ts.append(threading.Thread(target=poll, args=(port, int(how[4:])), daemon=True))
for t in ts:
    t.start()
while time.time() < end:
    time.sleep(1)
