import copy
import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p for p in os.environ.get("PEERS", "").split(",") if p]

LOCK = threading.Lock()

lamport = 0
vc = {NODE_ID: 0}
seen = {NODE_ID: 0}

messages = []
seen_ids = set()
pending = []

kv_store = {}
kv_lock = threading.Lock()


def vc_merge_on_receive(remote_vc):
    for k, v in remote_vc.items():
        if v > vc.get(k, 0):
            vc[k] = v
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1


def vc_leq(a, b):
    keys = set(a.keys()) | set(b.keys())
    return all(a.get(k, 0) <= b.get(k, 0) for k in keys)


def vc_before(a, b):
    return vc_leq(a, b) and a != b


def can_deliver(msg_seen):
    for k, v in msg_seen.items():
        if seen.get(k, 0) < v:
            return False
    return True


def accept_message(msg):
    msg_id = msg["id"]
    if msg_id in seen_ids:
        return
    seen_ids.add(msg_id)
    pending.append(msg)
    drain_pending()


def drain_pending():
    global lamport
    changed = True
    while changed:
        changed = False
        remaining = []
        for msg in pending:
            if can_deliver(msg["seen"]):
                lamport = max(lamport, msg["lamport"]) + 1
                vc_merge_on_receive(msg["vc"])
                sender = msg["from"]
                seen[sender] = seen.get(sender, 0) + 1
                messages.append({
                    "text": msg["text"],
                    "from": sender,
                    "lamport": msg["lamport"],
                    "vc": copy.deepcopy(msg["vc"]),
                })
                changed = True
            else:
                remaining.append(msg)
        pending[:] = remaining


def post_json(url, payload, timeout=1.0):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


def send_with_retry(path, payload):
    def worker():
        for peer in PEERS:
            url = f"http://{peer}{path}"
            while True:
                try:
                    post_json(url, payload, timeout=1.0)
                    break
                except Exception:
                    time.sleep(0.3)

    threading.Thread(target=worker, daemon=True).start()


def kv_merge(existing, incoming):
    combined = []
    for item in existing + incoming:
        if any(item["vc"] == x["vc"] and item["value"] == x["value"] for x in combined):
            continue
        combined.append(copy.deepcopy(item))

    result = []
    for item in combined:
        dominated = any(
            vc_before(item["vc"], other["vc"])
            for other in combined
            if other is not item
        )
        if not dominated:
            result.append(item)
    return result


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with LOCK:
                out = [
                    {
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                        "vc": m["vc"],
                    }
                    for m in messages
                ]
            return self.reply(200, {"messages": out})

        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with kv_lock:
                versions = copy.deepcopy(kv_store.get(key, []))
            return self.reply(200, {"versions": versions})

        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            data = self.body()
            text = data.get("text", "")
            with LOCK:
                lamport_val = globals()["lamport"] + 1
                globals()["lamport"] = lamport_val

                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                msg_vc = copy.deepcopy(vc)

                msg_seen = copy.deepcopy(seen)
                seen[NODE_ID] = seen.get(NODE_ID, 0) + 1

                msg = {
                    "id": str(uuid.uuid4()),
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_val,
                    "vc": msg_vc,
                    "seen": msg_seen,
                }
                seen_ids.add(msg["id"])
                messages.append({
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_val,
                    "vc": copy.deepcopy(msg_vc),
                })

            send_with_retry("/internal/msg", msg)
            return self.reply(200, {"ok": True})

        if self.path == "/internal/msg":
            msg = self.body()
            with LOCK:
                accept_message(msg)
            return self.reply(200, {"ok": True})

        if self.path == "/internal/kv":
            payload = self.body()
            key = payload["key"]
            versions = payload["versions"]
            with kv_lock:
                kv_store[key] = kv_merge(kv_store.get(key, []), versions)
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            data = self.body()
            value = data.get("value")
            context = dict(data.get("context") or {})

            with kv_lock:
                current = kv_store.get(key, [])
                base_vc = dict(context)
                base_vc[NODE_ID] = base_vc.get(NODE_ID, 0) + 1

                new_version = {"value": value, "vc": base_vc}
                kept = [v for v in current if not vc_before(v["vc"], new_version["vc"])]
                if not any(v["vc"] == new_version["vc"] and v["value"] == new_version["value"] for v in kept):
                    kept.append(new_version)
                kv_store[key] = kept
                snapshot = copy.deepcopy(kv_store[key])

            send_with_retry("/internal/kv", {"key": key, "versions": snapshot})
            return self.reply(200, {"versions": snapshot})

        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()