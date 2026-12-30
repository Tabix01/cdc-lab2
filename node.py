import queue
import json
import os
import time
import threading
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

clock = 0
vc = {NODE_ID: 0}
messages = []
received = set()
seen = {}
pending = {}
store = {}
write_counters = {}
balance = 1000
snapshots = {}
bank_received = set()
peer_names = {peer.split(":")[0]: peer for peer in PEERS}
channels = {name: queue.Queue() for name in peer_names}
lock = threading.Lock()


def send_to_peer(peer, message, path='/receive'):
    while True:
        try:
            req = urllib.request.Request(
                f"http://{peer}{path}",
                data=json.dumps(message).encode(),
                headers={"Content-Type": "application/json"},
                method="POST"
            )
            with urllib.request.urlopen(req, timeout=1):
                return
        except Exception:
            time.sleep(0.3)


def deliver_pending():
    global clock

    while True:
        progress = False

        for mid, message in list(pending.items()):
            if all(
                seen.get(node, 0) >= count
                for node, count in message["seen"].items()
            ):
                clock = max(clock, message["lamport"]) + 1

                for node, counter in message["vc"].items():
                    vc[node] = max(vc.get(node, 0), counter)

                vc[NODE_ID] += 1
                messages.append(message)
                received.add(mid)

                sender = message["from"]
                seen[sender] = seen.get(sender, 0) + 1

                del pending[mid]
                progress = True

        if not progress:
            break


def dominates(a, b):
    keys = set(a) | set(b)
    return (
        all(a.get(k, 0) >= b.get(k, 0) for k in keys)
        and any(a.get(k, 0) > b.get(k, 0) for k in keys)
    )


def merge_version(key, version):
    versions = store.get(key, [])

    for old in versions:
        if old["vc"] == version["vc"]:
            return

        if dominates(old["vc"], version["vc"]):
            return

    store[key] = [
        old for old in versions
        if not dominates(version["vc"], old["vc"])
    ]

    store[key].append(version)


def bank_worker(name):
    while True:
        event = channels[name].get()
        send_to_peer(peer_names[name], event, "/bank")
        channels[name].task_done()


def start_snapshot(sid):
    snapshots[sid] = {
        "balance": balance,
        "in_flight": {name: [] for name in peer_names},
        "closed": set()
    }

    for name in peer_names:
        channels[name].put({
            "type": "marker",
            "id": sid,
            "from": NODE_ID
        })


def receive_bank(event):
    global balance

    sender = event["from"]

    if event["type"] == "marker":
        sid = event["id"]

        if sid not in snapshots:
            start_snapshot(sid)

        snapshots[sid]["closed"].add(sender)
        return

    mid = event["id"]

    if mid in bank_received:
        return

    bank_received.add(mid)
    amount = event["amount"]
    balance += amount

    for snapshot in snapshots.values():
        if sender not in snapshot["closed"]:
            snapshot["in_flight"][sender].append(amount)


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
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})

        if self.path.startswith("/snapshot/"):
            sid = self.path.split("/")[-1]

            with lock:
                snapshot = snapshots.get(sid)

                if snapshot is None:
                    return self.reply(404, {"error": "unknown snapshot"})

                return self.reply(200, {
                    "done": len(snapshot["closed"]) == len(peer_names),
                    "balance": snapshot["balance"],
                    "in_flight": snapshot["in_flight"]
                })

        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(store.get(key, []))

            return self.reply(200, {"versions": versions})

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global clock, balance

        if self.path == "/transfer":
            data = self.body()

            with lock:
                balance -= data["amount"]

                channels[data["to"]].put({
                    "type": "transfer",
                    "id": str(uuid.uuid4()),
                    "from": NODE_ID,
                    "amount": data["amount"]
                })

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            sid = str(uuid.uuid4())

            with lock:
                start_snapshot(sid)

            return self.reply(200, {"id": sid})

        if self.path == "/bank":
            event = self.body()

            with lock:
                receive_bank(event)

            return self.reply(200, {"ok": True})

        if self.path == "/say":
            data = self.body()

            with lock:
                clock += 1
                vc[NODE_ID] += 1
                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": clock,
                    "vc": dict(vc),
                    "seen": dict(seen)
                }
                messages.append(message)
                received.add(message["id"])
                seen[NODE_ID] = seen.get(NODE_ID, 0) + 1
                deliver_pending()

            for peer in PEERS:
                threading.Thread(
                    target=send_to_peer,
                    args=(peer, message),
                    daemon=True
                ).start()

            return self.reply(200, {"ok": True})

        if self.path == "/replicate":
            data = self.body()

            with lock:
                merge_version(data["key"], data["version"])

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()

            with lock:
                if message["id"] not in received:
                    pending[message["id"]] = message
                    deliver_pending()

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})

        key = self.path[4:]
        data = self.body()

        with lock:
            context = dict(data.get("context", {}))

            counter = max(
                write_counters.get(key, 0),
                context.get(NODE_ID, 0)
            ) + 1

            write_counters[key] = counter
            context[NODE_ID] = counter

            version = {
                "value": data["value"],
                "vc": context
            }

            merge_version(key, version)

        payload = {"key": key, "version": version}

        for peer in PEERS:
            threading.Thread(
                target=send_to_peer,
                args=(peer, payload, "/replicate"),
                daemon=True
            ).start()

        return self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


for name in peer_names:
    threading.Thread(
        target=bank_worker,
        args=(name,),
        daemon=True
    ).start()


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
