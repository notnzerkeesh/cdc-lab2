import json
import os
import time
import uuid
import threading
import queue
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {NODE_ID: 0}
messages = []
received_ids = set()
seen = {}
pending = {}
store = {}
write_counters = {}
lock = threading.RLock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def sender(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                req = urllib.request.Request(
                    f"http://{peer}/{message.get('kind', 'receive')}",
                    data=json.dumps(message).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )
                with urllib.request.urlopen(req, timeout=1):
                    pass
                break
            except Exception:
                time.sleep(0.2)

        outboxes[peer].task_done()


for peer in PEERS:
    threading.Thread(
        target=sender,
        args=(peer,),
        daemon=True
    ).start()



def deliver(message):
    global lamport

    lamport = max(lamport, message["lamport"]) + 1

    for node, count in message["vc"].items():
        vc[node] = max(vc.get(node, 0), count)

    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

    messages.append(message)
    received_ids.add(message["id"])

    source = message["from"]
    seen[source] = seen.get(source, 0) + 1


def drain_pending():
    while True:
        progress = False

        for mid, message in list(pending.items()):
            ready = all(
                seen.get(node, 0) >= count
                for node, count in message["seen"].items()
            )

            if ready:
                del pending[mid]
                deliver(message)
                progress = True

        if not progress:
            break



def clock_leq(x, y):
    return all(
        count <= y.get(node, 0)
        for node, count in x.items()
    )


def merge_version(key, version):
    versions = store.get(key, [])

    if any(
        clock_leq(version["vc"], old["vc"])
        for old in versions
    ):
        return

    versions = [
        old for old in versions
        if not clock_leq(old["vc"], version["vc"])
    ]

    versions.append(version)
    store[key] = versions


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        size = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(size) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(store.get(key, []))

            return self.reply(200, {"versions": versions})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport

        if self.path == "/say":
            data = self.body()

            with lock:
                lamport += 1
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": dict(vc),
                    "seen": dict(seen)
                }

                messages.append(message)
                received_ids.add(message["id"])
                seen[NODE_ID] = seen.get(NODE_ID, 0) + 1

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/replicate":
            data = self.body()

            with lock:
                merge_version(data["key"], data["version"])

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()

            with lock:
                mid = message["id"]

                if mid not in received_ids and mid not in pending:
                    pending[mid] = message
                    drain_pending()

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not implemented"})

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

            packet = {
                "kind": "replicate",
                "key": key,
                "version": version
            }

            for peer in PEERS:
                outboxes[peer].put(packet)

        return self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
