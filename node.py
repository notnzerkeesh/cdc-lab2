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
lock = threading.RLock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def sender(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                req = urllib.request.Request(
                    f"http://{peer}/receive",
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
                    "vc": dict(vc)
                }

                messages.append(message)
                received_ids.add(message["id"])

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()

            with lock:
                if message["id"] not in received_ids:
                    lamport = max(
                        lamport, message["lamport"]
                    ) + 1

                    for node, count in message["vc"].items():
                        vc[node] = max(vc.get(node, 0), count)
                    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

                    messages.append(message)
                    received_ids.add(message["id"])

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
