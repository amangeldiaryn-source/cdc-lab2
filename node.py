
import json
import os
import threading
import queue
import time
import uuid
from urllib.request import Request, urlopen
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

# Server state
lamport = 0
vc = {NODE_ID: 0}
seen = {}
pending = {}
messages = []
received_ids = set()
lock = threading.Lock()

# Separate outgoing queue for every peer
outbox = {peer: queue.Queue() for peer in PEERS}


def send_worker(peer):
    while True:
        message = outbox[peer].get()

        while True:
            try:
                request = Request(
                    f"http://{peer}/receive",
                    data=json.dumps(message).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urlopen(request, timeout=1) as response:
                    if response.status == 200:
                        break

            except OSError:
                time.sleep(0.2)

        outbox[peer].task_done()


def say(text):
    global lamport

    with lock:
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

        message = {
            "id": str(uuid.uuid4()),
            "text": text,
            "from": NODE_ID,
            "lamport": lamport,
            "vc": vc.copy(),
            "seen": seen.copy()
        }

        messages.append(message)
        received_ids.add(message["id"])

        seen[NODE_ID] = seen.get(NODE_ID, 0) + 1

        for peer in PEERS:
            outbox[peer].put(message)

        deliver_pending()

    return message

def can_deliver(message):
    for node, count in message["seen"].items():
        if seen.get(node, 0) < count:
            return False

    return True

def deliver_pending():
    global lamport

    while True:
        delivered = False

        for message_id, message in list(pending.items()):

            if not can_deliver(message):
                continue

            lamport = max(lamport, message["lamport"]) + 1

            for node, count in message["vc"].items():
                vc[node] = max(vc.get(node, 0), count)

            vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

            sender = message["from"]
            seen[sender] = seen.get(sender, 0) + 1

            messages.append(message)
            received_ids.add(message_id)

            del pending[message_id]
            delivered = True

        if not delivered:
            break

def receive(message):
    with lock:
        message_id = message["id"]

        if message_id in received_ids:
            return

        pending.setdefault(message_id, message)

        deliver_pending()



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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        if self.path == "/say":
            message = say(self.body()["text"])
            return self.reply(200, message)

        if self.path == "/receive":
            receive(self.body())
            return self.reply(200, {"status": "ok"})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()


ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()

