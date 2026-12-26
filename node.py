"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
import time
import threading
import queue
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
lamport_clock = 0

vector_clock = {NODE_ID: 0}

for peer in PEERS:
    peer_id = peer.split(":")[0]
    vector_clock[peer_id] = 0

messages = []
seen_messages = set()

seen_messages_count = {NODE_ID: 0}
pending_messages = []

for peer in PEERS:
    peer_id = peer.split(":")[0]
    seen_messages_count[peer_id] = 0

lock = threading.Lock()

outgoing_queues = {
    peer: queue.Queue() for peer in PEERS
}


def send_to_peer(peer, message):
    """Send a message to another node, retrying if unavailable."""
    url = f"http://{peer}/_message"
    data = json.dumps(message).encode()

    while True:
        try:
            request = urllib.request.Request(
                url,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST"
            )

            with urllib.request.urlopen(request, timeout=1) as response:
                if response.status == 200:
                    return

        except (OSError, urllib.error.URLError):
            time.sleep(0.2)


def delivery_worker(peer):
    """Deliver queued messages to one peer."""
    while True:
        message = outgoing_queues[peer].get()

        try:
            send_to_peer(peer, message)
        finally:
            outgoing_queues[peer].task_done()

def can_deliver(message):
    for node, count in message["seen"].items():
        if seen_messages_count.get(node, 0) < count:
            return False

    return True

def receive_message(message):
    """Receive a message and update clocks when it can be delivered."""
    global lamport_clock

    message_id = message["id"]

    with lock:
        if message_id in seen_messages:
            return
        if any(item["id"] == message_id for item in pending_messages):
            return

        if not can_deliver(message):
            pending_messages.append(message)
            return

        deliver_message(message)
        check_pending_messages()

def deliver_message(message):
    """Add a causally ready message to the log."""
    global lamport_clock

    message_id = message["id"]

    lamport_clock = max(
        lamport_clock,
        message["lamport"]
    ) + 1

    for node in vector_clock:
        vector_clock[node] = max(
            vector_clock[node],
            message["vc"].get(node, 0)
        )

    vector_clock[NODE_ID] += 1

    seen_messages.add(message_id)
    messages.append(message)

    sender = message["from"]
    seen_messages_count[sender] = seen_messages_count.get(sender, 0) + 1

def check_pending_messages():
    """Check whether pending messages can now be delivered."""
    changed = True

    while changed:
        changed = False

        for message in pending_messages[:]:
            if can_deliver(message):
                pending_messages.remove(message)
                deliver_message(message)
                changed = True


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    
    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock

        if self.path == "/say":
            data = self.body()
            text = data["text"]

            with lock:
                lamport_clock += 1
                vector_clock[NODE_ID] += 1

                message = {
                    "id": f"{NODE_ID}:{lamport_clock}",
                    "text": text,
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": vector_clock.copy(),
                    "seen": seen_messages_count.copy()
                    }
                seen_messages.add(message["id"])
                messages.append(message)
                seen_messages_count[NODE_ID] += 1

            for peer in PEERS:
                outgoing_queues[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/_message":
            message = self.body()
            receive_message(message)

            return self.reply(200, {"ok": True})
        return self.reply(404, {"error": "not found"})


    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=delivery_worker,
        args=(peer,),
        daemon=True
    ).start()


ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler
).serve_forever()
