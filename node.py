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

kv_store = {}
kv_counters = {}

balance = 1000

snapshots = {}
active_snapshots = {}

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

def compare_clocks(vc1, vc2):
    nodes = vc1.keys() | vc2.keys()
    vc1_before = all(
        vc1.get(node, 0) <= vc2.get(node, 0)
        for node in nodes
    )

    vc2_before = all(
        vc2.get(node, 0) <= vc1.get(node, 0)
        for node in nodes
    )

    if vc1_before and vc2_before:
        return "equal"
    if vc1_before:
        return "before"
    if vc2_before:
        return "after"

    return "concurrent"

def add_version(key, version):
    versions = kv_store.get(key, [])
    for old_version in versions:
        if old_version == version:
            return

    new_versions = []

    for old_version in versions:
        relation = compare_clocks(
            old_version["vc"],
            version["vc"]
        )

        if relation == "after":
            return
        if relation == "concurrent":
            new_versions.append(old_version)

    new_versions.append(version)
    kv_store[key] = new_versions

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

def start_snapshot(snapshot_id):
    with lock:
        if snapshot_id in snapshots:
            return
        peer_ids = [peer.split(":")[0] for peer in PEERS]

        snapshots[snapshot_id] = {
            "done": False,
            "balance": balance,
            "in_flight": {peer_id: [] for peer_id in peer_ids}
        }

        active_snapshots[snapshot_id] = {
            "recording": set(peer_ids)
        }

    for peer in PEERS:
        outgoing_queues[peer].put({
            "type": "marker",
            "from": NODE_ID,
            "snapshot_id": snapshot_id
        })


def receive_marker(message):
    snapshot_id = message["snapshot_id"]
    sender = message["from"]

    with lock:
        if snapshot_id not in snapshots:
            peer_ids = [peer.split(":")[0] for peer in PEERS]

            snapshots[snapshot_id] = {
                "done": False,
                "balance": balance,
                "in_flight": {peer_id: [] for peer_id in peer_ids}
            }

            active_snapshots[snapshot_id] = {
                "recording": set(peer_ids) - {sender}
            }

            first_marker = True

            if not active_snapshots[snapshot_id]["recording"]:
                snapshots[snapshot_id]["done"] = True
                del active_snapshots[snapshot_id]

        else:
            first_marker = False
            if snapshot_id in active_snapshots:
                active_snapshots[snapshot_id]["recording"].discard(sender)

        if snapshot_id in active_snapshots:
            if not active_snapshots[snapshot_id]["recording"]:
                snapshots[snapshot_id]["done"] = True
                del active_snapshots[snapshot_id]

    if first_marker:
        for peer in PEERS:
            outgoing_queues[peer].put({
                "type": "marker",
                "from": NODE_ID,
                "snapshot_id": snapshot_id
            })

def receive_transfer(message):
    global balance

    sender = message["from"]
    amount = message["amount"]

    with lock:
        for snapshot_id, state in active_snapshots.items():
            if sender in state["recording"]:
                snapshots[snapshot_id]["in_flight"][sender].append(amount)

        balance += amount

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

        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with lock:
                versions = list(kv_store.get(key, []))
            return self.reply(200, {"versions": versions})

        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path.split("/snapshot/", 1)[1]

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot is None:
                    return self.reply(404, {"error": "Snapshot not found"})
                return self.reply(200, dict(snapshot))
        
        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport_clock

        if self.path == "/snapshot":
            snapshot_id = f"{NODE_ID}:{time.time_ns()}"
            start_snapshot(snapshot_id)
            return self.reply(200, {"id": snapshot_id})

        if self.path == "/transfer":
            global balance

            data = self.body()
            target = data["to"]
            amount = data["amount"]

            peer = next(
                (p for p in PEERS if p.split(":")[0] == target),
                None
            )

            if peer is None or amount <= 0:
                return self.reply(400, {"error": "Invalid transfer"})

            with lock:
                if amount > balance:
                    return self.reply(400, {"error": "Insufficient balance"})

                balance -= amount

            outgoing_queues[peer].put({
                "type": "transfer",
                "from": NODE_ID,
                "amount": amount
            })

            return self.reply(200, {"ok": True})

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
            
            if message.get("type") == "marker":
                receive_marker(message)
                return self.reply(200, {"ok": True})

            if message.get("type") == "transfer":
                receive_transfer(message)
                return self.reply(200, {"ok": True})
            
            if message.get("type") == "kv":
                with lock:
                    key = message["key"]
                    version = message["version"]

                    add_version(key, version)

                    kv_counters[key] = max(
                        kv_counters.get(key, 0),
                        version["vc"].get(NODE_ID, 0)
                    )

                return self.reply(200, {"ok": True})

            receive_message(message)
            return self.reply(200, {"ok": True})
        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})

        key = self.path[4:]
        data = self.body()
        value = data["value"]
        context = data.get("context", {})

        with lock:
            counter = max(
                context.get(NODE_ID, 0),
                kv_counters.get(key, 0)
            ) + 1

            kv_counters[key] = counter

            new_clock = context.copy()
            new_clock[NODE_ID] = counter

            version = {
                "value": value,
                "vc": new_clock
            }
            add_version(key, version)

        message = {
            "type": "kv",
            "key": key,
            "version": version
        }

        for peer in PEERS:
            outgoing_queues[peer].put(message)

        return self.reply(200, {"ok": True})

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
