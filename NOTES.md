# Notes

Team: Individual (Dariya)

**How to run my image:**

Pull the public Docker image from GHCR:

```bash
docker pull ghcr.io/marshak08/cdc-lab2:8dadc2e992cfc1b55b25b226609e76299d14b7f4
docker run -p 8000:8000 \
  -e NODE_ID=node-a \
  -e PEERS=node-b:8000,node-c:8000 \
  ghcr.io/marshak08/cdc-lab2:8dadc2e992cfc1b55b25b226609e76299d14b7f4
```

**One design decision and why:**

I used separate outgoing message queues for each peer. This allows messages to be sent independently and retried without blocking communication with other peers.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 6, the tests were skipped because the /balance endpoint was missing from the saved version of node.py. I found the problem by checking the file with grep. After saving the missing changes, I reran the tests successfully.

Commit: https://github.com/Marshak08/cdc-lab2/commit/8dadc2e
