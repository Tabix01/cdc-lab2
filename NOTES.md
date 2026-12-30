# Notes

Team: Aitzhanov Tamerlan, Kabdulla Danial
Group: IT-2408

## How to run my image

```bash
IMAGE="ghcr.io/tabix01/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker run --rm -p 8000:8000 \
  -e NODE_ID=node-a \
  -e PEERS=node-b:8000,node-c:8000 \
  "$IMAGE"
```

## One design decision and why

We used background threads for message delivery and
data replication. This allows nodes to respond quickly
even when the network is unavailable. Failed requests
are retried, and unique message IDs prevent duplicates.

For the snapshot algorithm, we used FIFO queues to
preserve the order of transfers and snapshot markers.

## One bug I had, how I found it, and a link to the commit that fixed it

During Part 3, a syntax error prevented the Docker
containers from starting. We found the error in the
container logs and corrected the newline character
in node.py. After checking the Python syntax, all
five tests passed.

Fix:
https://github.com/Tabix01/cdc-lab2/commit/d2435e6
