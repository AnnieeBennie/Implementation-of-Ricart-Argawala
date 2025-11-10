Implementation of Ricart-Agrawala mutual exclusion

Overview

This repository implements a simple Ricart–Agrawala distributed mutual exclusion
exercise in Go using gRPC. Each node is both a gRPC server and a client to every
other node. Nodes discover each other via `nodes.json` (a small static list).

System requirements covered

R1 (Spec): Nodes may request access to a Critical Section (simulated by
log messages). The node prints when entering and leaving the CS.

R2 (Safety): The Ricart–Agrawala algorithm enforces mutual exclusion: only one
node should enter the CS at a time. The implementation uses the (timestamp, id)
ordering and defers replies as required.

R3 (Liveliness): To help ensure liveness in this exercise, the client code
retries RPCs and waits for peer connections so nodes eventually obtain replies.

Technical notes

- Language: Go
- RPC: gRPC (proto files are in `proto/`)
- Discovery: `nodes.json` (list of node id/address pairs)
- At least three nodes: `nodes.json` includes 3 nodes by default

How to run (local testing)

Open three separate terminals and run one node in each. From the project root:

Terminal 1:

```bash
go run main.go --id=1 --config=nodes.json
```

Terminal 2:

```bash
go run main.go --id=2 --config=nodes.json
```

Terminal 3:

```bash
go run main.go --id=3 --config=nodes.json
```

You can start the nodes in any order. The client code will retry connecting to
peers until connections are established.

What to look for in logs

- Server start: `[Node X] Server started at 127.0.0.1:5NNNN`
- Connection attempts and success: `[Node X] Connected to peer Y at 127.0.0.1:5NNNN`
- Sending/receiving messages: `Sending request to all peers (timestamp=...)`,
  `Replying immediately to Node ...`, `Deferring reply to Node ...`.
- Critical Section entry/exit: `ENTERING Critical Section` / `LEAVING Critical Section`.
