Implementation of Ricart-Agrawala mutual exclusion

Overview

This repository implements a simple Ricart–Agrawala distributed mutual exclusion
exercise in Go using gRPC. Each node is both a gRPC server and a client to every
other node. Nodes discover each other via `nodes.json` (a small static list).

How to run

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
