package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	pb "Implementation-of-Ricart-Argawala/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type NodeInfo struct {
	ID   int    `json:"id"`
	Addr string `json:"addr"`
}

type Node struct {
	pb.UnimplementedRicartServer
	id           int
	addr         string
	peers        []NodeInfo               // List of all other nodes
	clients      map[int]pb.RicartClient  // gRPC clients for peers
	conns        map[int]*grpc.ClientConn // underlying client connections so we can close them
	clientsMutex sync.RWMutex
	rnd          *rand.Rand

	logFile *os.File

	grpcServer *grpc.Server
	listener   net.Listener

	clock            int64        // Lamport clock
	requestTimestamp int64        // timestamp of this node's current request (if any)
	wantCS           bool         // Whether this node wants to enter the Critical Section
	replyCount       int          // Number of replies received
	replyMutex       sync.Mutex   // To protect replyCount
	deferred         map[int]bool // Deferred replies list
	mutex            sync.Mutex   // General mutex for state
}

// Request is called by another node when it wants to enter the CS
func (n *Node) Request(ctx context.Context, req *pb.RequestMsg) (*pb.Ack, error) {
	n.mutex.Lock()
	defer n.mutex.Unlock()

	n.clock = max(n.clock, req.Timestamp) + 1

	deferReply := false

	if n.wantCS {

		if (req.Timestamp < n.requestTimestamp) || (req.Timestamp == n.requestTimestamp && int(req.FromId) < n.id) {
			deferReply = false
		} else {
			deferReply = true
		}
	}

	if deferReply {
		log.Printf("[Node %d] Deferring reply to Node %d", n.id, req.FromId)
		n.deferred[int(req.FromId)] = true
	} else {
		log.Printf("[Node %d] Replying immediately to Node %d", n.id, req.FromId)
		go n.sendReply(int(req.FromId))
	}

	return &pb.Ack{Status: "OK"}, nil
}

// Reply is called by another node when it grants permission
func (n *Node) Reply(ctx context.Context, rep *pb.ReplyMsg) (*pb.Ack, error) {
	n.replyMutex.Lock()
	n.replyCount++
	count := n.replyCount
	n.replyMutex.Unlock()

	log.Printf("[Node %d] Received reply from Node %d (%d/%d)", n.id, rep.FromId, count, len(n.peers))

	return &pb.Ack{Status: "OK"}, nil
}

// sendReply sends a gRPC Reply message to another node
func (n *Node) sendReply(toID int) {
	// Wait until the client connection to toID is ready, then send the Reply RPC.
	for {
		n.clientsMutex.RLock()
		client, ok := n.clients[toID]
		n.clientsMutex.RUnlock()
		if ok && client != nil {
			_, err := client.Reply(context.Background(), &pb.ReplyMsg{FromId: int32(n.id)})
			if err != nil {
				log.Printf("[Node %d] Failed to send reply to Node %d: %v", n.id, toID, err)
			}
			return
		}
		log.Printf("[Node %d] Waiting for connection to peer %d before sending reply", n.id, toID)
		time.Sleep(200 * time.Millisecond)
	}
}

// sendRequest broadcasts a Request message to all other nodes
func (n *Node) sendRequest() {
	n.mutex.Lock()
	n.clock++
	timestamp := n.clock
	n.requestTimestamp = timestamp
	n.wantCS = true
	n.replyCount = 0
	n.mutex.Unlock()

	log.Printf("[Node %d] Sending request to all peers (timestamp=%d)", n.id, timestamp)
	for _, peer := range n.peers {
		if peer.ID == n.id {
			continue
		}
		go func(pid int) {
			// wait until client is ready (connection established by connectToPeers)
			for {
				n.clientsMutex.RLock()
				c, ok := n.clients[pid]
				n.clientsMutex.RUnlock()
				if ok && c != nil {
					// Retry the Request RPC until it succeeds to guarantee liveness
					for {
						_, err := c.Request(context.Background(), &pb.RequestMsg{
							FromId:    int32(n.id),
							Timestamp: timestamp,
						})
						if err != nil {
							log.Printf("[Node %d] Failed to send request to Node %d: %v — retrying...", n.id, pid, err)
							time.Sleep(300 * time.Millisecond)
							continue
						}
						return
					}
				}
				// client not ready yet
				log.Printf("[Node %d] Waiting for connection to peer %d before sending request", n.id, pid)
				time.Sleep(200 * time.Millisecond)
			}
		}(peer.ID)
	}
}

// enterCS waits until all replies are received, then enters CS
func (n *Node) enterCS() {
	for {
		n.replyMutex.Lock()
		if n.replyCount >= len(n.peers)-1 {
			n.replyMutex.Unlock()
			break
		}
		n.replyMutex.Unlock()
		time.Sleep(200 * time.Millisecond)
	}

	log.Printf(" --------> [Node %d] ENTERING Critical Section", n.id)
	// simulate CS work for a randomized duration to emulate real work and avoid
	// deterministic ordering caused by fixed sleep lengths
	csSecs := 1 + n.rnd.Intn(5) // 1..5 seconds
	log.Printf("[Node %d] Simulating CS work for %d seconds", n.id, csSecs)

	f, err := os.OpenFile("shared_db.txt", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		log.Printf("[Node %d] WARNING: cannot open shared_db.txt: %v", n.id, err)
	} else {
		// lock, write entry, unlock
		fd := int(f.Fd())
		if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
			log.Printf("[Node %d] WARNING: cannot flock shared_db.txt: %v", n.id, err)
		}
		entry := fmt.Sprintf("node=%d enter=%s duration=%d\n", n.id, time.Now().Format(time.RFC3339Nano), csSecs)
		if _, err := f.WriteString(entry); err != nil {
			log.Printf("[Node %d] WARNING: failed to write to shared_db.txt: %v", n.id, err)
		}
		// unlock and close
		if err := syscall.Flock(fd, syscall.LOCK_UN); err != nil {
			log.Printf("[Node %d] WARNING: cannot funlock shared_db.txt: %v", n.id, err)
		}
		f.Close()
	}

	time.Sleep(time.Duration(csSecs) * time.Second)
	log.Printf(" <-------- [Node %d] LEAVING Critical Section", n.id)

	n.mutex.Lock()
	n.wantCS = false
	for pid := range n.deferred {
		go n.sendReply(pid)
	}
	n.deferred = make(map[int]bool)
	n.mutex.Unlock()
}

// startServer starts a gRPC server for this node
func (n *Node) startServer() {
	lis, err := net.Listen("tcp", n.addr)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", n.addr, err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterRicartServer(grpcServer, n)

	// store server and listener so we can gracefully stop later
	n.grpcServer = grpcServer
	n.listener = lis

	log.Printf("[Node %d] Server started at %s", n.id, n.addr)
	go grpcServer.Serve(lis)
}

// connectToPeers creates gRPC clients for all peers
func (n *Node) connectToPeers() {
	n.clients = make(map[int]pb.RicartClient)
	n.conns = make(map[int]*grpc.ClientConn)
	for _, peer := range n.peers {
		if peer.ID == n.id {
			continue
		}
		// Try to establish a connection and block until connection is ready.
		// This avoids getting Unavailable errors when peers start later.
		go func(pid int, addr string) {
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				conn, err := grpc.DialContext(ctx, addr, grpc.WithBlock(), grpc.WithTransportCredentials(insecure.NewCredentials()))
				cancel()
				if err != nil {
					log.Printf("[Node %d] Could not connect to peer %d at %s: %v — retrying...", n.id, pid, addr, err)
					time.Sleep(1 * time.Second)
					continue
				}
				n.clientsMutex.Lock()
				n.clients[pid] = pb.NewRicartClient(conn)
				n.conns[pid] = conn
				n.clientsMutex.Unlock()
				log.Printf("[Node %d] Connected to peer %d at %s", n.id, pid, addr)
				break
			}
		}(peer.ID, peer.Addr)
	}
}

// Leave cleanly shuts down this node: stop server, close listener and client conns
func (n *Node) Leave() {
	log.Printf("[Node %d] Leaving and shutting down...", n.id)

	// stop server
	if n.grpcServer != nil {
		n.grpcServer.GracefulStop()
	}
	if n.listener != nil {
		n.listener.Close()
	}

	// close client connections
	n.clientsMutex.Lock()
	for pid, cc := range n.conns {
		if cc != nil {
			cc.Close()
		}
		delete(n.conns, pid)
		delete(n.clients, pid)
	}
	n.clientsMutex.Unlock()

	log.Printf("[Node %d] Shutdown complete", n.id)
	// close logfile if any
	if n.logFile != nil {
		n.logFile.Close()
	}
	os.Exit(0)
}
// helper: max of two int64s
func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}



func main() {
	id := flag.Int("id", 1, "Node ID")
	configFile := flag.String("config", "nodes.json", "Config file with node list")
	flag.Parse()

	// Load all nodes from JSON file
	data, err := os.ReadFile(*configFile)
	if err != nil {
		log.Fatalf("Failed to read config file: %v", err)
	}
	var nodes []NodeInfo
	if err := json.Unmarshal(data, &nodes); err != nil {
		log.Fatalf("Failed to parse config: %v", err)
	}

	// Find this node's address
	var myAddr string
	for _, n := range nodes {
		if n.ID == *id {
			myAddr = n.Addr
		}
	}

	if myAddr == "" {
		log.Fatalf("Node ID %d not found in config", *id)
	}

	node := &Node{
		id:       *id,
		addr:     myAddr,
		peers:    nodes,
		deferred: make(map[int]bool),
	}

	// Create a per-node PRNG seeded from a time-derived source. As of Go 1.20
	// calling rand.Seed with a global seed is discouraged; prefer a local
	// generator when a deterministic or isolated stream is needed.
	node.rnd = rand.New(rand.NewSource(time.Now().UnixNano() + int64(node.id)))

	// prepare per-node logfile and set global logger to write to both stdout and file
	if err := os.MkdirAll("node_logs", 0755); err != nil {
		log.Fatalf("Failed to create nodelogs directory: %v", err)
	}
	logPath := fmt.Sprintf("node_logs/node-%d.log", node.id)
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		log.Fatalf("Failed to open log file %s: %v", logPath, err)
	}
	// write to both stdout and the file
	mw := io.MultiWriter(os.Stdout, f)
	log.SetOutput(mw)
	node.logFile = f

	// Start gRPC server and connect to peers
	node.startServer()
	time.Sleep(time.Second) // small wait to ensure all servers are up
	node.connectToPeers()

	// start a small stdin listener: type 'leave' + Enter to gracefully terminate this node
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			txt := strings.TrimSpace(scanner.Text())
			if txt == "leave" || txt == "exit" || txt == "quit" {
				node.Leave()
			}
		}
	}()

	// Repeatedly request critical section
	for {
		// Wait a randomized amount of time before requesting the CS to simulate
		// realistic asynchronous behavior and avoid deterministic startup ordering.
		// Range: 1..5 seconds plus a small per-node offset.
		delaySecs := node.rnd.Intn(5) + 1 + node.id
		time.Sleep(time.Duration(delaySecs) * time.Second)
		node.sendRequest()
		node.enterCS()
	}
}