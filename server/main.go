package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"distribution/server/dispatcher"
	"distribution/server/pool"
	"distribution/server/status"
	"distribution/shared"
)

const (
	heartbeatDeadline = 15 * time.Second
	reaperInterval    = 5 * time.Second
	tableInterval     = 10 * time.Second
	serverID          = "server-1"
)

func main() {
	tcpAddr    := flag.String("addr",        ":9000", "TCP listen address")
	statusAddr := flag.String("status-addr", ":9001", "HTTP status / task API address")
	flag.Parse()

	startedAt := time.Now()
	p    := pool.New()
	disp := dispatcher.New(p)

	ln, err := net.Listen("tcp", *tcpAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", *tcpAddr, err)
	}
	log.Printf("[server] TCP  listening on %s", *tcpAddr)

	mux := http.NewServeMux()
	mux.Handle("/status", status.Handler(p, serverID, startedAt))
	mux.HandleFunc("/task", taskHandler(disp))
	go func() {
		log.Printf("[server] HTTP listening on %s  (GET /status | POST /task?n=<N>)", *statusAddr)
		if err := http.ListenAndServe(*statusAddr, mux); err != nil {
			log.Printf("[server] HTTP: %v", err)
		}
	}()

	go reaper(p, disp)
	go tablePrinter(p)
	go handleSignals(ln)

	for {
		conn, err := ln.Accept()
		if err != nil {
			if isClosedErr(err) {
				return
			}
			log.Printf("[server] accept: %v", err)
			continue
		}
		go handleConn(conn, p, disp)
	}
}

func taskHandler(disp *dispatcher.Dispatcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		nStr := r.URL.Query().Get("n")
		n, err := strconv.ParseInt(nStr, 10, 64)
		if err != nil || n <= 0 {
			http.Error(w, "?n must be a positive integer", http.StatusBadRequest)
			return
		}
		taskID := disp.SubmitCountTask(n)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"task_id":%q,"n":%d,"chunk_size":%d}`+"\n",
			taskID, n, dispatcher.ChunkSize)
	}
}

func handleConn(conn net.Conn, p *pool.Pool, disp *dispatcher.Dispatcher) {
	defer conn.Close()
	remote := conn.RemoteAddr().String()
	log.Printf("[server] new connection from %s", remote)

	msg, err := shared.ReadMessage(conn)
	if err != nil {
		log.Printf("[server] %s: read registration: %v", remote, err)
		return
	}
	if msg.Type != shared.MsgRegister {
		log.Printf("[server] %s: expected REGISTER, got %s", remote, msg.Type)
		return
	}

	var regPayload shared.RegisterPayload
	if err := json.Unmarshal(msg.Payload, &regPayload); err != nil {
		log.Printf("[server] %s: bad REGISTER payload: %v", remote, err)
		return
	}

	p.Register(regPayload.WorkerID, regPayload.Capabilities, regPayload.MaxConcurrency, conn)
	defer func() {
		orphaned := p.Unregister(regPayload.WorkerID)
		disp.Requeue(orphaned)
	}()

	ackData, _ := json.Marshal(shared.RegisterAckPayload{
		WorkerID: regPayload.WorkerID,
		ServerID: serverID,
		Success:  true,
		Message:  "welcome",
	})
	if err := shared.WriteMessage(conn, shared.Message{Type: shared.MsgRegisterAck, Payload: ackData}); err != nil {
		log.Printf("[server] worker %s: send ACK: %v", regPayload.WorkerID, err)
		return
	}

	disp.WorkerReady()

	for {
		msg, err := shared.ReadMessage(conn)
		if err != nil {
			log.Printf("[server] worker %s disconnected: %v", regPayload.WorkerID, err)
			return
		}

		switch msg.Type {
		case shared.MsgHeartbeat:
			var hb shared.HeartbeatPayload
			if err := json.Unmarshal(msg.Payload, &hb); err != nil {
				log.Printf("[server] worker %s: bad heartbeat: %v", regPayload.WorkerID, err)
				continue
			}
			p.UpdateHeartbeat(regPayload.WorkerID, hb.TaskCount)
			ackData, _ := json.Marshal(shared.HeartbeatAckPayload{Timestamp: time.Now()})
			_ = shared.WriteMessage(conn, shared.Message{Type: shared.MsgHeartbeatAck, Payload: ackData})

		case shared.MsgTaskResult:
			var res shared.TaskResultPayload
			if err := json.Unmarshal(msg.Payload, &res); err != nil {
				log.Printf("[server] worker %s: bad TASK_RESULT: %v", regPayload.WorkerID, err)
				continue
			}
			select {
			case disp.Results <- dispatcher.ChunkResult{
				ChunkID:    res.ChunkID,
				WorkerID:   res.WorkerID,
				Count:      res.Count,
				Error:      res.Error,
				DurationMs: res.DurationMs,
			}:
			default:
				log.Printf("[server] worker %s: results channel full, dropping chunk %s", regPayload.WorkerID, res.ChunkID)
			}

		case shared.MsgDisconnect:
			log.Printf("[server] worker %s sent graceful DISCONNECT", regPayload.WorkerID)
			return

		default:
			log.Printf("[server] worker %s: unknown message type %q", regPayload.WorkerID, msg.Type)
		}
	}
}

func reaper(p *pool.Pool, disp *dispatcher.Dispatcher) {
	ticker := time.NewTicker(reaperInterval)
	defer ticker.Stop()
	for range ticker.C {
		dead, orphaned := p.Reap(heartbeatDeadline)
		if len(dead) > 0 {
			log.Printf("[reaper] removed %v  orphaned chunks: %v", dead, orphaned)
			disp.Requeue(orphaned)
		}
	}
}

func tablePrinter(p *pool.Pool) {
	ticker := time.NewTicker(tableInterval)
	defer ticker.Stop()
	for range ticker.C {
		status.PrintTable(p)
	}
}

func handleSignals(ln net.Listener) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
	log.Println("[server] shutting down")
	ln.Close()
}

func isClosedErr(err error) bool {
	var netErr *net.OpError
	return errors.As(err, &netErr) && netErr.Err.Error() == "use of closed network connection"
}
