package worker

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"distribution/shared"
)

type Worker struct {
	ID                string
	Capabilities      []string
	MaxConcurrency    int
	HeartbeatInterval time.Duration
	conn              net.Conn
	writeMu           sync.Mutex // serialises all writes to conn
	activeTasks       int32      // atomic; reported in heartbeats
}

func New(id string, caps []string, maxConcurrency int) *Worker {
	return &Worker{
		ID:                id,
		Capabilities:      caps,
		MaxConcurrency:    maxConcurrency,
		HeartbeatInterval: 5 * time.Second,
	}
}

// Connect dials the server, sends REGISTER, and waits for REGISTER_ACK.
func (w *Worker) Connect(addr string) error {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}

	payload, _ := json.Marshal(shared.RegisterPayload{
		WorkerID:          w.ID,
		Capabilities:      w.Capabilities,
		MaxConcurrency:    w.MaxConcurrency,
		HeartbeatInterval: w.HeartbeatInterval,
	})
	if err := shared.WriteMessage(conn, shared.Message{Type: shared.MsgRegister, Payload: payload}); err != nil {
		conn.Close()
		return fmt.Errorf("send REGISTER: %w", err)
	}

	msg, err := shared.ReadMessage(conn)
	if err != nil {
		conn.Close()
		return fmt.Errorf("read REGISTER_ACK: %w", err)
	}
	if msg.Type != shared.MsgRegisterAck {
		conn.Close()
		return fmt.Errorf("expected REGISTER_ACK, got %s", msg.Type)
	}
	var ack shared.RegisterAckPayload
	if err := json.Unmarshal(msg.Payload, &ack); err != nil {
		conn.Close()
		return fmt.Errorf("parse ACK: %w", err)
	}
	if !ack.Success {
		conn.Close()
		return fmt.Errorf("registration rejected: %s", ack.Message)
	}

	log.Printf("[worker %s] registered with %s", w.ID, ack.ServerID)
	w.conn = conn
	return nil
}

// Run starts the heartbeat goroutine and blocks on the receive loop.
func (w *Worker) Run() error {
	defer w.conn.Close()
	go w.heartbeatLoop()

	for {
		msg, err := shared.ReadMessage(w.conn)
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		switch msg.Type {
		case shared.MsgHeartbeatAck:
			// nothing to do

		case shared.MsgTaskAssign:
			var assign shared.TaskAssignPayload
			if err := json.Unmarshal(msg.Payload, &assign); err != nil {
				log.Printf("[worker %s] bad TASK_ASSIGN payload: %v", w.ID, err)
				continue
			}
			go w.executeChunk(assign)

		case shared.MsgDisconnect:
			log.Printf("[worker %s] server requested disconnect", w.ID)
			return nil

		default:
			log.Printf("[worker %s] unknown message type %q", w.ID, msg.Type)
		}
	}
}

// Disconnect sends a graceful DISCONNECT and closes the connection.
func (w *Worker) Disconnect() {
	payload, _ := json.Marshal(shared.DisconnectPayload{
		WorkerID: w.ID,
		Reason:   "graceful shutdown",
	})
	w.send(shared.Message{Type: shared.MsgDisconnect, Payload: payload})
	w.conn.Close()
}

// executeChunk counts prime numbers in [start, end) and sends the result back.
func (w *Worker) executeChunk(assign shared.TaskAssignPayload) {
	atomic.AddInt32(&w.activeTasks, 1)
	defer atomic.AddInt32(&w.activeTasks, -1)

	start := time.Now()

	var count int64
	for n := assign.Start; n < assign.End; n++ {
		if isPrime(n) {
			count++
		}
	}

	elapsed := time.Since(start)
	log.Printf("[worker %s] done chunk=%s  primes=%d  (%dms)",
		w.ID, assign.ChunkID, count, elapsed.Milliseconds())

	result, _ := json.Marshal(shared.TaskResultPayload{
		ChunkID:    assign.ChunkID,
		WorkerID:   w.ID,
		Count:      count,
		DurationMs: elapsed.Milliseconds(),
	})
	if err := w.send(shared.Message{Type: shared.MsgTaskResult, Payload: result}); err != nil {
		log.Printf("[worker %s] failed to send result for %s: %v", w.ID, assign.ChunkID, err)
	}
}

// isPrime reports whether n is a prime number using the 6k±1 trial-division method.
func isPrime(n int64) bool {
	if n < 2 {
		return false
	}
	if n == 2 || n == 3 {
		return true
	}
	if n%2 == 0 || n%3 == 0 {
		return false
	}
	for i := int64(5); i*i <= n; i += 6 {
		if n%i == 0 || n%(i+2) == 0 {
			return false
		}
	}
	return true
}

func (w *Worker) send(msg shared.Message) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return shared.WriteMessage(w.conn, msg)
}

func (w *Worker) heartbeatLoop() {
	ticker := time.NewTicker(w.HeartbeatInterval)
	defer ticker.Stop()
	for range ticker.C {
		payload, _ := json.Marshal(shared.HeartbeatPayload{
			WorkerID:  w.ID,
			Timestamp: time.Now(),
			TaskCount: int(atomic.LoadInt32(&w.activeTasks)),
		})
		if err := w.send(shared.Message{Type: shared.MsgHeartbeat, Payload: payload}); err != nil {
			log.Printf("[worker %s] heartbeat failed: %v", w.ID, err)
			return
		}
	}
}
