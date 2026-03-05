package pool

import (
	"fmt"
	"log"
	"net"
	"sort"
	"sync"
	"time"

	"distribution/shared"
)

type WorkerStatus string

const (
	StatusIdle WorkerStatus = "IDLE"
	StatusBusy WorkerStatus = "BUSY"
)

// LoadStats holds lifetime counters for a single worker.
type LoadStats struct {
	TotalAssigned  int64 `json:"total_assigned"`
	TotalCompleted int64 `json:"total_completed"`
	TotalFailed    int64 `json:"total_failed"`
}

// worker is the live internal entry. Conn must not leak outside the pool.
type worker struct {
	id             string
	capabilities   []string
	maxConcurrency int
	conn           net.Conn
	writeMu        sync.Mutex // serialises writes to conn; held independently of pool.mu
	registeredAt   time.Time
	lastHeartbeat  time.Time
	status         WorkerStatus
	activeTasks    map[string]time.Time // taskID → assignedAt
	stats          LoadStats
}

// WorkerSnapshot is a safe, connection-free copy for consumers outside the pool.
type WorkerSnapshot struct {
	ID             string       `json:"id"`
	Capabilities   []string     `json:"capabilities"`
	MaxConcurrency int          `json:"max_concurrency"`
	AssignedTasks  int          `json:"assigned_tasks"`
	Status         WorkerStatus `json:"status"`
	RegisteredAt   time.Time    `json:"registered_at"`
	LastHeartbeat  time.Time    `json:"last_heartbeat"`
	Stats          LoadStats    `json:"stats"`
}

// Pool is the server's authoritative view of connected workers and their load.
// All exported methods are safe for concurrent use.
type Pool struct {
	mu       sync.RWMutex
	workers  map[string]*worker
	rrCursor int // round-robin selection cursor
}

func New() *Pool {
	return &Pool{workers: make(map[string]*worker)}
}

// Register adds a new worker. Conn is stored but never returned to callers.
func (p *Pool) Register(id string, caps []string, maxConcurrency int, conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	p.workers[id] = &worker{
		id:             id,
		capabilities:   caps,
		maxConcurrency: maxConcurrency,
		conn:           conn,
		registeredAt:   now,
		lastHeartbeat:  now,
		status:         StatusIdle,
		activeTasks:    make(map[string]time.Time),
	}
	log.Printf("[pool] + worker %s  caps=%v  concurrency=%d  total=%d",
		id, caps, maxConcurrency, len(p.workers))
}

// Unregister removes a worker. If it had active tasks they are returned as
// orphaned IDs — the dispatcher will re-queue them.
func (p *Pool) Unregister(workerID string) (orphaned []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w, ok := p.workers[workerID]
	if !ok {
		return nil
	}
	for taskID := range w.activeTasks {
		orphaned = append(orphaned, taskID)
	}
	delete(p.workers, workerID)
	if len(orphaned) > 0 {
		log.Printf("[pool] - worker %s  orphaned %d task(s)  total=%d", workerID, len(orphaned), len(p.workers))
	} else {
		log.Printf("[pool] - worker %s  total=%d", workerID, len(p.workers))
	}
	return orphaned
}

// UpdateHeartbeat stamps the worker alive and checks for task-count drift.
func (p *Pool) UpdateHeartbeat(workerID string, clientTaskCount int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w, ok := p.workers[workerID]
	if !ok {
		return
	}
	w.lastHeartbeat = time.Now()
	if poolCount := len(w.activeTasks); clientTaskCount != poolCount {
		log.Printf("[pool] drift on %s: pool=%d client=%d", workerID, poolCount, clientTaskCount)
	}
}

// GetAvailableWorker atomically picks the next worker that has capacity (round-
// robin) and records taskID as in-flight on it. Returns nil, false when all
// workers are at capacity or none are connected.
func (p *Pool) GetAvailableWorker(taskID string) (*WorkerSnapshot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	eligible := make([]*worker, 0, len(p.workers))
	for _, w := range p.workers {
		if len(w.activeTasks) < w.maxConcurrency {
			eligible = append(eligible, w)
		}
	}
	if len(eligible) == 0 {
		return nil, false
	}
	sort.Slice(eligible, func(i, j int) bool {
		return eligible[i].id < eligible[j].id
	})

	idx := p.rrCursor % len(eligible)
	p.rrCursor = (idx + 1) % len(eligible)
	w := eligible[idx]

	w.activeTasks[taskID] = time.Now()
	w.stats.TotalAssigned++
	if len(w.activeTasks) >= w.maxConcurrency {
		w.status = StatusBusy
	}

	return snapshot(w), true
}

// CompleteTask removes taskID from the worker's active set and updates stats.
func (p *Pool) CompleteTask(workerID, taskID string, success bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w, ok := p.workers[workerID]
	if !ok {
		return
	}
	delete(w.activeTasks, taskID)
	if success {
		w.stats.TotalCompleted++
	} else {
		w.stats.TotalFailed++
	}
	if len(w.activeTasks) == 0 {
		w.status = StatusIdle
	}
}

// Reap removes workers whose last heartbeat predates the deadline.
func (p *Pool) Reap(deadline time.Duration) (dead []string, orphaned []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cutoff := time.Now().Add(-deadline)
	for id, w := range p.workers {
		if w.lastHeartbeat.Before(cutoff) {
			dead = append(dead, id)
			for taskID := range w.activeTasks {
				orphaned = append(orphaned, taskID)
			}
			delete(p.workers, id)
			log.Printf("[pool] reaped %s  orphaned=%d  last-hb=%s ago",
				id, len(w.activeTasks), time.Since(w.lastHeartbeat).Round(time.Second))
		}
	}
	return
}

// Snapshot returns a sorted, stable copy of all workers (no Conn fields).
func (p *Pool) Snapshot() []WorkerSnapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]WorkerSnapshot, 0, len(p.workers))
	for _, w := range p.workers {
		out = append(out, *snapshot(w))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Send writes msg to the named worker's connection.
func (p *Pool) Send(workerID string, msg shared.Message) error {
	p.mu.RLock()
	w, ok := p.workers[workerID]
	p.mu.RUnlock()
	if !ok {
		return fmt.Errorf("worker %s not in pool", workerID)
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return shared.WriteMessage(w.conn, msg)
}

func (p *Pool) Count() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.workers)
}

func snapshot(w *worker) *WorkerSnapshot {
	caps := make([]string, len(w.capabilities))
	copy(caps, w.capabilities)
	return &WorkerSnapshot{
		ID:             w.id,
		Capabilities:   caps,
		MaxConcurrency: w.maxConcurrency,
		AssignedTasks:  len(w.activeTasks),
		Status:         w.status,
		RegisteredAt:   w.registeredAt,
		LastHeartbeat:  w.lastHeartbeat,
		Stats:          w.stats,
	}
}
