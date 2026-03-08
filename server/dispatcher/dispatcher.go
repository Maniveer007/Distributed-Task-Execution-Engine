package dispatcher

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"distribution/server/pool"
	"distribution/shared"
)

// ChunkSize controls how many integers each worker processes per assignment.
const ChunkSize = 500_000

type chunk struct {
	id     string
	taskID string
	start  int64
	end    int64
}

// ChunkResult is forwarded from handleConn when a worker reports back.
type ChunkResult struct {
	ChunkID    string
	WorkerID   string
	Count      int64
	Error      string
	DurationMs int64
}

// TaskGroup tracks the progress of one submitted task.
type TaskGroup struct {
	ID         string
	Total      int
	completed  int64
	failed     int64
	totalCount int64
	startedAt  time.Time
}

func (g *TaskGroup) Completed() int64  { return atomic.LoadInt64(&g.completed) }
func (g *TaskGroup) Failed() int64     { return atomic.LoadInt64(&g.failed) }
func (g *TaskGroup) TotalCount() int64 { return atomic.LoadInt64(&g.totalCount) }

// Dispatcher splits tasks into chunks, fans them out to workers via the pool,
// and aggregates results.
type Dispatcher struct {
	pool     *pool.Pool
	mu       sync.Mutex
	pending  []chunk
	inflight map[string]chunk
	groups   map[string]*TaskGroup
	Results  chan ChunkResult
}

func New(p *pool.Pool) *Dispatcher {
	d := &Dispatcher{
		pool:     p,
		inflight: make(map[string]chunk),
		groups:   make(map[string]*TaskGroup),
		Results:  make(chan ChunkResult, 512),
	}
	go d.run()
	return d
}

func (d *Dispatcher) SubmitCountTask(n int64) string {
	taskID := fmt.Sprintf("task-%d", time.Now().UnixNano())

	var chunks []chunk
	for start := int64(0); start < n; start += ChunkSize {
		end := start + ChunkSize
		if end > n {
			end = n
		}
		chunks = append(chunks, chunk{
			id:     fmt.Sprintf("%s:c%d", taskID, start/ChunkSize),
			taskID: taskID,
			start:  start,
			end:    end,
		})
	}

	d.mu.Lock()
	d.pending = append(d.pending, chunks...)
	d.groups[taskID] = &TaskGroup{
		ID:        taskID,
		Total:     len(chunks),
		startedAt: time.Now(),
	}
	d.mu.Unlock()

	log.Printf("[dispatcher] task %s  n=%d  chunks=%d  chunk_size=%d",
		taskID, n, len(chunks), ChunkSize)

	d.dispatchAll()
	return taskID
}

func (d *Dispatcher) WorkerReady() { d.dispatchAll() }

func (d *Dispatcher) Requeue(orphanedIDs []string) {
	if len(orphanedIDs) == 0 {
		return
	}
	d.mu.Lock()
	var front []chunk
	for _, id := range orphanedIDs {
		if c, ok := d.inflight[id]; ok {
			front = append(front, c)
			delete(d.inflight, id)
			log.Printf("[dispatcher] requeued orphaned chunk %s", id)
		}
	}
	d.pending = append(front, d.pending...)
	d.mu.Unlock()
	d.dispatchAll()
}

func (d *Dispatcher) run() {
	for res := range d.Results {
		d.mu.Lock()
		c, exists := d.inflight[res.ChunkID]
		if exists {
			delete(d.inflight, res.ChunkID)
		}
		g := d.groups[c.taskID]
		d.mu.Unlock()

		d.pool.CompleteTask(res.WorkerID, res.ChunkID, res.Error == "")

		if !exists || g == nil {
			log.Printf("[dispatcher] result for unknown chunk %s — ignored", res.ChunkID)
			d.dispatchAll()
			continue
		}

		if res.Error != "" {
			atomic.AddInt64(&g.failed, 1)
			log.Printf("[dispatcher] FAIL chunk=%-30s worker=%-10s err=%s",
				res.ChunkID, res.WorkerID, res.Error)
			d.mu.Lock()
			d.pending = append(d.pending, c)
			d.mu.Unlock()
		} else {
			total := atomic.AddInt64(&g.totalCount, res.Count)
			done := atomic.AddInt64(&g.completed, 1)

			log.Printf("[dispatcher] OK   chunk=%-30s worker=%-10s count=%-8d  %d/%d  (%dms)",
				res.ChunkID, res.WorkerID, res.Count, done, g.Total, res.DurationMs)

			if int(done) == g.Total {
				elapsed := time.Since(g.startedAt)
				log.Printf(
					"\n========================================\n"+
						"  TASK COMPLETE: %s\n"+
						"  total iterations : %d\n"+
						"  wall time        : %s\n"+
						"  throughput       : %.0f iter/s\n"+
						"========================================\n",
					g.ID, total, elapsed.Round(time.Millisecond),
					float64(total)/elapsed.Seconds(),
				)
			}
		}

		d.dispatchAll()
	}
}

func (d *Dispatcher) dispatchAll() {
	for d.tryDispatch() {
	}
}

func (d *Dispatcher) tryDispatch() bool {
	d.mu.Lock()

	if len(d.pending) == 0 {
		d.mu.Unlock()
		return false
	}

	c := d.pending[0]

	snap, ok := d.pool.GetAvailableWorker(c.id)
	if !ok {
		d.mu.Unlock()
		return false
	}

	d.pending = d.pending[1:]
	d.inflight[c.id] = c
	d.mu.Unlock()

	payload, _ := json.Marshal(shared.TaskAssignPayload{
		TaskID:  c.taskID,
		ChunkID: c.id,
		Start:   c.start,
		End:     c.end,
	})
	if err := d.pool.Send(snap.ID, shared.Message{
		Type:    shared.MsgTaskAssign,
		Payload: payload,
	}); err != nil {
		log.Printf("[dispatcher] send failed for worker %s: %v — re-queuing %s", snap.ID, err, c.id)
		d.mu.Lock()
		delete(d.inflight, c.id)
		d.pending = append([]chunk{c}, d.pending...)
		d.mu.Unlock()
		d.pool.Unregister(snap.ID)
		return true
	}

	log.Printf("[dispatcher] >> chunk=%-30s [%7d,%7d)  worker=%s",
		c.id, c.start, c.end, snap.ID)
	return true
}
