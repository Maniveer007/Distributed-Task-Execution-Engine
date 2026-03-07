package status

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"distribution/server/pool"
)

type workerJSON struct {
	ID             string          `json:"id"`
	Status         string          `json:"status"`
	Capabilities   []string        `json:"capabilities"`
	MaxConcurrency int             `json:"max_concurrency"`
	AssignedTasks  int             `json:"assigned_tasks"`
	Stats          pool.LoadStats  `json:"stats"`
	Uptime         string          `json:"uptime"`
	LastHeartbeat  string          `json:"last_heartbeat"`
}

type workerCounts struct {
	Total int `json:"total"`
	Idle  int `json:"idle"`
	Busy  int `json:"busy"`
}

type statusJSON struct {
	ServerID  string       `json:"server_id"`
	Uptime    string       `json:"uptime"`
	Workers   workerCounts `json:"workers"`
	List      []workerJSON `json:"list"`
	Timestamp time.Time    `json:"timestamp"`
}

// Handler serves the pool state as JSON at /status.
func Handler(p *pool.Pool, serverID string, startedAt time.Time) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshots := p.Snapshot() // already sorted by ID

		counts := workerCounts{Total: len(snapshots)}
		list := make([]workerJSON, 0, len(snapshots))
		for _, s := range snapshots {
			switch s.Status {
			case pool.StatusIdle:
				counts.Idle++
			case pool.StatusBusy:
				counts.Busy++
			}
			list = append(list, workerJSON{
				ID:             s.ID,
				Status:         string(s.Status),
				Capabilities:   s.Capabilities,
				MaxConcurrency: s.MaxConcurrency,
				AssignedTasks:  s.AssignedTasks,
				Stats:          s.Stats,
				Uptime:         roundDuration(time.Since(s.RegisteredAt)),
				LastHeartbeat:  roundDuration(time.Since(s.LastHeartbeat)) + " ago",
			})
		}

		resp := statusJSON{
			ServerID:  serverID,
			Uptime:    roundDuration(time.Since(startedAt)),
			Workers:   counts,
			List:      list,
			Timestamp: time.Now().UTC(),
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(resp)
	})
}

// PrintTable writes a formatted worker table to stdout.
func PrintTable(p *pool.Pool) {
	snapshots := p.Snapshot()

	if len(snapshots) == 0 {
		fmt.Println("[status] no workers connected")
		return
	}

	const (
		colID   = 18
		colStat = 6
		colTask = 10
		colCaps = 22
		colHB   = 10
	)
	sep := strings.Repeat("-", colID+colStat+colTask+colCaps+colHB+14)

	fmt.Printf("\n%s\n", sep)
	fmt.Printf("  %-*s  %-*s  %-*s  %-*s  %s\n",
		colID, "WORKER ID",
		colStat, "STATUS",
		colTask, "TASKS",
		colCaps, "CAPABILITIES",
		"LAST HB",
	)
	fmt.Printf("%s\n", sep)

	for _, s := range snapshots {
		caps := strings.Join(s.Capabilities, ",")
		if len(caps) > colCaps {
			caps = caps[:colCaps-1] + "…"
		}
		tasks := fmt.Sprintf("%d/%d", s.AssignedTasks, s.MaxConcurrency)
		fmt.Printf("  %-*s  %-*s  %-*s  %-*s  %s\n",
			colID, s.ID,
			colStat, string(s.Status),
			colTask, tasks,
			colCaps, caps,
			roundDuration(time.Since(s.LastHeartbeat))+" ago",
		)
	}
	fmt.Printf("%s\n  total=%d  idle=%d  busy=%d\n\n",
		sep,
		len(snapshots),
		countStatus(snapshots, pool.StatusIdle),
		countStatus(snapshots, pool.StatusBusy),
	)
}

func countStatus(ss []pool.WorkerSnapshot, st pool.WorkerStatus) int {
	n := 0
	for _, s := range ss {
		if s.Status == st {
			n++
		}
	}
	return n
}

func roundDuration(d time.Duration) string {
	switch {
	case d < time.Second:
		return "<1s"
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	default:
		return fmt.Sprintf("%dm%ds", int(d.Minutes()), int(d.Seconds())%60)
	}
}
