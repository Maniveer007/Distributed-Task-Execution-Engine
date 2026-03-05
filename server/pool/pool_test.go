package pool

import (
	"fmt"
	"testing"
	"time"
)

// register is a helper that adds a fake worker (nil conn is fine for unit tests).
func register(p *Pool, id string, caps []string, maxConcurrency int) {
	p.Register(id, caps, maxConcurrency, nil)
}

// ── Round-robin ────────────────────────────────────────────────────────────

func TestRoundRobin(t *testing.T) {
	p := New()
	register(p, "alpha", nil, 4)
	register(p, "beta", nil, 4)
	register(p, "gamma", nil, 4)

	// Sorted order: alpha, beta, gamma — expect that cycle.
	want := []string{"alpha", "beta", "gamma", "alpha", "beta", "gamma"}
	for i, id := range want {
		snap, ok := p.GetAvailableWorker(fmt.Sprintf("task-%d", i))
		if !ok {
			t.Fatalf("call %d: expected worker, got none", i)
		}
		if snap.ID != id {
			t.Errorf("call %d: got %s, want %s", i, snap.ID, id)
		}
	}
}

// ── Capacity enforcement ───────────────────────────────────────────────────

func TestCapacityEnforcement(t *testing.T) {
	p := New()
	register(p, "solo", nil, 2) // max 2 concurrent tasks

	snap1, ok := p.GetAvailableWorker("t1")
	if !ok || snap1.AssignedTasks != 1 {
		t.Fatalf("first assign: got ok=%v assigned=%d", ok, snap1.AssignedTasks)
	}

	snap2, ok := p.GetAvailableWorker("t2")
	if !ok || snap2.AssignedTasks != 2 {
		t.Fatalf("second assign: got ok=%v assigned=%d", ok, snap2.AssignedTasks)
	}
	if snap2.Status != StatusBusy {
		t.Errorf("at capacity: expected BUSY, got %s", snap2.Status)
	}

	// Third assign must be rejected — worker is at capacity.
	_, ok = p.GetAvailableWorker("t3")
	if ok {
		t.Error("should not get a worker when all are at capacity")
	}
}

// ── IDLE ↔ BUSY transitions ────────────────────────────────────────────────

func TestIdleBusyTransitions(t *testing.T) {
	p := New()
	register(p, "w1", nil, 1) // max 1 task → BUSY the moment one is assigned

	snap, _ := p.GetAvailableWorker("task-a")
	if snap.Status != StatusBusy {
		t.Errorf("after assign: expected BUSY, got %s", snap.Status)
	}

	// Complete successfully → back to IDLE.
	p.CompleteTask("w1", "task-a", true)

	snaps := p.Snapshot()
	if len(snaps) != 1 {
		t.Fatalf("expected 1 worker snapshot, got %d", len(snaps))
	}
	if snaps[0].Status != StatusIdle {
		t.Errorf("after complete: expected IDLE, got %s", snaps[0].Status)
	}
	if snaps[0].Stats.TotalCompleted != 1 || snaps[0].Stats.TotalFailed != 0 {
		t.Errorf("unexpected stats: %+v", snaps[0].Stats)
	}
}

func TestFailedTaskCountsAsFailed(t *testing.T) {
	p := New()
	register(p, "w1", nil, 2)

	p.GetAvailableWorker("task-ok")
	p.GetAvailableWorker("task-fail")

	p.CompleteTask("w1", "task-ok", true)
	p.CompleteTask("w1", "task-fail", false)

	s := p.Snapshot()[0]
	if s.Stats.TotalCompleted != 1 || s.Stats.TotalFailed != 1 {
		t.Errorf("stats mismatch: %+v", s.Stats)
	}
}

// ── Reaper ────────────────────────────────────────────────────────────────

func TestReaperRemovesDeadWorker(t *testing.T) {
	p := New()
	register(p, "stale", nil, 4)

	// Assign a couple of tasks so they show up as orphaned.
	p.GetAvailableWorker("orphan-1")
	p.GetAvailableWorker("orphan-2")

	// Back-date the heartbeat.
	p.mu.Lock()
	p.workers["stale"].lastHeartbeat = time.Now().Add(-30 * time.Second)
	p.mu.Unlock()

	dead, orphaned := p.Reap(10 * time.Second)

	if len(dead) != 1 || dead[0] != "stale" {
		t.Errorf("expected [stale] as dead, got %v", dead)
	}
	if len(orphaned) != 2 {
		t.Errorf("expected 2 orphaned tasks, got %d: %v", len(orphaned), orphaned)
	}
	if p.Count() != 0 {
		t.Errorf("pool should be empty after reap, got %d", p.Count())
	}
}

func TestReaperSkipsLiveWorker(t *testing.T) {
	p := New()
	register(p, "live", nil, 4)

	// Heartbeat is fresh — reaper must not remove it.
	dead, _ := p.Reap(10 * time.Second)
	if len(dead) != 0 {
		t.Errorf("live worker was incorrectly reaped: %v", dead)
	}
	if p.Count() != 1 {
		t.Errorf("expected 1 worker, got %d", p.Count())
	}
}

// ── Unregister ────────────────────────────────────────────────────────────

func TestUnregisterReturnsOrphanedTasks(t *testing.T) {
	p := New()
	register(p, "w", nil, 3)
	p.GetAvailableWorker("t1")
	p.GetAvailableWorker("t2")

	orphaned := p.Unregister("w")
	if len(orphaned) != 2 {
		t.Errorf("expected 2 orphaned tasks, got %d", len(orphaned))
	}
	if p.Count() != 0 {
		t.Errorf("expected empty pool after unregister")
	}
}

// ── Heartbeat drift detection ─────────────────────────────────────────────

func TestHeartbeatDriftLogged(t *testing.T) {
	// Just verify UpdateHeartbeat doesn't panic on an unknown worker or mismatch.
	p := New()
	register(p, "w", nil, 4)
	p.GetAvailableWorker("t1")

	// Client says 0 tasks but pool has 1 — drift. Should log but not crash.
	p.UpdateHeartbeat("w", 0)
	p.UpdateHeartbeat("unknown-worker", 5) // no-op
}

// ── No workers ────────────────────────────────────────────────────────────

func TestGetAvailableWorkerEmptyPool(t *testing.T) {
	p := New()
	_, ok := p.GetAvailableWorker("any")
	if ok {
		t.Error("expected false from empty pool")
	}
}
