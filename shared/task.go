package shared

import "time"

type TaskState string

const (
	StatePending    TaskState = "PENDING"
	StateAssigned   TaskState = "ASSIGNED"
	StateInProgress TaskState = "IN_PROGRESS"
	StateDone       TaskState = "DONE"
	StateFailed     TaskState = "FAILED"
	StateTimedOut   TaskState = "TIMED_OUT"
)

type Task struct {
	ID         string        `json:"id"`
	Type       string        `json:"type"`
	Payload    []byte        `json:"payload"`
	Priority   int           `json:"priority"`
	Timeout    time.Duration `json:"timeout"`
	RetryLimit int           `json:"retry_limit"`
	State      TaskState     `json:"state"`
	CreatedAt  time.Time     `json:"created_at"`
}

type SubTask struct {
	ID       string `json:"id"`
	ParentID string `json:"parent_id"`
	Index    int    `json:"index"`
	Task     Task   `json:"task"`
}

type Result struct {
	TaskID   string        `json:"task_id"`
	WorkerID string        `json:"worker_id"`
	Output   []byte        `json:"output"`
	Error    string        `json:"error,omitempty"`
	Duration time.Duration `json:"duration"`
	Success  bool          `json:"success"`
}
