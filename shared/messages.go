package shared

import "time"

type MessageType string

const (
	MsgRegister     MessageType = "REGISTER"
	MsgRegisterAck  MessageType = "REGISTER_ACK"
	MsgHeartbeat    MessageType = "HEARTBEAT"
	MsgHeartbeatAck MessageType = "HEARTBEAT_ACK"
	MsgDisconnect   MessageType = "DISCONNECT"
	MsgTaskAssign   MessageType = "TASK_ASSIGN"   // Phase 3+
	MsgTaskResult   MessageType = "TASK_RESULT"   // Phase 5+
)

// Message is the envelope that wraps all wire traffic.
// Type identifies the message; Payload is JSON-encoded per-type data.
type Message struct {
	Type    MessageType `json:"type"`
	Payload []byte      `json:"payload"`
}

type RegisterPayload struct {
	WorkerID          string        `json:"worker_id"`
	Capabilities      []string      `json:"capabilities"`
	MaxConcurrency    int           `json:"max_concurrency"`
	HeartbeatInterval time.Duration `json:"heartbeat_interval"`
}

type RegisterAckPayload struct {
	WorkerID string `json:"worker_id"`
	ServerID string `json:"server_id"`
	Success  bool   `json:"success"`
	Message  string `json:"message"`
}

type HeartbeatPayload struct {
	WorkerID  string    `json:"worker_id"`
	Timestamp time.Time `json:"timestamp"`
	TaskCount int       `json:"task_count"`
}

type HeartbeatAckPayload struct {
	Timestamp time.Time `json:"timestamp"`
}

type DisconnectPayload struct {
	WorkerID string `json:"worker_id"`
	Reason   string `json:"reason"`
}

// TaskAssignPayload is sent server → worker for each chunk of work.
type TaskAssignPayload struct {
	TaskID  string `json:"task_id"`  // parent task
	ChunkID string `json:"chunk_id"` // unique chunk identifier
	Start   int64  `json:"start"`    // inclusive
	End     int64  `json:"end"`      // exclusive; iterations = End - Start
}

// TaskResultPayload is sent worker → server after executing a chunk.
type TaskResultPayload struct {
	ChunkID    string `json:"chunk_id"`
	WorkerID   string `json:"worker_id"`
	Count      int64  `json:"count"`
	Error      string `json:"error,omitempty"`
	DurationMs int64  `json:"duration_ms"`
}
