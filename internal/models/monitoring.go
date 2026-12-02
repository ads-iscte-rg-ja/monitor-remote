package models

import (
	"encoding/json"
	"time"
)

type MachineStat struct {
	ID          int64
	CPUPercent  float64
	RAMUsedMB   float64
	RAMTotalMB  float64
	DiskUsedGB  float64
	DiskTotalGB float64
	CollectedAt time.Time
}

type ErrorLog struct {
	ID          int64
	AppName     string
	Environment string
	Level       string
	Message     string
	StackTrace  *string
	Metadata    json.RawMessage
	CreatedAt   time.Time
}

type DeliveryStatus struct {
	ID               int64
	RecordType       string
	RecordID         int64
	QueuedAt         time.Time
	SentAt           *time.Time
	QuarantineReason *string
	AttemptCount     int
	LastAttemptAt    *time.Time
}

const (
	RecordTypeMachineStat = "machine_stat"
	RecordTypeErrorLog    = "error_log"
)

// BufferStatus is a snapshot of the local buffer, reported to central with the
// statistics (ADR-0010). DroppedByKind holds the cumulative drops of ADR-0009.
type BufferStatus struct {
	ObservedAt              time.Time
	Pending                 int64
	Quarantined             int64
	OldestPendingAgeSeconds int64
	DeliveryPaused          bool
	SizeBytes               int64
	DroppedByKind           map[string]int64
}

// AppInstance is an application registered by an SDK through the agent API for
// failure detection (ADR-0024, ADR-0026). ProcessStartTicks and PIDNamespace
// are nil where /proc is absent; SDKName and SDKVersion identify the client.
type AppInstance struct {
	ID                int64
	AppName           string
	Environment       string
	PID               int
	ProcessStartTicks *int64
	PIDNamespace      *string
	SDKName           string
	SDKVersion        string
	Lease             time.Duration
	StartedAt         time.Time
	LastBeatAt        time.Time
}

// States of an application instance; only a running one is watched.
const (
	InstanceRunning = "running"
	InstanceStopped = "stopped"
	InstanceCrashed = "crashed"
	InstanceLost    = "lost"
)

// Event kinds in the metadata of the logs that report an instance's death.
const (
	EventAppCrash = "app_crash"
	EventAppLost  = "app_lost"
)

// InstanceEnd ends a running instance and records the log that reports it.
// The end applies only if the instance is still running with the lease that was
// read (LastBeatAt), so a renewal or a Close in between wins.
type InstanceEnd struct {
	Instance AppInstance
	State    string
	Event    ErrorLog
	EndedAt  time.Time
}
