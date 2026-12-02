package validation

// Limits of an error log, in bytes: the agent API refuses a record above them
// before it enters the buffer, and the sender quarantines one that is already
// there. The agent contract (monitor-api agent.proto) states the same values;
// the SDKs do not repeat them (ADR-0026).
const (
	MaxAppNameBytes     = 200
	MaxEnvironmentBytes = 100
	MaxMessageBytes     = 16384
	MaxStackTraceBytes  = 65536
	MaxMetadataBytes    = 32768
)
