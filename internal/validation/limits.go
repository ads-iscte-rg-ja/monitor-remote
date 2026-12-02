package validation

// Limits of an error log, in bytes. The SDKs check the same values before
// writing a record (ADR-0015): a test in each SDK reads them from this file, so
// a record the SDK accepts is never quarantined here for its size.
const (
	MaxAppNameBytes     = 200
	MaxEnvironmentBytes = 100
	MaxMessageBytes     = 16384
	MaxStackTraceBytes  = 65536
	MaxMetadataBytes    = 32768
)
