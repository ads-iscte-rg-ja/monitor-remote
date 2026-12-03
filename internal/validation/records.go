// Package validation defines the remote-side record checks. A future local RPC
// can apply the same checks before committing a record.
package validation

import (
	"encoding/json"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"monitor-remote/internal/models"
)

// RecordError is a record-specific failure. Its reason contains no payload or
// credentials and is safe to preserve with the quarantined delivery entry.
type RecordError struct {
	Reason   string
	SourceID int64
}

func (e *RecordError) Error() string { return e.Reason }
func Invalid(reason string) error    { return &RecordError{Reason: reason} }

func MachineStat(s models.MachineStat, now time.Time) error {
	if s.ID <= 0 {
		return Invalid("statistics source ID must be positive")
	}
	if !finite(s.CPUPercent) || s.CPUPercent < 0 || s.CPUPercent > 100 {
		return Invalid("CPU percent must be finite and between 0 and 100")
	}
	if !finite(s.RAMUsedMB) || !finite(s.RAMTotalMB) || s.RAMTotalMB <= 0 || s.RAMUsedMB < 0 || s.RAMUsedMB > s.RAMTotalMB {
		return Invalid("invalid RAM usage")
	}
	if !finite(s.DiskUsedGB) || !finite(s.DiskTotalGB) || s.DiskTotalGB <= 0 || s.DiskUsedGB < 0 || s.DiskUsedGB > s.DiskTotalGB {
		return Invalid("invalid disk usage")
	}
	return timestamp(s.CollectedAt, now)
}

// ErrorLog checks a buffered error before it is sent to central.
func ErrorLog(e models.ErrorLog, now time.Time) error {
	if e.ID <= 0 {
		return Invalid("error source ID must be positive")
	}
	return ErrorContent(e, now)
}

// Identity checks an application and environment name, as the SDKs send them.
func Identity(app, environment string) error {
	app, environment = strings.TrimSpace(app), strings.TrimSpace(environment)
	if app == "" || environment == "" {
		return Invalid("application and environment are required")
	}
	if len(app) > MaxAppNameBytes {
		return Invalid("application exceeds 200 bytes")
	}
	if len(environment) > MaxEnvironmentBytes {
		return Invalid("environment exceeds 100 bytes")
	}
	if !validUTF8(app, environment) {
		return Invalid("text is not valid UTF-8")
	}
	if hasNUL(app, environment) {
		return Invalid("text contains a NUL character")
	}
	return nil
}

// ErrorContent checks everything in an error except its source ID: the agent
// API applies it before an error enters the buffer, the sender before it
// leaves, so the SDKs need no copy of these rules (ADR-0026).
func ErrorContent(e models.ErrorLog, now time.Time) error {
	if err := Identity(e.AppName, e.Environment); err != nil {
		return err
	}
	if strings.TrimSpace(e.Message) == "" {
		return Invalid("application, environment, and message are required")
	}
	if len(e.Message) > MaxMessageBytes {
		return Invalid("message exceeds 16 KiB")
	}
	if e.StackTrace != nil && len(*e.StackTrace) > MaxStackTraceBytes {
		return Invalid("stack trace exceeds 64 KiB")
	}
	if len(e.Metadata) > MaxMetadataBytes {
		return Invalid("metadata exceeds 32 KiB")
	}
	if len(e.Metadata) > 0 && !json.Valid(e.Metadata) {
		return Invalid("metadata is not valid JSON")
	}
	if err := sendableText(e); err != nil {
		return err
	}
	if !ValidLevel(strings.ToUpper(strings.TrimSpace(e.Level))) {
		return Invalid("unsupported error severity")
	}
	return timestamp(e.CreatedAt, now)
}

func timestamp(value, now time.Time) error {
	if value.IsZero() {
		return Invalid("event timestamp is missing")
	}
	if value.Year() < 1 || value.Year() > 9999 {
		return Invalid("event timestamp is outside the supported range")
	}
	if value.After(now) {
		return Invalid("event timestamp is in the future")
	}
	return nil
}

func finite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }

// sendableText checks that the text of e can travel and be stored: gRPC
// marshals only UTF-8, and central's PostgreSQL refuses NUL and some JSON
// (storable.go). Either failure would block the whole batch on every retry.
func sendableText(e models.ErrorLog) error {
	stack := ""
	if e.StackTrace != nil {
		stack = *e.StackTrace
	}
	if !validUTF8(e.Message, stack, string(e.Metadata)) {
		return Invalid("text is not valid UTF-8")
	}
	if hasNUL(e.Message, stack) {
		return Invalid("text contains a NUL character")
	}
	if problem := storableJSON(e.Metadata); problem != "" {
		return Invalid(problem)
	}
	return nil
}

func validUTF8(values ...string) bool {
	for _, value := range values {
		if !utf8.ValidString(value) {
			return false
		}
	}
	return true
}
