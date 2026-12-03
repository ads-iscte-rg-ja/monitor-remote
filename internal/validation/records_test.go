package validation

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"monitor-remote/internal/models"
)

func TestErrorValidationRejectsUnsendableRecordsWithoutChangingThem(t *testing.T) {
	now := time.Now().UTC()
	for _, change := range []func(*models.ErrorLog){
		func(e *models.ErrorLog) { e.Message = strings.Repeat("x", 16385) },
		func(e *models.ErrorLog) { e.AppName = strings.Repeat("a", 201) },
		func(e *models.ErrorLog) { e.Environment = "" },
		func(e *models.ErrorLog) { e.Message = "  " },
		func(e *models.ErrorLog) { e.CreatedAt = now.Add(time.Hour) },
		func(e *models.ErrorLog) { e.CreatedAt = time.Time{} },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"broken"`) },
		// gRPC cannot marshal invalid UTF-8: it would block the batch forever.
		func(e *models.ErrorLog) { e.Message = "bad \xff bytes" },
		func(e *models.ErrorLog) { e.AppName = "app\xfe" },
		func(e *models.ErrorLog) { e.Environment = "test\xc3" },
		func(e *models.ErrorLog) { stack := "frame \xff"; e.StackTrace = &stack },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage("{\"k\":\"\xff\"}") },
		// Central's PostgreSQL refuses these: its insert would fail on every retry.
		func(e *models.ErrorLog) { e.Message = "bad \x00 byte" },
		func(e *models.ErrorLog) { e.AppName = "app\x00" },
		func(e *models.ErrorLog) { e.Environment = "te\x00st" },
		func(e *models.ErrorLog) { stack := "frame\x00"; e.StackTrace = &stack },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"k":"a\u0000b"}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"\u0000":1}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"k":"\ud800"}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"k":"\ud800x"}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"k":"\ud800𐀀"}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"k":"\udc00"}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"n":1e131072}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`[1E999999999999]`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"n":-1.5e-16383}`) },
		func(e *models.ErrorLog) { e.Metadata = json.RawMessage(`{"n":0.` + strings.Repeat("0", 16383) + `1}`) },
	} {
		e := models.ErrorLog{ID: 1, AppName: "app", Environment: "test", Level: "ERROR", Message: "failure", CreatedAt: now, Metadata: json.RawMessage(`{}`)}
		change(&e)
		original := e.Message
		var invalid *RecordError
		if err := ErrorLog(e, now); !errors.As(err, &invalid) {
			t.Fatal("invalid record accepted", err)
		}
		if e.Message != original {
			t.Fatal("record was rewritten")
		}
	}
}

// What PostgreSQL does store is still accepted, with the limits of numeric.
func TestErrorValidationAcceptsStorableText(t *testing.T) {
	now := time.Now().UTC()
	stack := "frame\n\tmain.go:1"
	for _, metadata := range []string{
		`{}`,
		`{"escaped":"\\u0000 is text, not a NUL"}`,
		`{"pair":"😀","plain":"é\n\"quoted\""}`,
		`{"n":[0,-0,12.5e-3,1E+3,1e131071,1e-16383,-12345678901234567890]}`,
		`{"nested":{"a":[true,false,null,"x"]}}`,
		`"a string"`,
	} {
		e := models.ErrorLog{ID: 1, AppName: "app", Environment: "test", Level: "ERROR", Message: "failure é",
			StackTrace: &stack, CreatedAt: now, Metadata: json.RawMessage(metadata)}
		if err := ErrorLog(e, now); err != nil {
			t.Fatalf("%s refused: %v", metadata, err)
		}
	}
}

func TestStatisticsValidation(t *testing.T) {
	now := time.Now().UTC()
	s := models.MachineStat{ID: 1, CPUPercent: 50, RAMUsedMB: 1, RAMTotalMB: 2, DiskUsedGB: 1, DiskTotalGB: 2, CollectedAt: now}
	if err := MachineStat(s, now); err != nil {
		t.Fatal(err)
	}
	s.CPUPercent = math.Inf(1)
	if err := MachineStat(s, now); err == nil {
		t.Fatal("infinite CPU accepted")
	}
	s.CPUPercent = 50
	s.RAMUsedMB = 3
	if err := MachineStat(s, now); err == nil {
		t.Fatal("impossible RAM usage accepted")
	}
}
