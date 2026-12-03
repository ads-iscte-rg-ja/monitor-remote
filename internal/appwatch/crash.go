package appwatch

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"monitor-remote/internal/validation"
)

// Limits of the crash report, within the record validation: the stack trace
// fits validation.MaxStackTraceBytes, the headline the message.
const (
	maxStackTrace = validation.MaxStackTraceBytes
	maxHeadline   = 1 << 10
	truncated     = "\n... (truncated)"
)

// CrashDir is where the SDK sends the runtime's crash output of each instance:
// <buffer path>.crash/<instance id>.log, the convention shared with the SDK
// (ADR-0024).
func CrashDir(bufferPath string) string { return bufferPath + ".crash" }

func crashFile(dir string, id int64) string {
	return filepath.Join(dir, strconv.FormatInt(id, 10)+".log")
}

// crash is what the runtime wrote before the process died.
type crash struct {
	output     string
	writtenAt  time.Time
	incomplete bool
}

// readCrash reads at most what fits in a stack trace. A missing or empty file
// is no crash.
func readCrash(path string) (crash, error) {
	file, err := os.Open(path) //nolint:gosec // G304: CrashDir of the buffer and a numeric instance ID
	if errors.Is(err, os.ErrNotExist) {
		return crash{}, nil
	}
	if err != nil {
		return crash{}, fmt.Errorf("open crash output: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return crash{}, fmt.Errorf("inspect crash output: %w", err)
	}
	limit := maxStackTrace - len(truncated)
	content, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil {
		return crash{}, fmt.Errorf("read crash output: %w", err)
	}
	result := crash{writtenAt: info.ModTime()}
	if len(content) > limit {
		content, result.incomplete = content[:limit], true
	}
	// A panic value may carry any bytes; the record must be UTF-8 without NUL
	// (validation). "?" replaces each invalid run, and each NUL, with one byte,
	// so the size never grows.
	result.output = strings.ReplaceAll(strings.ToValidUTF8(string(content), "?"), "\x00", "?")
	if result.incomplete {
		result.output += truncated
	}
	return result, nil
}

// headline is the panic line ("panic: ...") of the crash output. The runtime
// writes a fatal error's own line ("fatal error: ...") only to stderr, so
// without a panic line the stack trace is the diagnostic.
func (c crash) headline() string {
	scanner := bufio.NewScanner(strings.NewReader(c.output))
	scanner.Buffer(make([]byte, 0, 4096), maxStackTrace)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "fatal error: ") {
			if len(line) > maxHeadline {
				line = strings.ToValidUTF8(line[:maxHeadline], "") + "..."
			}
			return line
		}
	}
	return "fatal runtime error (see the stack trace)"
}
