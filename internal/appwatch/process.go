package appwatch

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"monitor-remote/internal/models"
)

// Liveness is what this agent can tell about an instance's process.
type Liveness int

const (
	// Unknown: the process is not visible from here (another PID namespace,
	// such as another container, or no /proc). Only the lease decides.
	Unknown Liveness = iota
	// Alive: the same process (PID and start time) is running.
	Alive
	// Gone: the process exited, is a zombie, or its PID now names another process.
	Gone
)

// Processes reports the liveness of an instance's process.
type Processes interface {
	Liveness(models.AppInstance) Liveness
}

// ProcFS reads a Linux /proc. Namespace is this agent's PID namespace; a PID
// is meaningful only within the namespace the SDK recorded with it.
type ProcFS struct {
	Root      string
	Namespace string
}

// SystemProcesses is the /proc of this host as seen by this agent. Without a
// readable namespace every process is Unknown, and the lease alone decides.
func SystemProcesses() ProcFS {
	namespace, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		namespace = ""
	}
	return ProcFS{Root: "/proc", Namespace: namespace}
}

// Liveness checks /proc/<pid>/stat: its absence, a zombie or a different start
// time mean that the registered process is gone.
func (p ProcFS) Liveness(instance models.AppInstance) Liveness {
	if p.Namespace == "" || instance.PIDNamespace == nil || *instance.PIDNamespace != p.Namespace || instance.PID <= 0 {
		return Unknown
	}
	stat, err := os.ReadFile(filepath.Join(p.Root, strconv.Itoa(instance.PID), "stat"))
	if errors.Is(err, os.ErrNotExist) {
		return Gone
	}
	if err != nil {
		return Unknown
	}
	state, ticks, ok := parseStat(string(stat))
	if !ok {
		return Unknown
	}
	if state == "Z" || state == "X" {
		return Gone
	}
	if instance.ProcessStartTicks != nil && ticks != *instance.ProcessStartTicks {
		return Gone // the PID was reused
	}
	return Alive
}

// parseStat reads the state (field 3) and start time (field 22) of a
// /proc/<pid>/stat line, counting after the command name's last ')'.
func parseStat(stat string) (string, int64, bool) {
	end := strings.LastIndexByte(stat, ')')
	if end < 0 {
		return "", 0, false
	}
	fields := strings.Fields(stat[end+1:])
	const startTimeField = 22 - 3 // fields[0] is field 3
	if len(fields) <= startTimeField {
		return "", 0, false
	}
	ticks, err := strconv.ParseInt(fields[startTimeField], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return fields[0], ticks, true
}
