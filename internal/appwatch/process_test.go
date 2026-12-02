package appwatch

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"monitor-remote/internal/models"
)

// stat builds a /proc/<pid>/stat line with the given state and start time.
func stat(command, state string, startTicks int64) string {
	line := "4242 (" + command + ") " + state
	for field := 4; field < 22; field++ {
		line += " 0"
	}
	return line + " " + strconv.FormatInt(startTicks, 10) + " 0 0\n"
}

func fakeProc(t *testing.T, stats map[int]string) string {
	t.Helper()
	root := t.TempDir()
	for pid, content := range stats {
		dir := filepath.Join(root, strconv.Itoa(pid))
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestProcFSLiveness(t *testing.T) {
	root := fakeProc(t, map[int]string{
		10: stat("api", "S", 500),
		11: stat("odd) name (x", "R", 500),
		12: stat("api", "Z", 500),
		13: stat("api", "S", 999),
		14: "garbage",
	})
	procs := ProcFS{Root: root, Namespace: "pid:[1]"}
	ns, otherNS := "pid:[1]", "pid:[2]"
	ticks := int64(500)
	app := func(pid int, namespace *string, startTicks *int64) models.AppInstance {
		return models.AppInstance{ID: 1, PID: pid, PIDNamespace: namespace, ProcessStartTicks: startTicks}
	}
	for _, test := range []struct {
		name     string
		procs    ProcFS
		instance models.AppInstance
		want     Liveness
	}{
		{"same process", procs, app(10, &ns, &ticks), Alive},
		{"command name with parentheses", procs, app(11, &ns, &ticks), Alive},
		{"no start time recorded", procs, app(13, &ns, nil), Alive},
		{"exited", procs, app(99, &ns, &ticks), Gone},
		{"zombie", procs, app(12, &ns, &ticks), Gone},
		{"PID reused by another process", procs, app(13, &ns, &ticks), Gone},
		{"unreadable stat", procs, app(14, &ns, &ticks), Unknown},
		{"another PID namespace (container)", procs, app(99, &otherNS, &ticks), Unknown},
		{"namespace not recorded", procs, app(99, nil, &ticks), Unknown},
		{"agent without /proc", ProcFS{Root: root}, app(10, &ns, &ticks), Unknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.procs.Liveness(test.instance); got != test.want {
				t.Fatalf("got %v, want %v", got, test.want)
			}
		})
	}
}

func TestSystemProcessesSeesThisProcess(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("/proc is Linux-only")
	}
	procs := SystemProcesses()
	content, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		t.Fatal(err)
	}
	_, ticks, ok := parseStat(string(content))
	if !ok || procs.Namespace == "" {
		t.Fatalf("cannot read this process: ok=%v namespace=%q", ok, procs.Namespace)
	}
	self := models.AppInstance{PID: os.Getpid(), PIDNamespace: &procs.Namespace, ProcessStartTicks: &ticks}
	if got := procs.Liveness(self); got != Alive {
		t.Fatalf("this process must be alive, got %v", got)
	}
	other := ticks + 1
	self.ProcessStartTicks = &other
	if got := procs.Liveness(self); got != Gone {
		t.Fatalf("a different start time is another process, got %v", got)
	}
}
