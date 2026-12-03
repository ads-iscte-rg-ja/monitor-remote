package appwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"monitor-remote/internal/models"
	"monitor-remote/internal/validation"
)

var (
	started = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	now     = started.Add(time.Hour)
)

type fakeStore struct {
	instances []models.AppInstance
	listErr   error
	endErr    map[int64]error
	refuse    bool // the instance was closed or renewed meanwhile
	ends      []models.InstanceEnd
}

func (s *fakeStore) RunningInstances(context.Context) ([]models.AppInstance, error) {
	return s.instances, s.listErr
}

func (s *fakeStore) EndInstance(_ context.Context, end models.InstanceEnd) (bool, error) {
	if err := s.endErr[end.Instance.ID]; err != nil {
		return false, err
	}
	if s.refuse {
		return false, nil
	}
	s.ends = append(s.ends, end)
	return true, nil
}

type fixedProcesses map[int64]Liveness

func (p fixedProcesses) Liveness(instance models.AppInstance) Liveness { return p[instance.ID] }

type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logs) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

// instance renewed its 10 s lease beatAgo before now.
func instance(id int64, beatAgo time.Duration) models.AppInstance {
	return models.AppInstance{ID: id, AppName: "api", Environment: "prod", PID: 4242, Lease: 10 * time.Second,
		StartedAt: started, LastBeatAt: now.Add(-beatAgo)}
}

func newWatcher(t *testing.T, store *fakeStore, processes Processes) (*Watcher, *logs) {
	t.Helper()
	var out logs
	w := New(store, filepath.Join(t.TempDir(), "buffer.db"), processes, out.printf)
	w.now = func() time.Time { return now }
	w.started = started // the agent has been up since the instances started
	return w, &out
}

// writeCrash leaves a crash output written age before now.
func writeCrash(t *testing.T, w *Watcher, id int64, output string, age time.Duration) string {
	t.Helper()
	path := crashFile(w.crashDir, id)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(output), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
		t.Fatal(err)
	}
	return path
}

func eventMeta(t *testing.T, event models.ErrorLog) eventMetadata {
	t.Helper()
	var meta eventMetadata
	if err := json.Unmarshal(event.Metadata, &meta); err != nil {
		t.Fatal(err)
	}
	return meta
}

// validEvent checks the event as the sender will before delivering it.
func validEvent(t *testing.T, event models.ErrorLog) {
	t.Helper()
	event.ID = 1
	if err := validation.ErrorLog(event, now); err != nil {
		t.Fatalf("the event would be quarantined: %v", err)
	}
}

const panicOutput = "panic: boom\n\ngoroutine 7 [running]:\nmain.work()\n\t/app/main.go:12 +0x25\n"

func TestCrashOfAGoneProcessIsReportedWithItsStackTrace(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}}
	w, out := newWatcher(t, store, fixedProcesses{1: Gone})
	path := writeCrash(t, w, 1, panicOutput, 0)

	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.ends) != 1 {
		t.Fatalf("want 1 end, got %d", len(store.ends))
	}
	end := store.ends[0]
	event := end.Event
	if end.State != models.InstanceCrashed || !end.EndedAt.Equal(now) || event.Level != validation.LevelPanic {
		t.Fatalf("want a crashed instance and a PANIC event, got %s / %s", end.State, event.Level)
	}
	if event.Message != "application crashed: panic: boom" || event.StackTrace == nil || *event.StackTrace != panicOutput {
		t.Fatalf("crash not reported as written: message=%q", event.Message)
	}
	if event.AppName != "api" || event.Environment != "prod" || !event.CreatedAt.Equal(now) {
		t.Fatalf("event identity or time wrong: %+v", event)
	}
	if meta := eventMeta(t, event); meta.Kind != models.EventAppCrash || meta.InstanceID != 1 || meta.PID != 4242 ||
		meta.LastBeatAt != now.Add(-time.Second).Format(time.RFC3339Nano) || meta.Truncated {
		t.Fatalf("metadata: %+v", meta)
	}
	validEvent(t, event)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a reported crash output must be removed (stat err: %v)", err)
	}
	if !strings.Contains(out.all(), "PANIC instance 1 of api/prod (pid 4242) is crashed") {
		t.Fatalf("the agent log must name the event, got %q", out.all())
	}
}

func TestFatalErrorWithoutAPanicLineKeepsTheStackAsDiagnostic(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}}
	w, _ := newWatcher(t, store, fixedProcesses{1: Gone})
	writeCrash(t, w, 1, "\ngoroutine 21 [running]:\ninternal/sync.fatal({0x6bcec1})\n", 0)

	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.ends) != 1 || store.ends[0].Event.Message != "application crashed: fatal runtime error (see the stack trace)" {
		t.Fatalf("unexpected ends: %+v", store.ends)
	}
}

func TestCrashOutputIsReportedOnlyWhenComplete(t *testing.T) {
	for _, test := range []struct {
		name     string
		liveness Liveness
		beatAgo  time.Duration
		age      time.Duration
		want     bool
	}{
		{"process still alive, still writing", Alive, time.Second, time.Minute, false},
		{"process alive but lease expired", Alive, 31 * time.Second, 0, true},
		{"process not visible, written just now", Unknown, time.Second, 0, false},
		{"process not visible, unchanged for a while", Unknown, time.Second, crashSettle, true},
		{"process not visible, lease expired", Unknown, 31 * time.Second, 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeStore{instances: []models.AppInstance{instance(1, test.beatAgo)}}
			w, _ := newWatcher(t, store, fixedProcesses{1: test.liveness})
			writeCrash(t, w, 1, panicOutput, test.age)
			if err := w.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := len(store.ends) == 1 && store.ends[0].State == models.InstanceCrashed; got != test.want {
				t.Fatalf("crashed=%v, want %v (ends %+v)", got, test.want, store.ends)
			}
		})
	}
}

func TestLostInstances(t *testing.T) {
	for _, test := range []struct {
		name       string
		liveness   Liveness
		beatAgo    time.Duration
		wantReason string
	}{
		{"process gone without a crash output", Gone, time.Second, "process_gone"},
		{"lease just within three periods", Unknown, 29 * time.Second, ""},
		{"lease exactly three periods", Unknown, 30 * time.Second, ""},
		{"lease expired", Unknown, 31 * time.Second, "lease_expired"},
		{"alive with a fresh lease", Alive, time.Second, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeStore{instances: []models.AppInstance{instance(1, test.beatAgo)}}
			w, _ := newWatcher(t, store, fixedProcesses{1: test.liveness})
			if err := w.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			if test.wantReason == "" {
				if len(store.ends) != 0 {
					t.Fatalf("a living instance was ended: %+v", store.ends)
				}
				return
			}
			if len(store.ends) != 1 {
				t.Fatalf("want 1 end, got %d", len(store.ends))
			}
			end := store.ends[0]
			if end.State != models.InstanceLost || end.Event.Level != validation.LevelCritical || end.Event.StackTrace != nil {
				t.Fatalf("want a lost instance and a CRITICAL event, got %s / %s", end.State, end.Event.Level)
			}
			if meta := eventMeta(t, end.Event); meta.Kind != models.EventAppLost || meta.Reason != test.wantReason {
				t.Fatalf("metadata: %+v", meta)
			}
			if test.wantReason == "lease_expired" && end.Event.Message != "application instance lost: no lease renewal for 31s" {
				t.Fatalf("message: %q", end.Event.Message)
			}
			validEvent(t, end.Event)
		})
	}
}

func TestAnInstanceThatWasNotEndedKeepsItsCrashOutput(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}, refuse: true}
	w, out := newWatcher(t, store, fixedProcesses{1: Gone})
	path := writeCrash(t, w, 1, panicOutput, 0)
	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the crash output is not reported yet and must stay: %v", err)
	}
	if out.all() != "" {
		t.Fatalf("nothing happened, nothing to log: %q", out.all())
	}
}

func TestOneFailingInstanceDoesNotStopTheOthers(t *testing.T) {
	store := &fakeStore{
		instances: []models.AppInstance{instance(1, time.Minute), instance(2, time.Minute)},
		endErr:    map[int64]error{1: errors.New("database is locked")},
	}
	w, _ := newWatcher(t, store, fixedProcesses{})
	err := w.Check(context.Background())
	if err == nil || !strings.Contains(err.Error(), "instance 1 (api): database is locked") {
		t.Fatalf("want the failure of instance 1, got %v", err)
	}
	if len(store.ends) != 1 || store.ends[0].Instance.ID != 2 {
		t.Fatalf("instance 2 must still be ended: %+v", store.ends)
	}
}

func TestListFailureIsReturned(t *testing.T) {
	w, _ := newWatcher(t, &fakeStore{listErr: errors.New("disk I/O error")}, fixedProcesses{})
	if err := w.Check(context.Background()); err == nil {
		t.Fatal("want error, got nil")
	}
}

func TestUnreadableCrashOutputStillLetsTheLeaseDecide(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Minute)}}
	w, _ := newWatcher(t, store, fixedProcesses{})
	// A directory where the file should be cannot be read as a crash output.
	if err := os.MkdirAll(crashFile(w.crashDir, 1), 0o700); err != nil {
		t.Fatal(err)
	}
	err := w.Check(context.Background())
	if err == nil || !strings.Contains(err.Error(), "crash output") {
		t.Fatalf("want the read failure reported, got %v", err)
	}
	if len(store.ends) != 1 || store.ends[0].State != models.InstanceLost {
		t.Fatalf("the expired lease must still end the instance: %+v", store.ends)
	}
}

func TestLongCrashOutputIsTruncatedToAValidRecord(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}}
	w, _ := newWatcher(t, store, fixedProcesses{1: Gone})
	long := "panic: " + strings.Repeat("é", 2000) + "\n\n" + strings.Repeat("goroutine 1 [running]:\nmain.f()\n", 5000)
	writeCrash(t, w, 1, long, 0)
	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := store.ends[0].Event
	if len(*event.StackTrace) > maxStackTrace || !strings.HasSuffix(*event.StackTrace, truncated) {
		t.Fatalf("stack trace not truncated: %d bytes", len(*event.StackTrace))
	}
	if !eventMeta(t, event).Truncated || !strings.HasSuffix(event.Message, "...") {
		t.Fatalf("truncation not reported: message=%d bytes", len(event.Message))
	}
	validEvent(t, event)
}

func TestCrashTimeComesFromTheCrashOutput(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}}
	w, _ := newWatcher(t, store, fixedProcesses{1: Gone})
	writeCrash(t, w, 1, panicOutput, 3*time.Second)
	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := store.ends[0].Event.CreatedAt; !got.Equal(now.Add(-3 * time.Second)) {
		t.Fatalf("want the time the runtime wrote the crash, got %v", got)
	}
}

func TestRunChecksAtStartAndStopsWithTheContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &fakeStore{listErr: errors.New("disk I/O error")}
	w, _ := newWatcher(t, store, fixedProcesses{})
	logged := make(chan string, 1)
	w.logf = func(format string, args ...any) { logged <- fmt.Sprintf(format, args...) }
	done := make(chan struct{})
	go func() { Run(ctx, w, time.Hour); close(done) }()
	select {
	case line := <-logged:
		if !strings.Contains(line, "application watch: disk I/O error") {
			t.Fatalf("unexpected log line %q", line)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first check did not run at start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop with the context")
	}
}

func TestCrashOutputWithInvalidUTF8BecomesAValidRecord(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}}
	w, _ := newWatcher(t, store, fixedProcesses{1: Gone})
	writeCrash(t, w, 1, "panic: bad \xff\xfe value\n\ngoroutine 1 [running]:\n", 0)
	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := store.ends[0].Event
	if event.Message != "application crashed: panic: bad ? value" {
		t.Fatalf("message: %q", event.Message)
	}
	validEvent(t, event)
}

// Central's database refuses NUL in text: left in, it would block delivery.
func TestCrashOutputWithNULBecomesAValidRecord(t *testing.T) {
	store := &fakeStore{instances: []models.AppInstance{instance(1, time.Second)}}
	w, _ := newWatcher(t, store, fixedProcesses{1: Gone})
	writeCrash(t, w, 1, "panic: bad \x00 value\n\ngoroutine 1 [running]:\n\x00\n", 0)
	if err := w.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := store.ends[0].Event
	if event.Message != "application crashed: panic: bad ? value" || strings.ContainsRune(*event.StackTrace, 0) {
		t.Fatalf("message %q, stack %q", event.Message, *event.StackTrace)
	}
	validEvent(t, event)
}

// While the agent was stopped nobody could renew: after its restart, every
// instance has three leases to renew before it counts as lost.
func TestAnAgentRestartIsNotMistakenForLostInstances(t *testing.T) {
	for _, test := range []struct {
		name       string
		upFor      time.Duration
		liveness   Liveness
		wantReason string
	}{
		{"just restarted, process not visible", 5 * time.Second, Unknown, ""},
		{"up for three leases without a renewal", 31 * time.Second, Unknown, "lease_expired"},
		{"just restarted, process gone", 5 * time.Second, Gone, "process_gone"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeStore{instances: []models.AppInstance{instance(1, time.Hour)}}
			w, _ := newWatcher(t, store, fixedProcesses{1: test.liveness})
			w.started = now.Add(-test.upFor)
			if err := w.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			if test.wantReason == "" {
				if len(store.ends) != 0 {
					t.Fatalf("an instance was ended because the agent was down: %+v", store.ends)
				}
				return
			}
			if len(store.ends) != 1 || eventMeta(t, store.ends[0].Event).Reason != test.wantReason {
				t.Fatalf("want %s, got %+v", test.wantReason, store.ends)
			}
		})
	}
}
