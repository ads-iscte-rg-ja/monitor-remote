package agentapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"monitor-remote/internal/database"
	"monitor-remote/internal/models"
	"monitor-remote/internal/repository"
)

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

type agent struct {
	client agentv1.AgentServiceClient
	db     *sql.DB
	dir    string
	logs   *logs
}

// startAgent serves store (the real buffer when nil) on a socket in a temp dir
// and returns a client, as an SDK would connect.
func startAgent(t *testing.T, store Store) agent {
	t.Helper()
	dir := t.TempDir()
	a := agent{dir: dir, logs: &logs{}}
	if store == nil {
		db, err := database.Open(filepath.Join(dir, "buffer.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		a.db, store = db, repository.NewQueueRepository(db)
	}
	socket := filepath.Join(dir, "agent.sock")
	listener, err := Listen(socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, listener, New(store, filepath.Join(dir, "crash"), a.logs.printf)) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	a.client = agentv1.NewAgentServiceClient(conn)
	return a
}

func validRegistration() *agentv1.RegisterRequest {
	ticks, namespace := int64(777), "pid:[1]"
	return &agentv1.RegisterRequest{
		AppName: " api ", Environment: " prod ", LeaseSeconds: 10, CrashOutput: true,
		Process: &agentv1.Process{Pid: 4242, StartTicks: &ticks, PidNamespace: &namespace},
		Sdk:     &agentv1.Sdk{Name: "go", Version: "0.3.0"},
	}
}

func (a agent) register(t *testing.T) int64 {
	t.Helper()
	resp, err := a.client.Register(context.Background(), validRegistration())
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetInstanceId()
}

func (a agent) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := a.db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (a agent) state(t *testing.T, id int64) string {
	t.Helper()
	var state string
	if err := a.db.QueryRow("SELECT state FROM app_instances WHERE id=?", id).Scan(&state); err != nil {
		t.Fatal(err)
	}
	return state
}

func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

func TestRegisterStoresTheInstanceAndPointsToItsCrashFile(t *testing.T) {
	a := startAgent(t, nil)
	resp, err := a.client.Register(context.Background(), validRegistration())
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetInstanceId() != 1 || resp.GetCrashOutputPath() != filepath.Join(a.dir, "crash", "1.log") {
		t.Fatalf("unexpected response: %+v", resp)
	}
	var app, env, sdkName, sdkVersion, namespace, state string
	var pid, lease int
	var ticks int64
	err = a.db.QueryRow(`SELECT app_name,environment,sdk_name,sdk_version,pid_namespace,state,pid,lease_seconds,process_start_ticks
		FROM app_instances WHERE id=1`).Scan(&app, &env, &sdkName, &sdkVersion, &namespace, &state, &pid, &lease, &ticks)
	if err != nil {
		t.Fatal(err)
	}
	if app != "api" || env != "prod" || sdkName != "go" || sdkVersion != "0.3.0" || namespace != "pid:[1]" ||
		state != "running" || pid != 4242 || lease != 10 || ticks != 777 {
		t.Fatalf("instance not stored as registered: %s %s %s %s %s %s %d %d %d", app, env, sdkName, sdkVersion, namespace, state, pid, lease, ticks)
	}
	if !strings.Contains(a.logs.all(), "instance 1 of api/prod registered (pid 4242, sdk go 0.3.0)") {
		t.Fatalf("the agent log must name the instance: %q", a.logs.all())
	}

	req := validRegistration()
	req.CrashOutput, req.Process.StartTicks, req.Process.PidNamespace = false, nil, nil
	resp, err = a.client.Register(context.Background(), req)
	if err != nil || resp.GetCrashOutputPath() != "" {
		t.Fatalf("no crash output asked, none given: %+v %v", resp, err)
	}
}

func TestRegisterRefusesInvalidRequests(t *testing.T) {
	a := startAgent(t, nil)
	for _, test := range []struct {
		name   string
		change func(*agentv1.RegisterRequest)
	}{
		{"missing app", func(r *agentv1.RegisterRequest) { r.AppName = " " }},
		{"environment too long", func(r *agentv1.RegisterRequest) { r.Environment = strings.Repeat("e", 101) }},
		{"NUL in app", func(r *agentv1.RegisterRequest) { r.AppName = "api\x00" }},
		{"no process", func(r *agentv1.RegisterRequest) { r.Process = nil }},
		{"lease too short", func(r *agentv1.RegisterRequest) { r.LeaseSeconds = 0 }},
		{"lease too long", func(r *agentv1.RegisterRequest) { r.LeaseSeconds = 301 }},
		{"no sdk", func(r *agentv1.RegisterRequest) { r.Sdk = nil }},
		{"sdk version too long", func(r *agentv1.RegisterRequest) { r.Sdk.Version = strings.Repeat("9", 51) }},
		{"PID namespace too long", func(r *agentv1.RegisterRequest) { ns := strings.Repeat("n", 101); r.Process.PidNamespace = &ns }},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := validRegistration()
			test.change(req)
			_, err := a.client.Register(context.Background(), req)
			wantCode(t, err, codes.InvalidArgument)
		})
	}
	if n := a.count(t, "SELECT COUNT(*) FROM app_instances"); n != 0 {
		t.Fatalf("refused registrations must not be stored, got %d", n)
	}
}

func logRequest(id, sequence int64) *agentv1.LogRequest {
	return &agentv1.LogRequest{InstanceId: id, Sequence: sequence, Level: agentv1.Level_LEVEL_ERROR, Message: "boom"}
}

func TestLogQueuesEachSequenceOnce(t *testing.T) {
	a := startAgent(t, nil)
	id := a.register(t)
	ctx := context.Background()
	stack, created := "main.go:12", time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
	req := logRequest(id, 1)
	req.StackTrace, req.MetadataJson, req.CreatedAt, req.Level = &stack, `{"route":"/orders"}`, timestamppb.New(created), agentv1.Level_LEVEL_PANIC

	if resp, err := a.client.Log(ctx, req); err != nil || resp.GetDuplicate() {
		t.Fatalf("first send: %+v %v", resp, err)
	}
	var app, env, level, message, storedStack, metadata, createdAt string
	var pending int
	err := a.db.QueryRow(`SELECT e.app_name,e.environment,e.level,e.message,e.stack_trace,e.metadata,e.created_at,
		(SELECT COUNT(*) FROM delivery_status d WHERE d.record_type='error_log' AND d.record_id=e.id AND d.sent_at IS NULL)
		FROM error_logs e`).Scan(&app, &env, &level, &message, &storedStack, &metadata, &createdAt, &pending)
	if err != nil {
		t.Fatal(err)
	}
	if app != "api" || env != "prod" || level != "PANIC" || message != "boom" || storedStack != stack ||
		metadata != `{"route":"/orders"}` || createdAt != created.Format(time.RFC3339Nano) || pending != 1 {
		t.Fatalf("log not stored as sent: %s %s %s %s %s %s %s %d", app, env, level, message, storedStack, metadata, createdAt, pending)
	}

	// A resend after a timeout is a duplicate.
	if resp, err := a.client.Log(ctx, logRequest(id, 1)); err != nil || !resp.GetDuplicate() {
		t.Fatalf("resend of 1: %+v %v", resp, err)
	}
	// A gap is fine: sequences only have to grow.
	if resp, err := a.client.Log(ctx, logRequest(id, 5)); err != nil || resp.GetDuplicate() {
		t.Fatalf("sequence 5: %+v %v", resp, err)
	}
	if resp, err := a.client.Log(ctx, logRequest(id, 3)); err != nil || !resp.GetDuplicate() {
		t.Fatalf("sequence 3 after 5: %+v %v", resp, err)
	}
	if n := a.count(t, "SELECT COUNT(*) FROM error_logs"); n != 2 {
		t.Fatalf("want 2 logs, got %d", n)
	}
	var metadataDefault string
	if err := a.db.QueryRow("SELECT metadata FROM error_logs WHERE id=2").Scan(&metadataDefault); err != nil || metadataDefault != "{}" {
		t.Fatalf("missing metadata must default to {}: %q %v", metadataDefault, err)
	}
}

func TestLogRefusesWhatCouldNeverBeDelivered(t *testing.T) {
	a := startAgent(t, nil)
	id := a.register(t)
	long := strings.Repeat("s", 65537)
	for _, test := range []struct {
		name   string
		change func(*agentv1.LogRequest)
	}{
		{"sequence zero", func(r *agentv1.LogRequest) { r.Sequence = 0 }},
		{"unspecified level", func(r *agentv1.LogRequest) { r.Level = agentv1.Level_LEVEL_UNSPECIFIED }},
		{"unknown level", func(r *agentv1.LogRequest) { r.Level = 99 }},
		{"blank message", func(r *agentv1.LogRequest) { r.Message = " " }},
		{"message too long", func(r *agentv1.LogRequest) { r.Message = strings.Repeat("x", 16385) }},
		{"stack trace too long", func(r *agentv1.LogRequest) { r.StackTrace = &long }},
		{"metadata not JSON", func(r *agentv1.LogRequest) { r.MetadataJson = "{" }},
		{"NUL in message", func(r *agentv1.LogRequest) { r.Message = "boom\x00" }},
		{"NUL escape in metadata", func(r *agentv1.LogRequest) { r.MetadataJson = `{"k":"\u0000"}` }},
		{"metadata too long", func(r *agentv1.LogRequest) { r.MetadataJson = `"` + strings.Repeat("m", 32767) + `"` }},
		{"event in the future", func(r *agentv1.LogRequest) { r.CreatedAt = timestamppb.New(time.Now().Add(time.Hour)) }},
		{"event time out of range", func(r *agentv1.LogRequest) { r.CreatedAt = &timestamppb.Timestamp{Seconds: -1 << 62} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := logRequest(id, 1)
			test.change(req)
			_, err := a.client.Log(context.Background(), req)
			wantCode(t, err, codes.InvalidArgument)
		})
	}
	if n := a.count(t, "SELECT COUNT(*) FROM error_logs"); n != 0 {
		t.Fatalf("refused logs must not be stored, got %d", n)
	}
	// A refused record does not consume its sequence.
	if resp, err := a.client.Log(context.Background(), logRequest(id, 1)); err != nil || resp.GetDuplicate() {
		t.Fatalf("sequence 1 after refusals: %+v %v", resp, err)
	}
}

func TestInstanceLifecycle(t *testing.T) {
	a := startAgent(t, nil)
	ctx := context.Background()
	id := a.register(t)

	_, err := a.client.Log(ctx, logRequest(999, 1))
	wantCode(t, err, codes.NotFound)
	_, err = a.client.Renew(ctx, &agentv1.RenewRequest{InstanceId: 999})
	wantCode(t, err, codes.NotFound)

	// appwatch declared it lost; a renewal and a log prove it is alive.
	if _, err := a.db.Exec("UPDATE app_instances SET state='lost', ended_at='2026-01-01T00:00:00Z', last_beat_at='2026-01-01T00:00:00Z' WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.Log(ctx, logRequest(id, 1)); err != nil {
		t.Fatalf("a lost instance that logs is alive: %v", err)
	}
	if _, err := a.client.Renew(ctx, &agentv1.RenewRequest{InstanceId: id}); err != nil {
		t.Fatal(err)
	}
	if state := a.state(t, id); state != "running" {
		t.Fatalf("renewal must revive a lost instance, state=%s", state)
	}
	var beat string
	if err := a.db.QueryRow("SELECT last_beat_at FROM app_instances WHERE id=?", id).Scan(&beat); err != nil || beat <= "2026-01-01T00:00:00Z" {
		t.Fatalf("lease not renewed: %q %v", beat, err)
	}

	if _, err := a.client.Close(ctx, &agentv1.CloseRequest{InstanceId: id}); err != nil {
		t.Fatal(err)
	}
	if state := a.state(t, id); state != "stopped" {
		t.Fatalf("state=%s, want stopped", state)
	}
	_, err = a.client.Close(ctx, &agentv1.CloseRequest{InstanceId: id})
	wantCode(t, err, codes.NotFound)
	_, err = a.client.Log(ctx, logRequest(id, 2))
	wantCode(t, err, codes.NotFound)
	_, err = a.client.Renew(ctx, &agentv1.RenewRequest{InstanceId: id})
	wantCode(t, err, codes.NotFound)
}

type brokenStore struct{ err error }

func (b brokenStore) RegisterInstance(context.Context, models.AppInstance, time.Time) (int64, error) {
	return 0, b.err
}
func (b brokenStore) RenewInstance(context.Context, int64, time.Time) error { return b.err }
func (b brokenStore) CloseInstance(context.Context, int64, time.Time) error { return b.err }
func (b brokenStore) LiveInstance(context.Context, int64) (models.AppInstance, error) {
	return models.AppInstance{AppName: "api", Environment: "prod"}, nil
}
func (b brokenStore) SaveInstanceLog(context.Context, int64, int64, *models.ErrorLog) (bool, error) {
	return false, b.err
}

func TestBufferFailuresAreTransientForTheClient(t *testing.T) {
	a := startAgent(t, brokenStore{err: errors.New("disk I/O error")})
	ctx := context.Background()
	_, err := a.client.Register(ctx, validRegistration())
	wantCode(t, err, codes.Unavailable)
	_, err = a.client.Log(ctx, logRequest(1, 1))
	wantCode(t, err, codes.Unavailable)
	_, err = a.client.Renew(ctx, &agentv1.RenewRequest{InstanceId: 1})
	wantCode(t, err, codes.Unavailable)
	if !strings.Contains(a.logs.all(), "agent API: register: disk I/O error") {
		t.Fatalf("the cause must be in the agent log, not sent to the client: %q", a.logs.all())
	}
	if strings.Contains(status.Convert(err).Message(), "disk") {
		t.Fatal("internal details leaked to the client")
	}

	for _, test := range []struct {
		err  error
		want codes.Code
	}{{context.Canceled, codes.Canceled}, {context.DeadlineExceeded, codes.DeadlineExceeded}} {
		b := startAgent(t, brokenStore{err: test.err})
		_, err := b.client.Close(ctx, &agentv1.CloseRequest{InstanceId: 1})
		wantCode(t, err, test.want)
	}
}

func TestListenReplacesOnlyAStaleSocket(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "run", "agent.sock")
	first, err := Listen(socket)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(socket)
	if err != nil || info.Mode().Perm() != 0o660 {
		t.Fatalf("socket mode: %v %v", info, err)
	}
	// A crash leaves the socket file behind: the next start replaces it.
	first.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = first.Close()
	second, err := Listen(socket)
	if err != nil {
		t.Fatalf("a stale socket must be replaced: %v", err)
	}
	_ = second.Close()

	regular := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(regular, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Listen(regular); err == nil {
		t.Fatal("a regular file must never be replaced")
	}
	if data, err := os.ReadFile(regular); err != nil || string(data) != "data" {
		t.Fatal("the regular file was changed")
	}
}

func TestPrepareCrashDirIsSharedWithTheAgentGroup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "buffer.db.crash")
	if err := PrepareCrashDir(dir); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode()&fs.ModeSetgid == 0 || info.Mode().Perm() != 0o770 {
		t.Fatalf("crash directory mode %v, want setgid 0770", info.Mode())
	}
	if err := PrepareCrashDir(filepath.Join(dir, "x\x00")); err == nil {
		t.Fatal("an invalid path must fail")
	}
}

func TestServeStopsWithTheContextAndRemovesTheSocket(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "agent.sock")
	listener, err := Listen(socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, listener, New(brokenStore{}, t.TempDir(), t.Logf)) }()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not stop")
	}
	if _, err := os.Stat(socket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the socket must be removed on stop (stat err: %v)", err)
	}
}

func TestListenAndPrepareCrashDirReportUnusablePaths(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Listen(filepath.Join(file, "agent.sock")); err == nil {
		t.Fatal("a socket under a regular file must fail")
	}
	if _, err := Listen(filepath.Join(dir, strings.Repeat("s", 120))); err == nil {
		t.Fatal("a path too long for a socket address must fail")
	}
	if err := PrepareCrashDir(filepath.Join(file, "crash")); err == nil {
		t.Fatal("a crash directory under a regular file must fail")
	}
}
