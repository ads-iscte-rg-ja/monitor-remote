package repository_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"monitor-remote/internal/models"
	"monitor-remote/internal/repository"
)

var instanceStart = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

// registerInstance writes a running instance the way the SDK does (ADR-0024).
func registerInstance(t *testing.T, db *sql.DB, app string, ticks any, lastBeat time.Time) int64 {
	t.Helper()
	result, err := db.Exec(`INSERT INTO app_instances(app_name,environment,pid,process_start_ticks,pid_namespace,sdk_name,sdk_version,lease_seconds,started_at,last_beat_at)
		VALUES(?,'prod',4242,?,'pid:[1]','go','0.3.0',10,?,?)`, app, ticks, instanceStart.Format(time.RFC3339Nano), lastBeat.UTC().Format(time.RFC3339Nano))
	if err != nil {
		t.Fatal(err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func instanceState(t *testing.T, db *sql.DB, id int64) (string, sql.NullString) {
	t.Helper()
	var state string
	var endedAt sql.NullString
	if err := db.QueryRow("SELECT state, ended_at FROM app_instances WHERE id=?", id).Scan(&state, &endedAt); err != nil {
		t.Fatal(err)
	}
	return state, endedAt
}

func countRows(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRunningInstancesListsOnlyRunningOnes(t *testing.T) {
	db, repo := prepareQueue(t)
	beat := instanceStart.Add(time.Minute + 123456789*time.Nanosecond)
	withTicks := registerInstance(t, db, "api", 777, beat)
	withoutTicks := registerInstance(t, db, "worker", nil, beat)
	stopped := registerInstance(t, db, "old", nil, beat)
	if _, err := db.Exec("UPDATE app_instances SET state='stopped', ended_at=? WHERE id=?", beat.Format(time.RFC3339Nano), stopped); err != nil {
		t.Fatal(err)
	}

	instances, err := repo.RunningInstances(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(instances) != 2 || instances[0].ID != withTicks || instances[1].ID != withoutTicks {
		t.Fatalf("want the two running instances in order, got %+v", instances)
	}
	got := instances[0]
	if got.AppName != "api" || got.Environment != "prod" || got.PID != 4242 || got.Lease != 10*time.Second {
		t.Fatalf("fields not read: %+v", got)
	}
	if got.ProcessStartTicks == nil || *got.ProcessStartTicks != 777 || got.PIDNamespace == nil || *got.PIDNamespace != "pid:[1]" {
		t.Fatalf("process identity not read: %+v", got)
	}
	if !got.StartedAt.Equal(instanceStart) || !got.LastBeatAt.Equal(beat) {
		t.Fatalf("times not read: started=%v beat=%v", got.StartedAt, got.LastBeatAt)
	}
	if instances[1].ProcessStartTicks != nil {
		t.Fatal("a NULL start time must stay nil")
	}
}

func TestRunningInstancesRejectsACorruptLease(t *testing.T) {
	db, repo := prepareQueue(t)
	id := registerInstance(t, db, "api", nil, instanceStart)
	if _, err := db.Exec("UPDATE app_instances SET last_beat_at='yesterday' WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RunningInstances(context.Background()); err == nil {
		t.Fatal("want error, got nil")
	}
}

func lostEnd(instance models.AppInstance, at time.Time) models.InstanceEnd {
	return models.InstanceEnd{
		Instance: instance, State: models.InstanceLost, EndedAt: at,
		Event: models.ErrorLog{AppName: instance.AppName, Environment: instance.Environment, Level: "CRITICAL",
			Message: "application instance lost", CreatedAt: at, Metadata: json.RawMessage(`{"kind":"app_lost"}`)},
	}
}

func runningInstance(t *testing.T, repo *repository.QueueRepository) models.AppInstance {
	t.Helper()
	instances, err := repo.RunningInstances(context.Background())
	if err != nil || len(instances) != 1 {
		t.Fatalf("want one running instance, got %d (err %v)", len(instances), err)
	}
	return instances[0]
}

func TestEndInstanceEndsAndQueuesTheEventTogether(t *testing.T) {
	db, repo := prepareQueue(t)
	ctx := context.Background()
	id := registerInstance(t, db, "api", nil, instanceStart)
	instance := runningInstance(t, repo)
	at := instanceStart.Add(time.Minute)

	ended, err := repo.EndInstance(ctx, lostEnd(instance, at))
	if err != nil || !ended {
		t.Fatalf("EndInstance: ended=%v err=%v", ended, err)
	}
	if state, endedAt := instanceState(t, db, id); state != "lost" || endedAt.String != at.Format(time.RFC3339Nano) {
		t.Fatalf("state=%s ended_at=%v", state, endedAt)
	}
	if n := countRows(t, db, `SELECT COUNT(*) FROM error_logs e JOIN delivery_status d ON d.record_type='error_log' AND d.record_id=e.id
		WHERE e.level='CRITICAL' AND e.app_name='api' AND d.sent_at IS NULL`); n != 1 {
		t.Fatalf("want 1 queued event, got %d", n)
	}

	// A second pass finds it no longer running: one death, one event.
	if ended, err := repo.EndInstance(ctx, lostEnd(instance, at)); err != nil || ended {
		t.Fatalf("an ended instance must not end again: ended=%v err=%v", ended, err)
	}
	if n := countRows(t, db, "SELECT COUNT(*) FROM error_logs"); n != 1 {
		t.Fatalf("want 1 event, got %d", n)
	}
}

func TestEndInstanceLosesToARenewalOrAClose(t *testing.T) {
	db, repo := prepareQueue(t)
	ctx := context.Background()
	renewed := registerInstance(t, db, "renewed", nil, instanceStart)
	instance := runningInstance(t, repo)
	if _, err := db.Exec("UPDATE app_instances SET last_beat_at=? WHERE id=?", instanceStart.Add(time.Second).Format(time.RFC3339Nano), renewed); err != nil {
		t.Fatal(err)
	}
	if ended, err := repo.EndInstance(ctx, lostEnd(instance, instanceStart)); err != nil || ended {
		t.Fatalf("a renewed lease must win: ended=%v err=%v", ended, err)
	}
	if _, err := db.Exec("UPDATE app_instances SET state='stopped', ended_at=? WHERE id=?", instanceStart.Format(time.RFC3339Nano), renewed); err != nil {
		t.Fatal(err)
	}
	if ended, err := repo.EndInstance(ctx, lostEnd(instance, instanceStart)); err != nil || ended {
		t.Fatalf("a Close must win: ended=%v err=%v", ended, err)
	}
	if n := countRows(t, db, "SELECT COUNT(*) FROM error_logs"); n != 0 {
		t.Fatalf("no event for a living or closed instance, got %d", n)
	}
}

func TestEndInstanceIsAtomic(t *testing.T) {
	db, repo := prepareQueue(t)
	id := registerInstance(t, db, "api", nil, instanceStart)
	instance := runningInstance(t, repo)
	if _, err := db.Exec(`CREATE TRIGGER fail_queue BEFORE INSERT ON delivery_status
		BEGIN SELECT RAISE(ABORT, 'injected queue failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.EndInstance(context.Background(), lostEnd(instance, instanceStart)); err == nil {
		t.Fatal("queue failure was ignored")
	}
	if state, _ := instanceState(t, db, id); state != "running" {
		t.Fatalf("an end without its event would never be reported: state=%s", state)
	}
	if n := countRows(t, db, "SELECT COUNT(*) FROM error_logs"); n != 0 {
		t.Fatalf("want no event, got %d", n)
	}
}

func TestEndInstanceRejectsOtherStates(t *testing.T) {
	_, repo := prepareQueue(t)
	end := lostEnd(models.AppInstance{ID: 1}, instanceStart)
	end.State = "stopped"
	if _, err := repo.EndInstance(context.Background(), end); err == nil {
		t.Fatal("only remote's end states are allowed")
	}
}

func TestCleanupEndedInstancesKeepsRunningAndRecentOnes(t *testing.T) {
	db, repo := prepareQueue(t)
	ctx := context.Background()
	now := instanceStart.Add(30 * 24 * time.Hour)
	running := registerInstance(t, db, "running", nil, instanceStart)
	old := registerInstance(t, db, "old", nil, instanceStart)
	recent := registerInstance(t, db, "recent", nil, instanceStart)
	for id, endedAt := range map[int64]time.Time{old: now.AddDate(0, 0, -8), recent: now.AddDate(0, 0, -6)} {
		if _, err := db.Exec("UPDATE app_instances SET state='crashed', ended_at=? WHERE id=?", endedAt.Format(time.RFC3339Nano), id); err != nil {
			t.Fatal(err)
		}
	}

	if removed, err := repo.CleanupEndedInstances(ctx, 0, 100, now); err != nil || removed != 0 {
		t.Fatalf("retention 0 disables cleanup: removed=%d err=%v", removed, err)
	}
	removed, err := repo.CleanupEndedInstances(ctx, 7, 100, now)
	if err != nil || removed != 1 {
		t.Fatalf("want 1 removed, got %d (err %v)", removed, err)
	}
	if n := countRows(t, db, "SELECT COUNT(*) FROM app_instances WHERE id IN (?,?)", running, recent); n != 2 {
		t.Fatalf("running and recent instances must stay, got %d", n)
	}
	if _, err := repo.CleanupEndedInstances(ctx, 7, 0, now); err == nil {
		t.Fatal("invalid policy accepted")
	}
}

func TestInstanceRegistrationRenewalAndClose(t *testing.T) {
	db, repo := prepareQueue(t)
	ctx := context.Background()
	ticks, namespace := int64(5), "pid:[2]"
	id, err := repo.RegisterInstance(ctx, models.AppInstance{AppName: "api", Environment: "prod", PID: 7,
		ProcessStartTicks: &ticks, PIDNamespace: &namespace, SDKName: "go", SDKVersion: "0.3.0", Lease: 10 * time.Second}, instanceStart)
	if err != nil {
		t.Fatal(err)
	}
	got := runningInstance(t, repo)
	if got.ID != id || got.SDKName != "go" || got.SDKVersion != "0.3.0" || !got.LastBeatAt.Equal(instanceStart) || *got.PIDNamespace != namespace {
		t.Fatalf("registered instance not read back: %+v", got)
	}
	if live, err := repo.LiveInstance(ctx, id); err != nil || live.AppName != "api" || live.Environment != "prod" {
		t.Fatalf("LiveInstance: %+v %v", live, err)
	}

	later := instanceStart.Add(time.Minute)
	if err := repo.RenewInstance(ctx, id, later); err != nil {
		t.Fatal(err)
	}
	if got := runningInstance(t, repo); !got.LastBeatAt.Equal(later) {
		t.Fatalf("lease not renewed: %v", got.LastBeatAt)
	}
	if err := repo.CloseInstance(ctx, id, later); err != nil {
		t.Fatal(err)
	}
	if state, endedAt := instanceState(t, db, id); state != "stopped" || !endedAt.Valid {
		t.Fatalf("state=%s ended=%v", state, endedAt)
	}
	for name, err := range map[string]error{
		"renew":   repo.RenewInstance(ctx, id, later),
		"close":   repo.CloseInstance(ctx, id, later),
		"unknown": repo.RenewInstance(ctx, 999, later),
	} {
		if !errors.Is(err, repository.ErrInstanceNotFound) {
			t.Fatalf("%s of an ended or unknown instance: want ErrInstanceNotFound, got %v", name, err)
		}
	}
	if _, err := repo.LiveInstance(ctx, id); !errors.Is(err, repository.ErrInstanceNotFound) {
		t.Fatalf("an ended instance is not live: %v", err)
	}
}

func TestSaveInstanceLogQueuesEachSequenceOnce(t *testing.T) {
	db, repo := prepareQueue(t)
	ctx := context.Background()
	id := registerInstance(t, db, "api", nil, instanceStart)
	entry := func() *models.ErrorLog {
		return &models.ErrorLog{AppName: "api", Environment: "prod", Level: "ERROR", Message: "boom", CreatedAt: instanceStart}
	}
	for _, step := range []struct {
		sequence      int64
		wantDuplicate bool
	}{{1, false}, {1, true}, {4, false}, {2, true}} {
		duplicate, err := repo.SaveInstanceLog(ctx, id, step.sequence, entry())
		if err != nil || duplicate != step.wantDuplicate {
			t.Fatalf("sequence %d: duplicate=%v err=%v", step.sequence, duplicate, err)
		}
	}
	if logs, queued := countRows(t, db, "SELECT COUNT(*) FROM error_logs"), countRows(t, db, "SELECT COUNT(*) FROM delivery_status"); logs != 2 || queued != 2 {
		t.Fatalf("logs=%d queued=%d, want 2 each", logs, queued)
	}
	if last := countRows(t, db, "SELECT last_sequence FROM app_instances WHERE id=?", id); last != 4 {
		t.Fatalf("last_sequence=%d, want 4", last)
	}
	if _, err := repo.SaveInstanceLog(ctx, id, 0, entry()); err == nil {
		t.Fatal("sequence 0 accepted")
	}
	if _, err := repo.SaveInstanceLog(ctx, 999, 1, entry()); !errors.Is(err, repository.ErrInstanceNotFound) {
		t.Fatalf("unknown instance: %v", err)
	}
}

func TestSaveInstanceLogIsAtomic(t *testing.T) {
	db, repo := prepareQueue(t)
	id := registerInstance(t, db, "api", nil, instanceStart)
	if _, err := db.Exec(`CREATE TRIGGER fail_queue BEFORE INSERT ON delivery_status
		BEGIN SELECT RAISE(ABORT, 'injected queue failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.SaveInstanceLog(context.Background(), id, 1,
		&models.ErrorLog{AppName: "api", Environment: "prod", Level: "ERROR", Message: "boom"}); err == nil {
		t.Fatal("queue failure was ignored")
	}
	if logs, last := countRows(t, db, "SELECT COUNT(*) FROM error_logs"), countRows(t, db, "SELECT last_sequence FROM app_instances WHERE id=?", id); logs != 0 || last != 0 {
		t.Fatalf("a failed log must not consume its sequence: logs=%d last=%d", logs, last)
	}
}

// A buffer that fails (closed here) makes every instance operation fail with an
// error, never with a false "not found" or a false success.
func TestInstanceOperationsReportBufferFailures(t *testing.T) {
	db, repo := prepareQueue(t)
	ctx := context.Background()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	entry := &models.ErrorLog{AppName: "api", Environment: "prod", Level: "ERROR", Message: "boom"}
	_, registerErr := repo.RegisterInstance(ctx, models.AppInstance{AppName: "api", Environment: "prod", PID: 1, SDKName: "go", SDKVersion: "0.3.0", Lease: time.Second}, instanceStart)
	_, liveErr := repo.LiveInstance(ctx, 1)
	_, saveErr := repo.SaveInstanceLog(ctx, 1, 1, entry)
	_, listErr := repo.RunningInstances(ctx)
	_, cleanupErr := repo.CleanupEndedInstances(ctx, 7, 10, instanceStart)
	_, endErr := repo.EndInstance(ctx, lostEnd(models.AppInstance{ID: 1}, instanceStart))
	for name, err := range map[string]error{
		"register": registerErr, "renew": repo.RenewInstance(ctx, 1, instanceStart), "close": repo.CloseInstance(ctx, 1, instanceStart),
		"live": liveErr, "save log": saveErr, "list": listErr, "cleanup": cleanupErr, "end": endErr,
	} {
		if err == nil || errors.Is(err, repository.ErrInstanceNotFound) {
			t.Fatalf("%s on a failed buffer: want a plain error, got %v", name, err)
		}
	}
}

func TestSaveInstanceLogFailsWhenTheSequenceCannotAdvance(t *testing.T) {
	db, repo := prepareQueue(t)
	id := registerInstance(t, db, "api", nil, instanceStart)
	if _, err := db.Exec(`CREATE TRIGGER fail_sequence BEFORE UPDATE OF last_sequence ON app_instances
		BEGIN SELECT RAISE(ABORT, 'injected sequence failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.SaveInstanceLog(context.Background(), id, 1,
		&models.ErrorLog{AppName: "api", Environment: "prod", Level: "ERROR", Message: "boom"}); err == nil {
		t.Fatal("sequence failure was ignored")
	}
	if logs := countRows(t, db, "SELECT COUNT(*) FROM error_logs"); logs != 0 {
		t.Fatalf("a log whose sequence did not advance must not stay: %d", logs)
	}
}
