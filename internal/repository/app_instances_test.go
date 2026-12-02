package repository_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"monitor-remote/internal/models"
	"monitor-remote/internal/repository"
)

var instanceStart = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

// registerInstance writes a running instance the way the SDK does (ADR-0024).
func registerInstance(t *testing.T, db *sql.DB, app string, ticks any, lastBeat time.Time) int64 {
	t.Helper()
	result, err := db.Exec(`INSERT INTO app_instances(app_name,environment,pid,process_start_ticks,pid_namespace,lease_seconds,started_at,last_beat_at)
		VALUES(?,'prod',4242,?,'pid:[1]',10,?,?)`, app, ticks, instanceStart.Format(time.RFC3339Nano), lastBeat.UTC().Format(time.RFC3339Nano))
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
