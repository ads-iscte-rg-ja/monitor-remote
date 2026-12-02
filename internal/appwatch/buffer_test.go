package appwatch_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"monitor-remote/internal/appwatch"
	"monitor-remote/internal/database"
	"monitor-remote/internal/models"
	"monitor-remote/internal/repository"
)

type gone struct{}

func (gone) Liveness(models.AppInstance) appwatch.Liveness { return appwatch.Gone }

// TestACrashIsReportedOnceThroughTheBuffer runs the watcher on a real buffer:
// the instance row as the SDK writes it, the crash output where the SDK sends
// it, and the event queued for delivery like any other log.
func TestACrashIsReportedOnceThroughTheBuffer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "buffer.db")
	db, err := database.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	beat := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec(`INSERT INTO app_instances(app_name,environment,pid,sdk_name,sdk_version,lease_seconds,started_at,last_beat_at)
		VALUES('api','prod',4242,'go','0.3.0',10,?,?)`, beat, beat); err != nil {
		t.Fatal(err)
	}
	crashFile := filepath.Join(appwatch.CrashDir(path), "1.log")
	if err := os.MkdirAll(filepath.Dir(crashFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crashFile, []byte("panic: boom\n\ngoroutine 1 [running]:\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	w := appwatch.New(repository.NewQueueRepository(db), path, gone{}, t.Logf)
	for pass := 0; pass < 2; pass++ {
		if err := w.Check(context.Background()); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}

	var state, level, message, kind string
	var pending int
	err = db.QueryRow(`SELECT i.state, e.level, e.message, json_extract(e.metadata,'$.kind'),
		(SELECT COUNT(*) FROM delivery_status d WHERE d.record_type='error_log' AND d.record_id=e.id AND d.sent_at IS NULL)
		FROM app_instances i, error_logs e WHERE i.id=1`).Scan(&state, &level, &message, &kind, &pending)
	if err != nil {
		t.Fatal(err)
	}
	if state != "crashed" || level != "PANIC" || message != "application crashed: panic: boom" || kind != "app_crash" || pending != 1 {
		t.Fatalf("state=%s level=%s message=%q kind=%s pending=%d", state, level, message, kind, pending)
	}
	var events int
	if err := db.QueryRow("SELECT COUNT(*) FROM error_logs").Scan(&events); err != nil || events != 1 {
		t.Fatalf("two passes must report one death once: events=%d err=%v", events, err)
	}
}
