package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"monitor-remote/internal/agentapi"
	"monitor-remote/internal/appwatch"
	"monitor-remote/internal/bufferlimit"
	"monitor-remote/internal/collect"
	"monitor-remote/internal/config"
	"monitor-remote/internal/database"
	"monitor-remote/internal/repository"
	"monitor-remote/internal/requests"
	"monitor-remote/internal/sender"
)

func main() {
	logger := log.New(
		os.Stdout,
		"remote-agent: ",
		log.LstdFlags,
	)

	cfg, err := config.Load()
	if err != nil {
		logger.Fatalf(
			"load configuration: %v",
			err,
		)
	}

	db, err := database.Open(cfg.SQLitePath)
	if err != nil {
		logger.Fatalf(
			"open SQLite database: %v",
			err,
		)
	}
	defer db.Close()

	queueRepository := repository.NewQueueRepository(db)

	// The SDK names crash output files after the absolute buffer path (ADR-0024).
	bufferPath, err := filepath.Abs(cfg.SQLitePath)
	if err != nil {
		logger.Fatalf("resolve SQLite path: %v", err)
	}
	appWatcher := appwatch.New(queueRepository, bufferPath, appwatch.SystemProcesses(), logger.Printf)

	// The SDKs reach this agent through its API, never through the buffer (ADR-0026).
	crashDir := appwatch.CrashDir(bufferPath)
	if err := agentapi.PrepareCrashDir(crashDir); err != nil {
		logger.Fatalf("prepare crash output directory: %v", err)
	}
	agentListener, err := agentapi.Listen(cfg.AgentSocket)
	if err != nil {
		logger.Fatalf("open agent API: %v", err)
	}
	agentServer := agentapi.New(queueRepository, crashDir, logger.Printf)

	machineCollector := collect.NewMachineStatusCollector(
		cfg.DiskPath,
	)

	requestClient, err := requests.NewClient(
		cfg.CentralURL,
		cfg.HostAPIKey,
	)
	if err != nil {
		logger.Fatalf("create central client: %v", err)
	}
	defer func() { _ = requestClient.Close() }()

	deliverySender := sender.New(
		queueRepository,
		requestClient,
	)
	deliverySender.SetLogger(logger.Printf)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	logger.Printf(
		"agent started; agent API=%s; collection interval=%s; stats post interval=%s; error post interval=%s; app watch interval=%s; buffer limits=%d/%d MiB",
		cfg.AgentSocket,
		cfg.CollectionInterval,
		cfg.StatsPostInterval,
		cfg.ErrorPostInterval,
		cfg.AppWatchInterval,
		cfg.BufferMaxBytes>>20,
		cfg.BufferHardMaxBytes>>20,
	)

	collectAndStore := func() {
		stat, err := machineCollector.Collect(ctx)
		if err != nil {
			logger.Printf(
				"collect machine status: %v",
				err,
			)
			return
		}

		if err := queueRepository.SaveMachineStat(
			ctx,
			stat,
		); err != nil {
			logger.Printf(
				"save machine status: %v",
				err,
			)
			return
		}

		logger.Printf(
			"machine status stored locally: id=%d",
			stat.ID,
		)
		deliverySender.NotifyStatsQueued()
	}

	// Independent workers ensure slow HTTP delivery cannot stop collection or
	// prevent the other record category from being delivered.
	var workers sync.WaitGroup
	for _, run := range []func(){
		// Collects at start too, in its own worker: the first sample takes a CPU
		// measurement window and must not delay the agent API.
		func() { runPeriodic(ctx, cfg.CollectionInterval, true, collectAndStore) },
		func() {
			deliverySender.RunMachineStats(ctx, cfg.StatsPostInterval, func(err error) { logger.Printf("statistics delivery: %v", err) })
		},
		func() {
			deliverySender.RunErrorLogs(ctx, cfg.ErrorPostInterval, func(err error) { logger.Printf("error delivery: %v", err) })
		},
		func() { runCleanup(ctx, cfg, queueRepository, logger) },
		func() { appwatch.Run(ctx, appWatcher, cfg.AppWatchInterval) },
		func() {
			if err := agentapi.Serve(ctx, agentListener, agentServer); err != nil {
				logger.Printf("%v", err)
				stop() // without its API the agent cannot receive application logs
			}
		},
		func() { reloadOnSIGHUP(ctx, cfg, deliverySender) },
		func() {
			limits := repository.BufferLimits{Soft: cfg.BufferMaxBytes, Hard: cfg.BufferHardMaxBytes}
			bufferlimit.Run(ctx, queueRepository, limits, cfg.BufferCheckInterval, logger.Printf)
		},
	} {
		workers.Add(1)
		go func() { defer workers.Done(); run() }()
	}
	workers.Wait()
	logger.Println("agent stopped")
}

func runCleanup(ctx context.Context, cfg *config.Config, repo *repository.QueueRepository, logger *log.Logger) {
	if cfg.SentRetentionDays == 0 {
		return
	}
	ticker := time.NewTicker(cfg.CleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cleanupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			now := time.Now().UTC()
			removed, err := repo.CleanupDelivered(cleanupCtx, cfg.SentRetentionDays, cfg.CleanupBatchSize, now)
			ended, endedErr := repo.CleanupEndedInstances(cleanupCtx, cfg.SentRetentionDays, cfg.CleanupBatchSize, now)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				logger.Printf("delivered-record cleanup: %v", err)
			} else if removed > 0 {
				logger.Printf("delivered-record cleanup: removed=%d", removed)
			}
			if endedErr != nil {
				logger.Printf("ended-instance cleanup: %v", endedErr)
			} else if ended > 0 {
				logger.Printf("ended-instance cleanup: removed=%d", ended)
			}
		}
	}
}

// reloadOnSIGHUP reloads the host key and probes a paused delivery at once
// (ADR-0011). Without this handler, SIGHUP would end the agent.
func reloadOnSIGHUP(ctx context.Context, cfg *config.Config, s *sender.Sender) {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	s.ReloadOnSignal(ctx, hup, func() (string, error) {
		return config.ReloadAPIKey(config.EnvFile, cfg.APIKeyFromEnvironment)
	})
}

// Wait after each cycle instead of accumulating ticks while a request is slow.
func runPeriodic(ctx context.Context, interval time.Duration, immediate bool, run func()) {
	if immediate && ctx.Err() == nil {
		run()
	}
	for {
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			if ctx.Err() != nil {
				return
			}
			run()
		}
	}
}
