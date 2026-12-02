// Package agentapi is the agent API (ADR-0026): the local gRPC service that the
// applications' SDKs call, over a Unix socket, to register their instance,
// renew its lease and record errors. It is the entry of the remote's pipeline
// for application data (ADR-0019): it validates each record with the remote's
// own rules (validation), writes it to the buffer (repository) and never talks
// to central. The buffer is private to the remote; the SDKs only know the
// contract in monitor-api (monitor.agent.v1).
package agentapi

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"monitor-remote/internal/models"
	"monitor-remote/internal/repository"
	"monitor-remote/internal/validation"
)

// Store is the buffer as the agent API needs it.
type Store interface {
	RegisterInstance(ctx context.Context, instance models.AppInstance, now time.Time) (int64, error)
	RenewInstance(ctx context.Context, id int64, now time.Time) error
	CloseInstance(ctx context.Context, id int64, now time.Time) error
	LiveInstance(ctx context.Context, id int64) (models.AppInstance, error)
	SaveInstanceLog(ctx context.Context, instanceID, sequence int64, errorLog *models.ErrorLog) (bool, error)
}

// Server implements monitor.agent.v1.AgentService.
type Server struct {
	agentv1.UnimplementedAgentServiceServer
	store    Store
	crashDir string
	now      func() time.Time
	logf     func(string, ...any)
}

// New serves the buffer behind store. crashDir is where the clients write
// their crash output (appwatch.CrashDir of the buffer, as this agent sees it).
func New(store Store, crashDir string, logf func(string, ...any)) *Server {
	return &Server{store: store, crashDir: crashDir, now: time.Now, logf: logf}
}

var levels = map[agentv1.Level]string{
	agentv1.Level_LEVEL_INFO:     validation.LevelInfo,
	agentv1.Level_LEVEL_WARN:     validation.LevelWarn,
	agentv1.Level_LEVEL_ERROR:    validation.LevelError,
	agentv1.Level_LEVEL_CRITICAL: validation.LevelCritical,
	agentv1.Level_LEVEL_PANIC:    validation.LevelPanic,
}

// Register inserts a running instance and, if the client asked for it, tells
// it where to write its crash output.
func (s *Server) Register(ctx context.Context, req *agentv1.RegisterRequest) (*agentv1.RegisterResponse, error) {
	instance, err := instanceFrom(req)
	if err != nil {
		return nil, s.fail("register", err)
	}
	id, err := s.store.RegisterInstance(ctx, instance, s.now().UTC())
	if err != nil {
		return nil, s.fail("register", err)
	}
	resp := &agentv1.RegisterResponse{InstanceId: id}
	if req.GetCrashOutput() {
		resp.CrashOutputPath = filepath.Join(s.crashDir, strconv.FormatInt(id, 10)+".log")
	}
	s.logf("agent API: instance %d of %s/%s registered (pid %d, sdk %s %s)", id, instance.AppName,
		instance.Environment, instance.PID, instance.SDKName, instance.SDKVersion)
	return resp, nil
}

func instanceFrom(req *agentv1.RegisterRequest) (models.AppInstance, error) {
	app, environment := strings.TrimSpace(req.GetAppName()), strings.TrimSpace(req.GetEnvironment())
	if err := validation.Identity(app, environment); err != nil {
		return models.AppInstance{}, err
	}
	process, sdk := req.GetProcess(), req.GetSdk()
	if process.GetPid() <= 0 {
		return models.AppInstance{}, validation.Invalid("process ID must be positive")
	}
	if req.GetLeaseSeconds() < agentv1.MinLeaseSeconds || req.GetLeaseSeconds() > agentv1.MaxLeaseSeconds {
		return models.AppInstance{}, validation.Invalid(fmt.Sprintf("lease must be %d to %d seconds", agentv1.MinLeaseSeconds, agentv1.MaxLeaseSeconds))
	}
	for _, field := range []string{sdk.GetName(), sdk.GetVersion()} {
		if strings.TrimSpace(field) == "" || len(field) > agentv1.MaxSdkFieldBytes || !utf8.ValidString(field) {
			return models.AppInstance{}, validation.Invalid(fmt.Sprintf("sdk name and version are required, up to %d bytes of UTF-8", agentv1.MaxSdkFieldBytes))
		}
	}
	instance := models.AppInstance{
		AppName: app, Environment: environment, PID: int(process.GetPid()), SDKName: sdk.GetName(), SDKVersion: sdk.GetVersion(),
		Lease: time.Duration(req.GetLeaseSeconds()) * time.Second,
	}
	if process.StartTicks != nil {
		ticks := process.GetStartTicks()
		instance.ProcessStartTicks = &ticks
	}
	if process.PidNamespace != nil {
		namespace := process.GetPidNamespace()
		if len(namespace) > 100 || !utf8.ValidString(namespace) {
			return models.AppInstance{}, validation.Invalid("PID namespace must be up to 100 bytes of UTF-8")
		}
		instance.PIDNamespace = &namespace
	}
	return instance, nil
}

// Renew extends the lease of a live instance.
func (s *Server) Renew(ctx context.Context, req *agentv1.RenewRequest) (*agentv1.RenewResponse, error) {
	if err := s.store.RenewInstance(ctx, req.GetInstanceId(), s.now().UTC()); err != nil {
		return nil, s.fail("renew", err)
	}
	return &agentv1.RenewResponse{}, nil
}

// Close ends a live instance cleanly.
func (s *Server) Close(ctx context.Context, req *agentv1.CloseRequest) (*agentv1.CloseResponse, error) {
	if err := s.store.CloseInstance(ctx, req.GetInstanceId(), s.now().UTC()); err != nil {
		return nil, s.fail("close", err)
	}
	return &agentv1.CloseResponse{}, nil
}

// Log validates the record with the same rules the sender applies before
// central, so a record accepted here is always deliverable, and queues it once.
func (s *Server) Log(ctx context.Context, req *agentv1.LogRequest) (*agentv1.LogResponse, error) {
	if req.GetSequence() <= 0 {
		return nil, s.fail("log", validation.Invalid("sequence must be positive"))
	}
	level, ok := levels[req.GetLevel()]
	if !ok {
		return nil, s.fail("log", validation.Invalid("unsupported error severity"))
	}
	instance, err := s.store.LiveInstance(ctx, req.GetInstanceId())
	if err != nil {
		return nil, s.fail("log", err)
	}
	now := s.now().UTC()
	entry := models.ErrorLog{
		AppName: instance.AppName, Environment: instance.Environment, Level: level, Message: req.GetMessage(),
		StackTrace: req.StackTrace, Metadata: []byte(req.GetMetadataJson()), CreatedAt: now,
	}
	if len(entry.Metadata) == 0 {
		entry.Metadata = []byte("{}")
	}
	if req.CreatedAt != nil {
		if err := req.GetCreatedAt().CheckValid(); err != nil {
			return nil, s.fail("log", validation.Invalid("event timestamp is outside the supported range"))
		}
		entry.CreatedAt = req.GetCreatedAt().AsTime()
	}
	if err := validation.ErrorContent(entry, now); err != nil {
		return nil, s.fail("log", err)
	}
	duplicate, err := s.store.SaveInstanceLog(ctx, req.GetInstanceId(), req.GetSequence(), &entry)
	if err != nil {
		return nil, s.fail("log", err)
	}
	return &agentv1.LogResponse{Duplicate: duplicate}, nil
}

// fail maps an error to the contract's codes: the client's mistakes keep their
// reason, the agent's own failures are transient and only logged here.
func (s *Server) fail(call string, err error) error {
	var invalid *validation.RecordError
	switch {
	case errors.As(err, &invalid):
		return status.Error(codes.InvalidArgument, invalid.Reason)
	case errors.Is(err, repository.ErrInstanceNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	default:
		s.logf("agent API: %s: %v", call, err)
		return status.Error(codes.Unavailable, "the agent could not use its buffer; retry later")
	}
}
