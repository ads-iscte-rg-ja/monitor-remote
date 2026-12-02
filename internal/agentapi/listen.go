package agentapi

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"time"

	agentv1 "github.com/ads-iscte-rg-ja/monitor-api/gen/go/monitor/agent/v1"
	"google.golang.org/grpc"
)

// Permissions of what the clients share with the agent. Access is by the
// filesystem, as with the buffer before (ADR-0021): applications run as the
// agent's user or in its group. The crash directory is setgid, so the crash
// files the clients create (0640) belong to the agent's group and it can read
// and remove them.
const (
	socketMode   fs.FileMode = 0o660
	crashDirMode             = fs.ModeSetgid | 0o770
	stopTimeout              = 5 * time.Second
)

// PrepareCrashDir creates the directory where the clients write their crash
// output, with the permissions above.
func PrepareCrashDir(dir string) error {
	if err := os.MkdirAll(dir, 0o770); err != nil { //nolint:gosec // G301: shared with the clients in the agent group (see above)
		return fmt.Errorf("create crash output directory: %w", err)
	}
	if err := os.Chmod(dir, crashDirMode); err != nil {
		return fmt.Errorf("set crash output directory permissions: %w", err)
	}
	return nil
}

// Listen opens the agent socket at path. A socket left by a previous run is
// replaced; any other file there is an error, never removed.
func Listen(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("create agent socket directory: %w", err)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode().Type() != fs.ModeSocket {
			return nil, fmt.Errorf("%s exists and is not a socket", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("remove stale agent socket: %w", err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("inspect agent socket path: %w", err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen on agent socket: %w", err)
	}
	if err := os.Chmod(path, socketMode); err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("set agent socket permissions: %w", err)
	}
	return listener, nil
}

// Serve answers the clients on listener until ctx ends, then stops gracefully
// (in-flight calls finish, within stopTimeout) and removes the socket.
func Serve(ctx context.Context, listener net.Listener, server *Server) error {
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(agentv1.MaxMessageBytes))
	agentv1.RegisterAgentServiceServer(grpcServer, server)
	served := make(chan error, 1)
	go func() { served <- grpcServer.Serve(listener) }()
	select {
	case err := <-served:
		return fmt.Errorf("agent API stopped: %w", err)
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(stopTimeout):
		grpcServer.Stop()
	}
	// The server closes the listener only if it had started serving: closing it
	// here too removes the socket even when ctx ended first.
	_ = listener.Close()
	return nil
}
