// Copyright 2026 Curvine Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package csi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"k8s.io/klog"
)

const (
	EnvControlSocket         = "CSI_CONTROL_SOCKET"
	DefaultControlSocketPath = "/tmp/curvine-csi-control.sock"

	hotRestartPath       = "/v1/fuse/hot-restart"
	hotRestartStatusPath = "/v1/fuse/hot-restart/status"
	controlUnixHost      = "http://unix"
)

func ResolveControlSocketPath() string {
	return resolvePathEnv(EnvControlSocket, DefaultControlSocketPath)
}

type hotRestartControlServer struct {
	socketPath string
	handler    func(context.Context, HotRestartRequest) (HotRestartResult, error)
	lookup     func(string) (HotRestartResult, bool)

	mu     sync.Mutex
	ln     net.Listener
	srv    *http.Server
	closed bool
}

func newHotRestartControlServer(
	socketPath string,
	handler func(context.Context, HotRestartRequest) (HotRestartResult, error),
	lookup func(string) (HotRestartResult, bool),
) *hotRestartControlServer {
	return &hotRestartControlServer{
		socketPath: filepath.Clean(socketPath),
		handler:    handler,
		lookup:     lookup,
	}
}

func (s *hotRestartControlServer) Start() error {
	if s.socketPath == "" || s.socketPath == "." || !filepath.IsAbs(s.socketPath) {
		return fmt.Errorf("control socket path must be absolute, got %q", s.socketPath)
	}
	if s.handler == nil {
		return errors.New("hot restart control handler is not configured")
	}
	if err := os.MkdirAll(filepath.Dir(s.socketPath), 0700); err != nil {
		return fmt.Errorf("create control socket directory: %w", err)
	}
	if info, err := os.Lstat(s.socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("control socket path %s exists and is not a socket", s.socketPath)
		}
		if err := os.Remove(s.socketPath); err != nil {
			return fmt.Errorf("remove stale control socket %s: %w", s.socketPath, err)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect control socket path %s: %w", s.socketPath, err)
	}

	ln, err := net.Listen("unix", s.socketPath)
	if err != nil {
		return fmt.Errorf("listen on control socket %s: %w", s.socketPath, err)
	}
	if err := os.Chmod(s.socketPath, 0600); err != nil {
		_ = ln.Close()
		_ = os.Remove(s.socketPath)
		return fmt.Errorf("set control socket permissions: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc(hotRestartPath, s.handleHotRestart)
	mux.HandleFunc(hotRestartStatusPath, s.handleHotRestartStatus)
	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	s.mu.Lock()
	s.ln = ln
	s.srv = httpSrv
	s.closed = false
	s.mu.Unlock()

	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			klog.Warningf("Hot restart control server stopped unexpectedly: %v", err)
		}
	}()
	return nil
}

func (s *hotRestartControlServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	srv := s.srv
	ln := s.ln
	s.mu.Unlock()

	var closeErr error
	if srv != nil {
		if err := srv.Close(); err != nil {
			closeErr = err
		}
	}
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) && closeErr == nil {
			closeErr = err
		}
	}
	if err := os.Remove(s.socketPath); err != nil && !os.IsNotExist(err) && closeErr == nil {
		closeErr = err
	}
	return closeErr
}

func (s *hotRestartControlServer) handleHotRestart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeHotRestartJSON(w, http.StatusMethodNotAllowed, HotRestartResult{
			Status:    HotRestartStatusInvalid,
			ErrorCode: "method_not_allowed",
			Message:   "use POST for hot restart",
		})
		return
	}
	body := http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	var req HotRestartRequest
	if err := dec.Decode(&req); err != nil {
		writeHotRestartJSON(w, http.StatusBadRequest, HotRestartResult{
			Status:    HotRestartStatusInvalid,
			ErrorCode: "invalid_request",
			Message:   err.Error(),
		})
		return
	}
	var trailing interface{}
	if err := dec.Decode(&trailing); err != io.EOF {
		writeHotRestartJSON(w, http.StatusBadRequest, HotRestartResult{
			Status:    HotRestartStatusInvalid,
			ErrorCode: "invalid_request",
			Message:   "request body must contain a single JSON object",
		})
		return
	}
	if strings.TrimSpace(req.RequestID) == "" {
		req.RequestID = generateRequestID()
	}

	res, err := s.handler(r.Context(), req)
	if res.Status == "" {
		res.Status = hotRestartStatusForError(err)
		res.ErrorCode = hotRestartErrorCode(err)
		if err != nil {
			res.Message = err.Error()
		}
	}
	status := hotRestartHTTPStatus(res.Status, err)
	writeHotRestartJSON(w, status, res)
}

func (s *hotRestartControlServer) handleHotRestartStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeHotRestartJSON(w, http.StatusMethodNotAllowed, HotRestartResult{
			Status:    HotRestartStatusInvalid,
			ErrorCode: "method_not_allowed",
			Message:   "use GET for hot restart operation status",
		})
		return
	}
	opID := strings.TrimSpace(r.URL.Query().Get("operationId"))
	if opID == "" {
		writeHotRestartJSON(w, http.StatusBadRequest, HotRestartResult{
			Status:    HotRestartStatusInvalid,
			ErrorCode: "invalid_request",
			Message:   "operationId is required",
		})
		return
	}
	if s.lookup == nil {
		writeHotRestartJSON(w, http.StatusNotFound, HotRestartResult{
			OperationID: opID,
			Status:      HotRestartStatusNotFound,
			ErrorCode:   "operation_not_found",
			Message:     "hot restart operation not found",
		})
		return
	}
	res, ok := s.lookup(opID)
	if !ok {
		writeHotRestartJSON(w, http.StatusNotFound, HotRestartResult{
			OperationID: opID,
			Status:      HotRestartStatusNotFound,
			ErrorCode:   "operation_not_found",
			Message:     "hot restart operation not found",
		})
		return
	}
	status := http.StatusOK
	if res.Status == HotRestartStatusTriggered {
		status = http.StatusAccepted
	}
	writeHotRestartJSON(w, status, res)
}

func hotRestartHTTPStatus(resultStatus string, err error) int {
	switch resultStatus {
	case HotRestartStatusCompleted:
		return http.StatusOK
	case HotRestartStatusTriggered:
		return http.StatusAccepted
	case HotRestartStatusNotFound:
		return http.StatusNotFound
	case HotRestartStatusInvalid:
		return http.StatusBadRequest
	case HotRestartStatusFailed:
		switch {
		case errors.Is(err, ErrHotRestartUnsupported):
			return http.StatusNotImplemented
		case errors.Is(err, ErrHotRestartTimeout), errors.Is(err, context.DeadlineExceeded):
			return http.StatusGatewayTimeout
		default:
			return http.StatusBadGateway
		}
	default:
		if err == nil {
			return http.StatusOK
		}
		return http.StatusBadGateway
	}
}

func writeHotRestartJSON(w http.ResponseWriter, status int, res HotRestartResult) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(res)
}

func hotRestartHTTPClient(socketPath string, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultHotRestartTimeout + 5*time.Second
	}
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", socketPath)
		},
	}
	return &http.Client{Transport: transport, Timeout: timeout}
}

func doControlHTTP(socketPath, method, reqPath string, body io.Reader, timeout time.Duration) (HotRestartResult, int, error) {
	req, err := http.NewRequest(method, controlUnixHost+reqPath, body)
	if err != nil {
		return HotRestartResult{}, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hotRestartHTTPClient(socketPath, timeout).Do(req)
	if err != nil {
		return HotRestartResult{}, 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return HotRestartResult{}, resp.StatusCode, err
	}
	var res HotRestartResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return HotRestartResult{}, resp.StatusCode, fmt.Errorf("decode control response (status %d): %w: %s", resp.StatusCode, err, strings.TrimSpace(string(raw)))
	}
	return res, resp.StatusCode, nil
}

func sendHotRestartRequest(socketPath string, req HotRestartRequest, timeout time.Duration) (HotRestartResult, int, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return HotRestartResult{}, 0, err
	}
	return doControlHTTP(socketPath, http.MethodPost, hotRestartPath, bytes.NewReader(data), timeout)
}

func fetchHotRestartOperation(socketPath, opID string, timeout time.Duration) (HotRestartResult, int, error) {
	reqPath := hotRestartStatusPath + "?operationId=" + url.QueryEscape(opID)
	return doControlHTTP(socketPath, http.MethodGet, reqPath, nil, timeout)
}

func RunHotRestartCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hot-restart", flag.ContinueOnError)
	fs.SetOutput(stderr)
	socket := fs.String("socket", ResolveControlSocketPath(), "Path to the CSI control socket")
	volumeID := fs.String("volume-id", "", "Volume ID whose mount should be hot restarted")
	mountKey := fs.String("mount-key", "", "Mount key to hot restart")
	mntPath := fs.String("mnt-path", "", "Managed FUSE mount path to hot restart")
	clusterID := fs.String("cluster-id", "", "Optional cluster ID filter")
	timeout := fs.Duration("timeout", defaultHotRestartTimeout, "Maximum time to wait for hot restart completion")
	noWait := fs.Bool("no-wait", false, "Return immediately after triggering hot restart")
	requestID := fs.String("request-id", "", "Optional caller request ID")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "hot-restart: %v\n", err)
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "hot-restart: unexpected arguments: %v\n", fs.Args())
		return 2
	}

	req := HotRestartRequest{
		RequestID: strings.TrimSpace(*requestID),
		VolumeID:  strings.TrimSpace(*volumeID),
		MountKey:  strings.TrimSpace(*mountKey),
		MntPath:   strings.TrimSpace(*mntPath),
		ClusterID: strings.TrimSpace(*clusterID),
	}
	wait := !*noWait
	req.Wait = &wait

	selectors := 0
	for _, v := range []string{req.VolumeID, req.MountKey, req.MntPath} {
		if v != "" {
			selectors++
		}
	}
	if selectors != 1 {
		res := HotRestartResult{
			RequestID: req.RequestID,
			Status:    HotRestartStatusInvalid,
			ErrorCode: "invalid_target",
			Message:   "exactly one of --volume-id, --mount-key, or --mnt-path is required",
			MountKey:  req.MountKey,
			MntPath:   req.MntPath,
			ClusterID: req.ClusterID,
		}
		_ = json.NewEncoder(stdout).Encode(res)
		fmt.Fprintf(stderr, "hot-restart: %s\n", res.Message)
		return 2
	}
	if *timeout <= 0 {
		res := HotRestartResult{
			RequestID: req.RequestID,
			Status:    HotRestartStatusInvalid,
			ErrorCode: "invalid_request",
			Message:   "--timeout must be positive",
			MountKey:  req.MountKey,
			MntPath:   req.MntPath,
			ClusterID: req.ClusterID,
		}
		_ = json.NewEncoder(stdout).Encode(res)
		fmt.Fprintf(stderr, "hot-restart: %s\n", res.Message)
		return 2
	}
	effectiveTimeout := *timeout
	if effectiveTimeout > maxHotRestartTimeout {
		effectiveTimeout = maxHotRestartTimeout
	}
	req.TimeoutMs = effectiveTimeout.Milliseconds()

	res, _, err := sendHotRestartRequest(*socket, req, effectiveTimeout+5*time.Second)
	if err != nil {
		res = HotRestartResult{
			RequestID: req.RequestID,
			Status:    HotRestartStatusFailed,
			ErrorCode: "control_unavailable",
			Message:   err.Error(),
			MountKey:  req.MountKey,
			MntPath:   req.MntPath,
			ClusterID: req.ClusterID,
		}
		_ = json.NewEncoder(stdout).Encode(res)
		fmt.Fprintf(stderr, "hot-restart: %v\n", err)
		return 1
	}
	if err := json.NewEncoder(stdout).Encode(res); err != nil {
		fmt.Fprintf(stderr, "hot-restart: encode response: %v\n", err)
		return 1
	}
	switch res.Status {
	case HotRestartStatusCompleted, HotRestartStatusTriggered:
		return 0
	default:
		return 1
	}
}

func RunHotRestartStatusCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hot-restart-status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	socket := fs.String("socket", ResolveControlSocketPath(), "Path to the CSI control socket")
	operationID := fs.String("operation-id", "", "Hot restart operation ID to query")
	timeout := fs.Duration("timeout", defaultHotRestartTimeout, "Maximum time to wait for the status query")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "hot-restart-status: %v\n", err)
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "hot-restart-status: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	opID := strings.TrimSpace(*operationID)
	if opID == "" {
		res := HotRestartResult{
			Status:    HotRestartStatusInvalid,
			ErrorCode: "invalid_request",
			Message:   "--operation-id is required",
		}
		_ = json.NewEncoder(stdout).Encode(res)
		fmt.Fprintf(stderr, "hot-restart-status: %s\n", res.Message)
		return 2
	}
	if *timeout <= 0 {
		res := HotRestartResult{
			OperationID: opID,
			Status:      HotRestartStatusInvalid,
			ErrorCode:   "invalid_request",
			Message:     "--timeout must be positive",
		}
		_ = json.NewEncoder(stdout).Encode(res)
		fmt.Fprintf(stderr, "hot-restart-status: %s\n", res.Message)
		return 2
	}
	res, httpCode, err := fetchHotRestartOperation(*socket, opID, *timeout)
	if err != nil {
		res = HotRestartResult{
			OperationID: opID,
			Status:      HotRestartStatusFailed,
			ErrorCode:   "control_unavailable",
			Message:     err.Error(),
		}
		_ = json.NewEncoder(stdout).Encode(res)
		fmt.Fprintf(stderr, "hot-restart-status: %v\n", err)
		return 1
	}
	if err := json.NewEncoder(stdout).Encode(res); err != nil {
		fmt.Fprintf(stderr, "hot-restart-status: encode response: %v\n", err)
		return 1
	}
	if httpCode == http.StatusOK || httpCode == http.StatusAccepted {
		return 0
	}
	return 1
}
