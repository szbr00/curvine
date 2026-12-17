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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func phase5LaunchSuccessRequest(t *testing.T) (fuseSpawnRequest, string) {
	t.Helper()
	phase5FakeFuseBinary(t)
	req := fuseSpawnRequest{
		MntPath:     filepath.Join(t.TempDir(), "fuse-mount"),
		ClusterID:   "cluster-phase5",
		MasterAddrs: "m1:8995",
		FSPath:      "/data",
		MountKey:    fmt.Sprintf("phase5-opt-%d", time.Now().UnixNano()),
	}
	return req, filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log",
		strings.ReplaceAll(req.MountKey, "/", "_")))
}

func cleanupFuseProcess(t *testing.T, proc *FuseProcess, logPath string) {
	t.Helper()
	if proc != nil && proc.Cmd != nil && proc.Cmd.Process != nil {
		_ = proc.Cmd.Process.Kill()
		_, _ = proc.Cmd.Process.Wait()
	}
	if logPath != "" {
		_ = os.Remove(logPath)
	}
}

func TestPhase5LaunchFuseProcessFastReadyWithoutFixedWait(t *testing.T) {
	req, logPath := phase5LaunchSuccessRequest(t)
	var verifyCalls atomic.Int32
	fm := &FuseManager{
		verifyMountPointFn: func(string) error {
			verifyCalls.Add(1)
			return nil
		},
	}
	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err != nil {
		t.Fatalf("launchFuseProcess: %v", err)
	}
	defer cleanupFuseProcess(t, proc, logPath)
	if got := verifyCalls.Load(); got != 1 {
		t.Fatalf("verify calls = %d, want 1", got)
	}
	if elapsed >= 400*time.Millisecond {
		t.Fatalf("fast-ready launch elapsed = %s, want no fixed 500ms wait", elapsed)
	}
	t.Logf("fast_ready_launch elapsed=%s verify_calls=%d pid=%d", elapsed, verifyCalls.Load(), proc.PID)
}

func TestPhase5LaunchFuseProcessPollsUntilMountReady(t *testing.T) {
	req, logPath := phase5LaunchSuccessRequest(t)
	var verifyCalls atomic.Int32
	fm := &FuseManager{
		launchVerifyTimeout:      time.Second,
		launchVerifyPollInterval: 20 * time.Millisecond,
		verifyMountPointFn: func(string) error {
			if verifyCalls.Add(1) < 3 {
				return errors.New("mount point not ready")
			}
			return nil
		},
	}
	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err != nil {
		t.Fatalf("launchFuseProcess: %v", err)
	}
	defer cleanupFuseProcess(t, proc, logPath)
	if got := verifyCalls.Load(); got != 3 {
		t.Fatalf("verify calls = %d, want 3", got)
	}
	if elapsed < 25*time.Millisecond {
		t.Fatalf("polled launch elapsed = %s, want at least one poll interval", elapsed)
	}
	t.Logf("polled_launch elapsed=%s verify_calls=%d", elapsed, verifyCalls.Load())
}

func TestPhase5LaunchFuseProcessVerifyFailureKillsProcessAndCleansUp(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "fuse.pid")
	script := fmt.Sprintf("#!/bin/sh\necho $$ > %s\nexec sleep 30\n", pidFile)
	fusePath := filepath.Join(dir, "curvine-fuse")
	if err := os.WriteFile(fusePath, []byte(script), 0755); err != nil {
		t.Fatalf("write fake fuse binary: %v", err)
	}
	t.Setenv("FUSE_BINARY_PATH", fusePath)

	mntPath := filepath.Join(dir, "fuse-mount")
	if err := os.MkdirAll(mntPath, 0750); err != nil {
		t.Fatalf("create mount dir: %v", err)
	}
	fm := &FuseManager{
		mountedInTable:           func(string) (bool, error) { return false, nil },
		lazyUnmount:              func(string) error { return nil },
		launchVerifyTimeout:      40 * time.Millisecond,
		launchVerifyPollInterval: 5 * time.Millisecond,
		verifyMountPointFn: func(string) error {
			return errors.New("not a mount point")
		},
	}
	req := fuseSpawnRequest{
		MntPath:     mntPath,
		ClusterID:   "cluster-phase5",
		MasterAddrs: "m1:8995",
		FSPath:      "/data",
		MountKey:    "phase5-verify-fail",
	}
	defer os.Remove(filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log",
		strings.ReplaceAll(req.MountKey, "/", "_"))))

	startedAt := time.Now()
	proc, err := fm.launchFuseProcess(context.Background(), req)
	elapsed := time.Since(startedAt)
	if err == nil {
		t.Fatal("launchFuseProcess succeeded despite verification failure")
	}
	if proc != nil {
		t.Fatalf("launchFuseProcess returned process %+v alongside error", proc)
	}
	if !strings.Contains(err.Error(), "failed to verify mount point") {
		t.Fatalf("error = %v, want failed to verify mount point", err)
	}
	if elapsed > time.Second {
		t.Fatalf("failure path elapsed = %s, want bounded timeout", elapsed)
	}
	pidData, readErr := os.ReadFile(pidFile)
	if readErr != nil {
		t.Fatalf("read fake fuse pid: %v", readErr)
	}
	var pid int
	if _, scanErr := fmt.Sscanf(strings.TrimSpace(string(pidData)), "%d", &pid); scanErr != nil {
		t.Fatalf("parse fake fuse pid %q: %v", string(pidData), scanErr)
	}
	deadline := time.Now().Add(time.Second)
	for syscall.Kill(pid, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if killErr := syscall.Kill(pid, 0); killErr == nil {
		t.Fatalf("FUSE process %d still alive after verification failure", pid)
	}
	info, statErr := os.Stat(mntPath)
	if statErr != nil || !info.IsDir() {
		t.Fatalf("mount point directory was not recreated after cleanup: stat=%v err=%v", info, statErr)
	}
}

func TestPhase5LaunchFuseProcessVerifyTimeoutKeepsRunningProcess(t *testing.T) {
	req, logPath := phase5LaunchSuccessRequest(t)
	release := make(chan struct{})
	fm := &FuseManager{
		launchVerifyTimeout:      50 * time.Millisecond,
		launchVerifyPollInterval: 5 * time.Millisecond,
		verifyMountPointFn: func(string) error {
			<-release
			return nil
		},
	}
	proc, err := fm.launchFuseProcess(context.Background(), req)
	close(release)
	if err != nil {
		t.Fatalf("launchFuseProcess: %v", err)
	}
	defer cleanupFuseProcess(t, proc, logPath)
	if proc == nil || proc.Cmd == nil || proc.Cmd.Process == nil {
		t.Fatal("timeout path did not return running process")
	}
}

func TestPhase5ResolveReconcileConfig(t *testing.T) {
	tests := []struct {
		name      string
		interval  string
		graceRuns string
		wantInter time.Duration
		wantGrace int
	}{
		{name: "defaults", wantInter: defaultReconcileInterval, wantGrace: defaultReconcileGraceRuns},
		{name: "explicit values", interval: " 5s ", graceRuns: " 3 ", wantInter: 5 * time.Second, wantGrace: 3},
		{name: "invalid interval text", interval: "soon", graceRuns: "2", wantInter: defaultReconcileInterval, wantGrace: 2},
		{name: "zero interval", interval: "0s", graceRuns: "2", wantInter: defaultReconcileInterval, wantGrace: 2},
		{name: "negative interval", interval: "-1s", graceRuns: "2", wantInter: defaultReconcileInterval, wantGrace: 2},
		{name: "interval below minimum", interval: "500ms", graceRuns: "2", wantInter: defaultReconcileInterval, wantGrace: 2},
		{name: "invalid grace text", interval: "5s", graceRuns: "many", wantInter: 5 * time.Second, wantGrace: defaultReconcileGraceRuns},
		{name: "zero grace", interval: "5s", graceRuns: "0", wantInter: 5 * time.Second, wantGrace: defaultReconcileGraceRuns},
		{name: "negative grace", interval: "5s", graceRuns: "-2", wantInter: 5 * time.Second, wantGrace: defaultReconcileGraceRuns},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(EnvReconcileInterval, tt.interval)
			t.Setenv(EnvReconcileGraceRuns, tt.graceRuns)
			if got := ResolveReconcileInterval(); got != tt.wantInter {
				t.Fatalf("ResolveReconcileInterval() = %s, want %s", got, tt.wantInter)
			}
			if got := ResolveReconcileGraceRuns(); got != tt.wantGrace {
				t.Fatalf("ResolveReconcileGraceRuns() = %d, want %d", got, tt.wantGrace)
			}
		})
	}
}

func TestPhase5ReconcilerUsesConfiguredGraceWindowBeforeCleanup(t *testing.T) {
	t.Setenv(EnvReconcileInterval, "5s")
	t.Setenv(EnvReconcileGraceRuns, "3")

	base, mnt := phase3StagingMount(t, "phase5-grace-mount")
	const cluster = "cluster-phase5-grace"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 42}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 42}
	var unmounted []string
	fm.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	locks := &keyedLifecycleLocks{}
	r, events := phase3SeamReconciler(t, ms, fm, locks)
	if r.interval != 5*time.Second {
		t.Fatalf("reconciler interval = %s, want 5s from env", r.interval)
	}
	if r.graceRuns != 3 {
		t.Fatalf("reconciler graceRuns = %d, want 3 from env", r.graceRuns)
	}
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 4200, StartTime: "42", MntPath: mnt, ClusterID: cluster}}, nil
	}

	for i := 1; i <= 2; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatalf("mount cleaned before grace window after %d passes", i)
		}
		if len(unmounted) != 0 {
			t.Fatalf("pass %d unmounted before grace window: %v", i, unmounted)
		}
	}
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("mount not cleaned after configured grace window")
	}
	if len(unmounted) != 1 || unmounted[0] != mnt {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
	if len(killed) != 1 || killed[0] != 42 {
		t.Fatalf("killed = %v, want [42]", killed)
	}
	phase3FindEvent(t, *events, "stop_zero_reference_mount", "ok")
}
