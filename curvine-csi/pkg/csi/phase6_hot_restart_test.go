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
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

type hotRestartMock struct {
	mu       sync.Mutex
	alive    map[int]bool
	procs    []fuseProcInfo
	cmdlines map[int][]string
	signals  []hotRestartSignal
	onSignal func(h *hotRestartMock, pid int)
}

type hotRestartSignal struct {
	pid int
	sig syscall.Signal
}

func newHotRestartMock() *hotRestartMock {
	return &hotRestartMock{
		alive:    make(map[int]bool),
		cmdlines: make(map[int][]string),
	}
}

func (h *hotRestartMock) setAlive(pid int, alive bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.alive[pid] = alive
}

func (h *hotRestartMock) isAlive(pid int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.alive[pid]
}

func (h *hotRestartMock) setProcs(procs ...fuseProcInfo) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.procs = append(h.procs, procs...)
}

func (h *hotRestartMock) replaceProcs(procs ...fuseProcInfo) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.procs = append([]fuseProcInfo(nil), procs...)
}

func (h *hotRestartMock) listProcs(string) []fuseProcInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]fuseProcInfo(nil), h.procs...)
}

func (h *hotRestartMock) setCmdline(pid int, argv ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cmdlines[pid] = append([]string(nil), argv...)
}

func (h *hotRestartMock) cmdline(pid int) ([]string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	args, ok := h.cmdlines[pid]
	if !ok {
		return nil, errors.New("cmdline not found")
	}
	return append([]string(nil), args...), nil
}

func (h *hotRestartMock) signal(pid int, sig syscall.Signal) error {
	h.mu.Lock()
	h.signals = append(h.signals, hotRestartSignal{pid: pid, sig: sig})
	hook := h.onSignal
	h.mu.Unlock()
	if hook != nil {
		hook(h, pid)
	}
	return nil
}

func (h *hotRestartMock) signalCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.signals)
}

func (h *hotRestartMock) lastSignal() (hotRestartSignal, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.signals) == 0 {
		return hotRestartSignal{}, false
	}
	return h.signals[len(h.signals)-1], true
}

type hotRestartEnv struct {
	base        string
	mnt         string
	mountKey    string
	clusterID   string
	ms          *MountState
	fm          *FuseManager
	proc        *hotRestartMock
	volumeID    string
	mountedFlag *bool
}

func newHotRestartTestEnv(t *testing.T) *hotRestartEnv {
	t.Helper()
	base := filepath.Join(t.TempDir(), "staging")
	t.Setenv(EnvFuseStagingBaseDir, base)
	mountKey := "0123456789abcdef0123456789abcdef"
	mnt := ComputeFuseMntPath(mountKey)
	clusterID := "cluster-1"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{
		MntPath:     mnt,
		FSPath:      "/fs",
		MasterAddrs: "m1:8995",
		ClusterID:   clusterID,
		FusePID:     111,
	}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	volumeID := "cluster-1@/fs@pvc-v1"
	if err := ms.AddVolume(mnt, clusterID, volumeID); err != nil {
		t.Fatalf("AddVolume: %v", err)
	}

	proc := newHotRestartMock()
	proc.setAlive(111, true)
	argv := []string{"/opt/curvine/curvine-fuse", "--mnt-path", mnt, "--fs-path", "/fs"}
	proc.setCmdline(111, argv...)

	mounted := true
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, clusterID)] = &FuseProcess{
		MntPath:     mnt,
		ClusterID:   clusterID,
		MasterAddrs: "m1:8995",
		FSPath:      "/fs",
		PID:         111,
		StartTime:   "100",
	}
	fm.processAliveFn = proc.isAlive
	fm.listFuseProcsFn = proc.listProcs
	fm.cmdlineFn = proc.cmdline
	fm.signalPIDFn = proc.signal
	fm.mountedInTable = func(string) (bool, error) { return mounted, nil }
	fm.hotRestartPollInterval = 5 * time.Millisecond

	return &hotRestartEnv{
		base:        base,
		mnt:         mnt,
		mountKey:    mountKey,
		clusterID:   clusterID,
		ms:          ms,
		fm:          fm,
		proc:        proc,
		volumeID:    volumeID,
		mountedFlag: &mounted,
	}
}

func (e *hotRestartEnv) stopWatcher() {
	e.fm.mutex.Lock()
	delete(e.fm.processes, getProcessKey(e.mnt, e.clusterID))
	e.fm.mutex.Unlock()
}

func (e *hotRestartEnv) installSuccessor(t *testing.T, newPID int) {
	t.Helper()
	argv := []string{"/opt/curvine/curvine-fuse", "--mnt-path", e.mnt, "--fs-path", "/fs"}
	e.proc.setCmdline(newPID, argv...)
	e.proc.setAlive(newPID, true)
	e.proc.onSignal = func(h *hotRestartMock, pid int) {
		if pid != 111 {
			return
		}
		h.setAlive(111, false)
		h.replaceProcs(fuseProcInfo{PID: newPID, StartTime: "200", MntPath: e.mnt})
	}
}

func TestHotRestartSuccessAdoptsSuccessorAndSyncsState(t *testing.T) {
	e := newHotRestartTestEnv(t)
	defer e.stopWatcher()
	e.installSuccessor(t, 222)

	res, err := e.fm.HotRestart(context.Background(), e.mnt, e.clusterID, time.Second, "req-hot-1")
	if err != nil {
		t.Fatalf("HotRestart error: %v", err)
	}
	if res.OldPID != 111 || res.NewPID != 222 {
		t.Fatalf("PIDs = %d -> %d, want 111 -> 222", res.OldPID, res.NewPID)
	}
	if res.MountKey != e.mountKey || res.MntPath != e.mnt || res.ClusterID != e.clusterID {
		t.Fatalf("result identity = %+v", res)
	}
	if res.ElapsedMs < 0 {
		t.Fatalf("ElapsedMs = %d, want >= 0", res.ElapsedMs)
	}
	sig, ok := e.proc.lastSignal()
	if !ok || sig.pid != 111 || sig.sig != syscall.SIGUSR1 || e.proc.signalCount() != 1 {
		t.Fatalf("signals = %+v count=%d, want one SIGUSR1 to 111", sig, e.proc.signalCount())
	}

	mount, ok := e.ms.GetMount(e.mnt, e.clusterID)
	if !ok {
		t.Fatal("mount state entry missing after hot restart")
	}
	if mount.FusePID != 222 {
		t.Fatalf("persisted FUSE PID = %d, want 222", mount.FusePID)
	}
	if mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{e.volumeID}) {
		t.Fatalf("volume references changed: ref=%d volumes=%v", mount.RefCount, mount.Volumes)
	}

	tracked, ok := e.fm.GetFuseProcess(e.mnt, e.clusterID)
	if !ok {
		t.Fatal("process map entry missing after hot restart")
	}
	if tracked.PID != 222 || !tracked.adopted || tracked.StartTime != "200" {
		t.Fatalf("tracked process = %+v, want adopted PID 222", tracked)
	}
	if tracked.MasterAddrs != "m1:8995" || tracked.FSPath != "/fs" {
		t.Fatalf("metadata not preserved: %+v", tracked)
	}
}

func TestHotRestartNotFoundDoesNotSignalOrCreateState(t *testing.T) {
	e := newHotRestartTestEnv(t)
	e.fm.mutex.Lock()
	delete(e.fm.processes, getProcessKey(e.mnt, e.clusterID))
	e.fm.mutex.Unlock()

	res, err := e.fm.HotRestart(context.Background(), e.mnt, "missing-cluster", time.Second, "req-hot-missing")
	if !errors.Is(err, ErrHotRestartMountNotFound) {
		t.Fatalf("err = %v, want ErrHotRestartMountNotFound", err)
	}
	if res.NewPID != 0 || res.OldPID != 0 {
		t.Fatalf("unexpected PIDs on not found: %+v", res)
	}
	if e.proc.signalCount() != 0 {
		t.Fatalf("signals sent on missing target: %d", e.proc.signalCount())
	}
	if _, err := os.Stat(e.mnt); !os.IsNotExist(err) {
		t.Fatalf("hot restart created mount dir %s: err=%v", e.mnt, err)
	}
}

func TestHotRestartNoLiveProcessDoesNotSignal(t *testing.T) {
	e := newHotRestartTestEnv(t)
	e.fm.mutex.Lock()
	delete(e.fm.processes, getProcessKey(e.mnt, e.clusterID))
	e.fm.mutex.Unlock()
	e.proc.setAlive(111, false)
	e.proc.replaceProcs()

	res, err := e.fm.HotRestart(context.Background(), e.mnt, e.clusterID, time.Second, "req-hot-dead")
	if !errors.Is(err, ErrHotRestartNoLiveProcess) {
		t.Fatalf("err = %v, want ErrHotRestartNoLiveProcess", err)
	}
	if res.OldPID != 0 || res.NewPID != 0 {
		t.Fatalf("unexpected PIDs: %+v", res)
	}
	if e.proc.signalCount() != 0 {
		t.Fatalf("signals sent without live process: %d", e.proc.signalCount())
	}
	mount, _ := e.ms.GetMount(e.mnt, e.clusterID)
	if mount == nil || mount.FusePID != 111 || mount.RefCount != 1 {
		t.Fatalf("mount state changed on no-live-process failure: %+v", mount)
	}
}

func TestHotRestartTimeoutLeavesStateIntact(t *testing.T) {
	e := newHotRestartTestEnv(t)
	e.proc.onSignal = func(h *hotRestartMock, pid int) {
		h.setAlive(111, false)
		h.replaceProcs()
	}

	_, err := e.fm.HotRestart(context.Background(), e.mnt, e.clusterID, 40*time.Millisecond, "req-hot-timeout")
	if !errors.Is(err, ErrHotRestartTimeout) {
		t.Fatalf("err = %v, want ErrHotRestartTimeout", err)
	}
	if e.proc.signalCount() != 1 {
		t.Fatalf("signals = %d, want 1", e.proc.signalCount())
	}
	mount, ok := e.ms.GetMount(e.mnt, e.clusterID)
	if !ok {
		t.Fatal("mount state entry removed on timeout")
	}
	if mount.FusePID != 111 {
		t.Fatalf("persisted FUSE PID = %d, want 111 left intact", mount.FusePID)
	}
	if mount.RefCount != 1 || !reflect.DeepEqual(mount.Volumes, []string{e.volumeID}) {
		t.Fatalf("volume refs changed on timeout: %+v", mount)
	}
}

func TestHotRestartRejectsSuccessorWithMismatchedArgv(t *testing.T) {
	e := newHotRestartTestEnv(t)
	e.proc.setCmdline(222,
		"/opt/curvine/curvine-fuse", "--mnt-path", e.mnt, "--fs-path", "/fs", "--io-threads", "8")
	e.proc.setAlive(222, true)
	e.proc.onSignal = func(h *hotRestartMock, pid int) {
		h.setAlive(111, false)
		h.replaceProcs(fuseProcInfo{PID: 222, StartTime: "200", MntPath: e.mnt})
	}

	res, err := e.fm.HotRestart(context.Background(), e.mnt, e.clusterID, time.Second, "req-hot-argv")
	if !errors.Is(err, ErrHotRestartSuccessorMismatch) {
		t.Fatalf("err = %v, want ErrHotRestartSuccessorMismatch", err)
	}
	if res.NewPID != 0 {
		t.Fatalf("NewPID = %d on mismatch, want 0 (not adopted)", res.NewPID)
	}
	tracked, _ := e.fm.GetFuseProcess(e.mnt, e.clusterID)
	if tracked == nil || tracked.PID != 111 {
		t.Fatalf("tracked process after mismatch = %+v, want old PID 111", tracked)
	}
	mount, _ := e.ms.GetMount(e.mnt, e.clusterID)
	if mount == nil || mount.FusePID != 111 {
		t.Fatalf("persisted PID changed on mismatch: %+v", mount)
	}
}

func TestHotRestartRejectsMissingMountAfterRestart(t *testing.T) {
	e := newHotRestartTestEnv(t)
	e.installSuccessor(t, 222)
	origHook := e.proc.onSignal
	e.proc.onSignal = func(h *hotRestartMock, pid int) {
		origHook(h, pid)
		h.mu.Lock()
		*e.mountedFlag = false
		h.mu.Unlock()
	}
	// The mounted flag is read through the closure captured with a plain bool;
	// swap the seam to observe the change.
	e.fm.mountedInTable = func(string) (bool, error) { return *e.mountedFlag, nil }

	res, err := e.fm.HotRestart(context.Background(), e.mnt, e.clusterID, time.Second, "req-hot-unmounted")
	if !errors.Is(err, ErrHotRestartMountNotReady) {
		t.Fatalf("err = %v, want ErrHotRestartMountNotReady", err)
	}
	if res.NewPID != 0 {
		t.Fatalf("NewPID = %d, want 0 when mount validation fails", res.NewPID)
	}
	tracked, _ := e.fm.GetFuseProcess(e.mnt, e.clusterID)
	if tracked == nil || tracked.PID != 111 {
		t.Fatalf("tracked process = %+v, want old PID 111", tracked)
	}
	mount, _ := e.ms.GetMount(e.mnt, e.clusterID)
	if mount == nil || mount.FusePID != 111 {
		t.Fatalf("persisted PID changed on mount validation failure: %+v", mount)
	}
}

func TestHotRestartStateSyncFailureSurfacesError(t *testing.T) {
	client, clientset := newPhase3K8sClient()
	ms, err := NewMountState(client)
	if err != nil {
		t.Fatalf("NewMountState: %v", err)
	}
	base := filepath.Join(t.TempDir(), "staging")
	t.Setenv(EnvFuseStagingBaseDir, base)
	mnt := ComputeFuseMntPath("mk-sync")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, FSPath: "/fs", MasterAddrs: "m1:8995", ClusterID: "c1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	env := &hotRestartEnv{
		mnt: mnt, mountKey: "mk-sync", clusterID: "c1", ms: ms,
		proc: newHotRestartMock(),
	}
	env.proc.setAlive(111, true)
	env.proc.setCmdline(111, "/opt/curvine/curvine-fuse", "--mnt-path", mnt)
	env.proc.setAlive(222, true)
	env.proc.setCmdline(222, "/opt/curvine/curvine-fuse", "--mnt-path", mnt)
	env.proc.onSignal = func(h *hotRestartMock, pid int) {
		h.setAlive(111, false)
		h.replaceProcs(fuseProcInfo{PID: 222, StartTime: "200", MntPath: mnt})
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, "c1")] = &FuseProcess{
		MntPath: mnt, ClusterID: "c1", PID: 111, StartTime: "100", FSPath: "/fs", MasterAddrs: "m1:8995",
	}
	fm.processAliveFn = env.proc.isAlive
	fm.listFuseProcsFn = env.proc.listProcs
	fm.cmdlineFn = env.proc.cmdline
	fm.signalPIDFn = env.proc.signal
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	fm.hotRestartPollInterval = 5 * time.Millisecond
	env.fm = fm
	defer env.stopWatcher()

	clientset.PrependReactor("update", "secrets", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, errors.New("apiserver update unavailable")
	})

	res, err := fm.HotRestart(context.Background(), mnt, "c1", time.Second, "req-hot-state")
	if !errors.Is(err, ErrHotRestartStateSync) {
		t.Fatalf("err = %v, want ErrHotRestartStateSync", err)
	}
	if res.NewPID != 222 {
		t.Fatalf("NewPID = %d, want adopted successor 222 in failed result", res.NewPID)
	}
	tracked, _ := fm.GetFuseProcess(mnt, "c1")
	if tracked == nil || tracked.PID != 222 {
		t.Fatalf("tracked process = %+v, want successor 222 despite state sync failure", tracked)
	}
}

func newTestNodeServiceForHotRestart(ms *MountState, fm *FuseManager) *nodeService {
	return &nodeService{
		nodeID:      "node-1",
		fuseManager: fm,
		mountState:  ms,
	}
}

func TestNodeServiceHotRestartResolvesTargets(t *testing.T) {
	e := newHotRestartTestEnv(t)
	ns := newTestNodeServiceForHotRestart(e.ms, e.fm)
	e.installSuccessor(t, 222)

	res, err := ns.HotRestartFuse(context.Background(), HotRestartRequest{VolumeID: e.volumeID})
	if err != nil {
		t.Fatalf("HotRestartFuse by volumeId: %v", err)
	}
	if res.Status != HotRestartStatusCompleted || res.OldPID != 111 || res.NewPID != 222 {
		t.Fatalf("result = %+v", res)
	}
	if res.OperationID == "" || res.RequestID == "" {
		t.Fatalf("missing operation/request ID: %+v", res)
	}
	e.stopWatcher()
}

func TestNodeServiceHotRestartByMountKeyAndPath(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  func(e *hotRestartEnv) HotRestartRequest
	}{
		{"mountKey", func(e *hotRestartEnv) HotRestartRequest {
			return HotRestartRequest{MountKey: e.mountKey}
		}},
		{"mntPath", func(e *hotRestartEnv) HotRestartRequest {
			return HotRestartRequest{MntPath: e.mnt, ClusterID: e.clusterID}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newHotRestartTestEnv(t)
			ns := newTestNodeServiceForHotRestart(e.ms, e.fm)
			e.installSuccessor(t, 222)
			res, err := ns.HotRestartFuse(context.Background(), tc.req(e))
			if err != nil {
				t.Fatalf("HotRestartFuse: %v", err)
			}
			if res.Status != HotRestartStatusCompleted || res.NewPID != 222 || res.MountKey != e.mountKey {
				t.Fatalf("result = %+v", res)
			}
			e.stopWatcher()
		})
	}
}

func TestNodeServiceHotRestartNotFoundSemantics(t *testing.T) {
	e := newHotRestartTestEnv(t)
	ns := newTestNodeServiceForHotRestart(e.ms, e.fm)

	cases := []struct {
		name string
		req  HotRestartRequest
	}{
		{"missing mount key", HotRestartRequest{MountKey: "does-not-exist"}},
		{"missing volume", HotRestartRequest{VolumeID: "cluster-1@/fs@pvc-missing"}},
		{"missing mnt path", HotRestartRequest{MntPath: ComputeFuseMntPath("missing-key")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := ns.HotRestartFuse(context.Background(), tc.req)
			if !errors.Is(err, ErrHotRestartMountNotFound) {
				t.Fatalf("err = %v, want ErrHotRestartMountNotFound", err)
			}
			if res.Status != HotRestartStatusNotFound || res.ErrorCode != "mount_not_found" {
				t.Fatalf("result = %+v", res)
			}
		})
	}

	// Invalid selectors must never touch FUSE or create state.
	invalid := []HotRestartRequest{
		{},
		{MountKey: e.mountKey, MntPath: e.mnt},
		{MountKey: "../escape"},
		{MntPath: "/tmp/outside/fuse-mount"},
		{MntPath: e.base},
	}
	for i, req := range invalid {
		res, err := ns.HotRestartFuse(context.Background(), req)
		if !errors.Is(err, ErrHotRestartInvalidTarget) {
			t.Fatalf("invalid[%d] err = %v, want ErrHotRestartInvalidTarget", i, err)
		}
		if res.Status != HotRestartStatusInvalid || res.ErrorCode != "invalid_target" {
			t.Fatalf("invalid[%d] result = %+v", i, res)
		}
	}
	if e.proc.signalCount() != 0 {
		t.Fatalf("signals sent for invalid/not-found targets: %d", e.proc.signalCount())
	}
	mounts := e.ms.GetAllMounts()
	if len(mounts) != 1 || mounts[0].MntPath != e.mnt {
		t.Fatalf("mount state mutated by invalid/not-found requests: %+v", mounts)
	}
}

func TestNodeServiceHotRestartDeduplicatesConcurrentRequests(t *testing.T) {
	e := newHotRestartTestEnv(t)
	ns := newTestNodeServiceForHotRestart(e.ms, e.fm)
	e.installSuccessor(t, 222)

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	baseHook := e.proc.onSignal
	e.proc.onSignal = func(h *hotRestartMock, pid int) {
		baseHook(h, pid)
		once.Do(func() { close(started) })
		<-release
	}

	waitTrue := true
	firstCh := make(chan struct {
		res HotRestartResult
		err error
	}, 1)
	go func() {
		res, err := ns.HotRestartFuse(context.Background(), HotRestartRequest{
			MountKey: e.mountKey, Wait: &waitTrue, TimeoutMs: 2000,
		})
		firstCh <- struct {
			res HotRestartResult
			err error
		}{res, err}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first hot restart did not reach signal seam")
	}

	waitFalse := false
	triggered, err := ns.HotRestartFuse(context.Background(), HotRestartRequest{
		MountKey: e.mountKey, Wait: &waitFalse,
	})
	if err != nil {
		t.Fatalf("triggered request error: %v", err)
	}
	if triggered.Status != HotRestartStatusTriggered || triggered.OperationID == "" {
		t.Fatalf("second request = %+v, want triggered with same operation", triggered)
	}

	secondWaitCh := make(chan HotRestartResult, 1)
	go func() {
		res, err := ns.HotRestartFuse(context.Background(), HotRestartRequest{
			MountKey: e.mountKey, Wait: &waitTrue, TimeoutMs: 2000,
		})
		if err != nil {
			t.Errorf("second waiting request error: %v", err)
		}
		secondWaitCh <- res
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)

	first := <-firstCh
	if first.err != nil {
		t.Fatalf("first request error: %v", first.err)
	}
	second := <-secondWaitCh
	for _, res := range []HotRestartResult{first.res, second, triggered} {
		if res.OperationID != first.res.OperationID {
			t.Fatalf("operation IDs differ: first=%s current=%s", first.res.OperationID, res.OperationID)
		}
	}
	if first.res.Status != HotRestartStatusCompleted || second.Status != HotRestartStatusCompleted {
		t.Fatalf("final statuses = first:%s second:%s", first.res.Status, second.Status)
	}
	if first.res.OldPID != 111 || first.res.NewPID != 222 || second.NewPID != 222 {
		t.Fatalf("first=%+v second=%+v", first.res, second)
	}
	if e.proc.signalCount() != 1 {
		t.Fatalf("SIGUSR1 count = %d, want 1 for concurrent requests", e.proc.signalCount())
	}
	stored, ok := ns.HotRestartOperation(first.res.OperationID)
	if !ok || stored.Status != HotRestartStatusCompleted || stored.NewPID != 222 {
		t.Fatalf("operation lookup = %+v ok=%v", stored, ok)
	}
	if _, ok := ns.HotRestartOperation("missing-op"); ok {
		t.Fatal("missing operation lookup unexpectedly succeeded")
	}
	e.stopWatcher()
}

func TestControlServerAndCLIRoundTrip(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "control.sock")
	handler := func(_ context.Context, req HotRestartRequest) (HotRestartResult, error) {
		if req.MountKey == "abc" {
			return HotRestartResult{
				OperationID: "op-abc", RequestID: req.RequestID, Status: HotRestartStatusCompleted,
				MountKey: "abc", MntPath: "/mnt/abc/fuse-mount", ClusterID: "c1",
				OldPID: 101, NewPID: 202, ElapsedMs: 12,
			}, nil
		}
		res := HotRestartResult{
			RequestID: req.RequestID, Status: HotRestartStatusNotFound,
			ErrorCode: "mount_not_found", Message: "target mount not found",
		}
		return res, ErrHotRestartMountNotFound
	}
	var mu sync.Mutex
	ops := map[string]HotRestartResult{}
	lookup := func(id string) (HotRestartResult, bool) {
		mu.Lock()
		defer mu.Unlock()
		res, ok := ops[id]
		return res, ok
	}
	srv := newHotRestartControlServer(sock, handler, lookup)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start control server: %v", err)
	}
	defer srv.Close()

	var out, errBuf bytes.Buffer
	code := RunHotRestartCLI([]string{"--socket", sock, "--mount-key", "abc"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("CLI exit=%d stderr=%s stdout=%s", code, errBuf.String(), out.String())
	}
	var got HotRestartResult
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("CLI stdout JSON: %v raw=%q", err, out.String())
	}
	if got.Status != HotRestartStatusCompleted || got.OldPID != 101 || got.NewPID != 202 ||
		got.MountKey != "abc" || got.ElapsedMs != 12 || got.OperationID == "" {
		t.Fatalf("CLI result = %+v", got)
	}

	out.Reset()
	errBuf.Reset()
	code = RunHotRestartCLI([]string{"--socket", sock, "--mount-key", "missing"}, &out, &errBuf)
	if code == 0 {
		t.Fatalf("CLI not-found unexpectedly exited 0: %s", out.String())
	}
	got = HotRestartResult{}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("CLI not-found stdout JSON: %v raw=%q", err, out.String())
	}
	if got.Status != HotRestartStatusNotFound || got.ErrorCode != "mount_not_found" {
		t.Fatalf("CLI not-found result = %+v", got)
	}

	out.Reset()
	errBuf.Reset()
	code = RunHotRestartCLI([]string{
		"--socket", sock, "--mount-key", "abc", "--mnt-path", "/mnt/abc/fuse-mount",
	}, &out, &errBuf)
	if code != 2 {
		t.Fatalf("CLI multiple selectors exit=%d, want 2; stdout=%s stderr=%s", code, out.String(), errBuf.String())
	}

	// Expose a completed operation for status lookup.
	mu.Lock()
	ops["op-1"] = HotRestartResult{
		OperationID: "op-1", Status: HotRestartStatusCompleted, MountKey: "abc",
		OldPID: 101, NewPID: 202, ElapsedMs: 9,
	}
	mu.Unlock()
	opRes, httpCode, err := fetchHotRestartOperation(sock, "op-1", time.Second)
	if err != nil || httpCode != 200 || opRes.Status != HotRestartStatusCompleted || opRes.NewPID != 202 {
		t.Fatalf("operation fetch = %+v http=%d err=%v", opRes, httpCode, err)
	}
	if _, httpCode, _ = fetchHotRestartOperation(sock, "missing-op", time.Second); httpCode != 404 {
		t.Fatalf("missing operation http=%d, want 404", httpCode)
	}

	out.Reset()
	errBuf.Reset()
	code = RunHotRestartStatusCLI([]string{"--socket", sock, "--operation-id", "op-1"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("status CLI exit=%d stderr=%s stdout=%s", code, errBuf.String(), out.String())
	}
	got = HotRestartResult{}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("status CLI stdout JSON: %v raw=%q", err, out.String())
	}
	if got.OperationID != "op-1" || got.Status != HotRestartStatusCompleted || got.NewPID != 202 {
		t.Fatalf("status CLI result = %+v", got)
	}
	out.Reset()
	errBuf.Reset()
	if code = RunHotRestartStatusCLI([]string{"--socket", sock, "--operation-id", "missing-op"}, &out, &errBuf); code == 0 {
		t.Fatalf("status CLI missing op unexpectedly exited 0")
	}
}

func TestControlServerWaitFalseReturnsTriggered(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "control.sock")
	handler := func(_ context.Context, req HotRestartRequest) (HotRestartResult, error) {
		return HotRestartResult{
			OperationID: "op-triggered", RequestID: req.RequestID,
			Status: HotRestartStatusTriggered, MountKey: "abc",
		}, nil
	}
	srv := newHotRestartControlServer(sock, handler, func(string) (HotRestartResult, bool) { return HotRestartResult{}, false })
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	wait := false
	req := HotRestartRequest{MountKey: "abc", Wait: &wait}
	data, _ := json.Marshal(req)
	res, code, err := doControlHTTP(sock, "POST", "/v1/fuse/hot-restart", bytes.NewReader(data), time.Second)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	if code != 202 || res.Status != HotRestartStatusTriggered || res.OperationID != "op-triggered" {
		t.Fatalf("response = %+v code=%d", res, code)
	}
}

func TestControlServerSocketLifecycleAndPermissions(t *testing.T) {
	noop := func(context.Context, HotRestartRequest) (HotRestartResult, error) {
		return HotRestartResult{Status: HotRestartStatusCompleted}, nil
	}
	noLookup := func(string) (HotRestartResult, bool) { return HotRestartResult{}, false }

	t.Run("permissions and cleanup", func(t *testing.T) {
		sock := filepath.Join(t.TempDir(), "control.sock")
		srv := newHotRestartControlServer(sock, noop, noLookup)
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		info, err := os.Lstat(sock)
		if err != nil {
			t.Fatalf("Lstat socket: %v", err)
		}
		if info.Mode().Perm() != 0600 {
			t.Fatalf("socket mode = %o, want 0600", info.Mode().Perm())
		}
		if err := srv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := os.Lstat(sock); !os.IsNotExist(err) {
			t.Fatalf("socket left after Close: err=%v", err)
		}
	})

	t.Run("stale socket replaced", func(t *testing.T) {
		sock := filepath.Join(t.TempDir(), "stale.sock")
		addr := &net.UnixAddr{Name: sock, Net: "unix"}
		ln, err := net.ListenUnix("unix", addr)
		if err != nil {
			t.Fatalf("pre-listen: %v", err)
		}
		ln.SetUnlinkOnClose(false)
		_ = ln.Close()
		if _, err := os.Lstat(sock); err != nil {
			t.Fatalf("stale socket path missing after close: %v", err)
		}
		srv := newHotRestartControlServer(sock, noop, noLookup)
		if err := srv.Start(); err != nil {
			t.Fatalf("Start over stale socket: %v", err)
		}
		srv.Close()
	})

	t.Run("regular file is not clobbered", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "not-a-socket")
		if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
			t.Fatal(err)
		}
		srv := newHotRestartControlServer(path, noop, noLookup)
		if err := srv.Start(); err == nil {
			srv.Close()
			t.Fatal("Start succeeded over a regular file")
		}
		data, err := os.ReadFile(path)
		if err != nil || string(data) != "keep" {
			t.Fatalf("regular file clobbered: data=%q err=%v", data, err)
		}
	})
}
