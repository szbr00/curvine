// Copyright 2025 OPPO.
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
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/klog"
)

const (
	defaultExitReconcileTimeout  = 2 * time.Second
	fuseProbeTimeout             = 2 * time.Second
	fuseLaunchVerifyTimeout      = 5 * time.Second
	fuseLaunchVerifyPollInterval = 50 * time.Millisecond

	// EnvHealthCheckInterval overrides the FUSE health check interval. Values
	// below minHealthCheckInterval fall back to the conservative default.
	EnvHealthCheckInterval     = "HEALTH_CHECK_INTERVAL"
	defaultHealthCheckInterval = 30 * time.Second
	minHealthCheckInterval     = time.Second
)

var errFuseProbeTimeout = errors.New("FUSE mount root probe timed out")

// FuseManager manages FUSE process lifecycle
type FuseManager struct {
	mountState  *MountState
	processes   map[string]*FuseProcess // key: mnt-path@cluster-id
	mutex       sync.RWMutex
	lifecycle   keyedLifecycleLocks
	healthCheck *HealthChecker

	// Recovery decisions are seams so the branch selection can be tested
	// without a live FUSE mount.
	//
	// mountedInTable reports whether the kernel mount table lists the path. It
	// must not stat the path: stat on a FUSE mount whose daemon died fails with
	// ENOTCONN even though the mount is still attached, and that is exactly the
	// state the recovery has to unmount.
	mountedInTable func(path string) (bool, error)
	// lazyUnmount detaches the path, tolerating "not mounted".
	lazyUnmount func(path string) error
	// Remaining seams isolate /proc and process-control calls from the tests.
	processAliveFn         func(pid int) bool
	listFuseProcsFn        func(mntPath string) []fuseProcInfo
	cmdlineFn              func(pid int) ([]string, error)
	signalPIDFn            func(pid int, sig syscall.Signal) error
	probeMountRootFn       func(mntPath string) error
	killPIDFn              func(pid int) error
	spawnFuseFn            func(context.Context, fuseSpawnRequest) (*FuseProcess, error)
	exitReconcileTimeout   time.Duration
	hotRestartPollInterval time.Duration
	hotRestartEventFn      func(fuseHotRestartEvent)

	// Launch readiness polling seams.
	verifyMountPointFn       func(mntPath string) error
	launchVerifyTimeout      time.Duration
	launchVerifyPollInterval time.Duration

	// Bounded mount-root probing: one in-flight stat per mount path.
	probeMu         sync.Mutex
	probeInFlight   map[string]*fuseMountProbe
	probeTimeout    time.Duration
	statMountRootFn func(mntPath string) error
}

type fuseMountProbe struct {
	done chan struct{}
	err  error
}

type fuseProcInfo struct {
	PID       int
	StartTime string
	MntPath   string
	ClusterID string
}

type fuseSpawnRequest struct {
	MntPath     string
	ClusterID   string
	MasterAddrs string
	FSPath      string
	MountKey    string
	FuseParams  map[string]string
}

// FuseProcess represents a running FUSE process
type FuseProcess struct {
	MntPath     string
	ClusterID   string
	MasterAddrs string
	FSPath      string
	PID         int
	StartTime   string
	Cmd         *exec.Cmd
	StartedAt   time.Time
	exiting     bool
	adopted     bool
}

// NewFuseManager creates a new FUSE manager
func NewFuseManager(mountState *MountState) *FuseManager {
	fm := &FuseManager{
		mountState:           mountState,
		processes:            make(map[string]*FuseProcess),
		mountedInTable:       mountTableHas,
		lazyUnmount:          umountLazy,
		exitReconcileTimeout: defaultExitReconcileTimeout,
	}

	// Start health checker
	fm.healthCheck = NewHealthChecker(fm)
	go fm.healthCheck.Start()

	return fm
}

// getProcessKey generates a key for process map
func getProcessKey(mntPath, clusterID string) string {
	return fmt.Sprintf("%s@%s", mntPath, clusterID)
}

// StartFuseProcess ensures a healthy FUSE mount exists for the given mount
// point. It reuses a live daemon after PID takeover (SIGUSR1 hot restart),
// restages a stale mount, and records the effective PID in the mount state.
func (fm *FuseManager) StartFuseProcess(ctx context.Context, mntPath, clusterID, masterAddrs, fsPath string, fuseParams map[string]string) error {
	key := getProcessKey(mntPath, clusterID)
	unlockKey, lockErr := fm.lifecycle.acquire(ctx, getMountLifecycleKey(mntPath))
	if lockErr != nil {
		return lockErr
	}
	defer unlockKey()
	start := time.Now()
	oldPID := fm.currentFusePID(key, mntPath, clusterID)

	proc, live := fm.reconcile(key, mntPath, clusterID, nil)
	if live {
		healthy, err := fm.mountReadyForReuse(mntPath)
		if err != nil {
			return err
		}
		if healthy {
			klog.Infof("FUSE mount %s is already live (PID: %d), reusing", mntPath, proc.PID)
			syncErr := fm.syncMountState(proc, masterAddrs, fsPath)
			if oldPID > 0 && oldPID != proc.PID {
				fm.emitD1HotRestartEvent(fuseHotRestartEvent{
					RequestID: generateRequestID(),
					Trigger:   "D1",
					MntPath:   mntPath,
					ClusterID: clusterID,
					OldPID:    oldPID,
					NewPID:    proc.PID,
					Elapsed:   time.Since(start),
					Action:    "adopt_successor",
					Result:    hotRestartResult(syncErr),
					Err:       syncErr,
				})
			}
			return syncErr
		}
		klog.Warningf("FUSE process %s (PID: %d) is alive but mount %s is not usable, restaging", key, proc.PID, mntPath)
		fm.killProcess(proc)
		fm.mutex.Lock()
		if current, ok := fm.processes[key]; ok && current == proc {
			delete(fm.processes, key)
		}
		fm.mutex.Unlock()
	} else {
		fm.mutex.Lock()
		if _, exists := fm.processes[key]; exists {
			delete(fm.processes, key)
		}
		fm.mutex.Unlock()
	}

	// A stale daemon discovered outside the process map must not race with the
	// replacement daemon on the same mount point.
	for _, info := range fm.discoverFuseProcesses(mntPath) {
		if err := fm.killPID(info.PID); err != nil && !errors.Is(err, syscall.ESRCH) {
			klog.Warningf("Failed to stop stray FUSE process %d for %s: %v", info.PID, mntPath, err)
		}
	}

	// Bring the mount point into a state a fresh FUSE process can mount on.
	// An unowned mount left by a previous plugin is detached and restaged, and
	// leftovers in an unmounted directory are cleared.
	reuse, err := fm.prepareMountPoint(mntPath, key)
	if err != nil {
		return err
	}
	if reuse {
		return nil
	}

	spawn := fm.spawnFuseFn
	if spawn == nil {
		spawn = fm.launchFuseProcess
	}
	proc, err = fm.supervisor().Start(ctx, fuseSpawnRequest{
		MntPath:     mntPath,
		ClusterID:   clusterID,
		MasterAddrs: masterAddrs,
		FSPath:      fsPath,
		MountKey:    key,
		FuseParams:  fuseParams,
	}, spawn)
	if err != nil {
		return err
	}
	fm.mutex.Lock()
	fm.processes[key] = proc
	fm.mutex.Unlock()

	klog.Infof("Started FUSE process for %s (PID: %d)", key, proc.PID)

	// Monitor process in background
	go fm.monitorProcess(key, proc)

	if err := fm.syncMountState(proc, masterAddrs, fsPath); err != nil {
		return fmt.Errorf("FUSE started (PID %d) but mount state was not recorded: %w", proc.PID, err)
	}
	return nil
}

func (fm *FuseManager) launchFuseProcess(ctx context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
	fuseBinaryPath := ResolveFuseBinaryPath()
	fuseArgv := BuildFuseExecArgs(FuseExecArgsInput{
		MasterAddrs: req.MasterAddrs,
		FSPath:      req.FSPath,
		MntPath:     req.MntPath,
		Passthrough: req.FuseParams,
	})
	args := []string{fuseBinaryPath}
	if debugEnabled := os.Getenv("FUSE_DEBUG_ENABLED"); debugEnabled == "true" || debugEnabled == "1" {
		args = append(args, "-d")
		klog.Infof("FUSE debug mode enabled for %s", req.MountKey)
	}
	args = append(args, fuseArgv...)

	// Use background context for FUSE process, as it should run independently
	// of the request context. The request context may be cancelled after the
	// request completes, which would terminate the FUSE process.
	cmd := exec.CommandContext(context.Background(), args[0], args[1:]...)

	// Set up log file
	logFile := filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log", strings.ReplaceAll(req.MountKey, "/", "_")))
	logFileHandle, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to create log file: %v", err)
	}
	defer logFileHandle.Close()

	cmd.Stdout = logFileHandle
	cmd.Stderr = logFileHandle

	// Start process
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start FUSE process: %v", err)
	}

	if cmd.Process == nil {
		return nil, fmt.Errorf("FUSE process failed to start")
	}

	// FUSE mount points may take a moment to become accessible. Poll for
	// readiness with a bounded total timeout instead of sleeping a fixed time.
	klog.Infof("Verifying mount point %s for FUSE process (PID: %d)", req.MntPath, cmd.Process.Pid)
	ready, verifyErr := fm.waitForLaunchMountReady(req.MntPath)
	if !ready {
		if verifyErr != nil {
			// Kill the process if mount failed
			klog.Errorf("Mount point verification failed for %s: %v", req.MntPath, verifyErr)
			cmd.Process.Kill()
			cmd.Process.Wait()
			// Do not leave a half-initialized directory behind: the next retry
			// would otherwise fail with "Mnt ... is not empty".
			if cleanupErr := fm.cleanupMountPoint(req.MntPath); cleanupErr != nil {
				klog.Warningf("Failed to clean up mount point %s after verification failure: %v", req.MntPath, cleanupErr)
			}
			return nil, fmt.Errorf("failed to verify mount point: %v", verifyErr)
		}
		// Timeout without a probe result - assume mount is OK if process is running
		klog.Warningf("Mount point verification timeout for %s, but FUSE process is running (PID: %d)", req.MntPath, cmd.Process.Pid)
	} else {
		klog.Infof("Mount point %s verified successfully", req.MntPath)
	}

	startTime, _ := procStartTime(cmd.Process.Pid)
	return &FuseProcess{
		MntPath:     req.MntPath,
		ClusterID:   req.ClusterID,
		MasterAddrs: req.MasterAddrs,
		FSPath:      req.FSPath,
		PID:         cmd.Process.Pid,
		StartTime:   startTime,
		Cmd:         cmd,
		StartedAt:   time.Now(),
	}, nil
}

func (fm *FuseManager) waitForLaunchMountReady(mntPath string) (bool, error) {
	verify := fm.verifyMountPointFn
	if verify == nil {
		verify = fm.verifyMountPoint
	}
	timeout := fm.launchVerifyTimeout
	if timeout <= 0 {
		timeout = fuseLaunchVerifyTimeout
	}
	interval := fm.launchVerifyPollInterval
	if interval <= 0 {
		interval = fuseLaunchVerifyPollInterval
	}
	return waitForMountReady(mntPath, verify, timeout, interval)
}

func waitForMountReady(mntPath string, verify func(string) error, timeout, interval time.Duration) (bool, error) {
	if timeout <= 0 {
		timeout = fuseLaunchVerifyTimeout
	}
	if interval <= 0 {
		interval = fuseLaunchVerifyPollInterval
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var lastErr error
	for {
		result := make(chan error, 1)
		go func() {
			result <- verify(mntPath)
		}()
		select {
		case err := <-result:
			if err == nil {
				return true, nil
			}
			lastErr = err
		case <-ctx.Done():
			return false, lastErr
		}

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return false, lastErr
		case <-timer.C:
		}
	}
}

// syncMountState records the effective FUSE runtime in the persisted state.
// UpsertMountRuntime updates the PID in place and preserves existing volume
// references, so a restage cannot drop a volume a concurrent publish added.
func (fm *FuseManager) syncMountState(proc *FuseProcess, masterAddrs, fsPath string) error {
	if fm.mountState == nil {
		return nil
	}
	clusterID := proc.ClusterID
	if clusterID == "" {
		clusterID = GenerateClusterID(masterAddrs)
	}
	if existing, ok := fm.mountState.GetMount(proc.MntPath, clusterID); ok &&
		existing.FusePID == proc.PID && existing.FSPath != "" && existing.MasterAddrs != "" {
		return nil
	}
	if masterAddrs == "" {
		masterAddrs = proc.MasterAddrs
	}
	if fsPath == "" {
		fsPath = proc.FSPath
	}
	return fm.mountState.UpsertMountRuntime(&MountInfo{
		MntPath:     proc.MntPath,
		FSPath:      fsPath,
		MasterAddrs: masterAddrs,
		ClusterID:   clusterID,
		FusePID:     proc.PID,
		RefCount:    0,
		Volumes:     []string{},
	})
}

func (fm *FuseManager) updateStatePID(mntPath, clusterID string, pid int) error {
	if fm.mountState == nil {
		return nil
	}
	if existing, ok := fm.mountState.GetMount(mntPath, clusterID); ok && existing.FusePID == pid {
		return nil
	}
	return fm.mountState.UpdateFusePID(mntPath, clusterID, pid)
}

// MountReady reports whether the FUSE process and its kernel mount for this
// mount key are live and its persisted PID is current. It never spawns a
// daemon; callers use it to avoid publishing through a dead mount.
func (fm *FuseManager) MountReady(mntPath, clusterID string) (bool, error) {
	key := getProcessKey(mntPath, clusterID)
	unlockKey, lockErr := fm.lifecycle.acquire(context.Background(), getMountLifecycleKey(mntPath))
	if lockErr != nil {
		return false, lockErr
	}
	defer unlockKey()
	start := time.Now()
	oldPID := fm.currentFusePID(key, mntPath, clusterID)

	proc, live := fm.reconcile(key, mntPath, clusterID, nil)
	if !live {
		return false, nil
	}
	healthy, err := fm.mountReadyForReuse(mntPath)
	if err != nil || !healthy {
		return false, err
	}

	if fm.mountState != nil {
		existing, ok := fm.mountState.GetMount(mntPath, clusterID)
		if !ok {
			return false, nil
		}
		if existing.FusePID != proc.PID {
			syncErr := fm.mountState.UpdateFusePID(mntPath, clusterID, proc.PID)
			if oldPID > 0 && oldPID != proc.PID {
				fm.emitD1HotRestartEvent(fuseHotRestartEvent{
					RequestID: generateRequestID(),
					Trigger:   "D1",
					MntPath:   mntPath,
					ClusterID: clusterID,
					OldPID:    oldPID,
					NewPID:    proc.PID,
					Elapsed:   time.Since(start),
					Action:    "adopt_successor",
					Result:    hotRestartResult(syncErr),
					Err:       syncErr,
				})
			}
			if syncErr != nil {
				return false, syncErr
			}
		}
	}
	return true, nil
}

// StopFuseProcess stops a FUSE process and clears its mount state. Any
// underlying failure leaves ownership records intact so the caller can retry
// instead of acknowledging a teardown that did not happen.
func (fm *FuseManager) StopFuseProcess(mntPath, clusterID string) error {
	unlockKey, lockErr := fm.lifecycle.acquire(context.Background(), getMountLifecycleKey(mntPath))
	if lockErr != nil {
		return lockErr
	}
	defer unlockKey()
	return fm.stopFuseProcessLocked(mntPath, clusterID)
}

// stopFuseProcessLocked stops a FUSE process and clears its mount state.
// Callers hold the mount lifecycle lock.
func (fm *FuseManager) stopFuseProcessLocked(mntPath, clusterID string) error {
	key := getProcessKey(mntPath, clusterID)
	fm.mutex.RLock()
	proc, exists := fm.processes[key]
	fm.mutex.RUnlock()
	if !exists {
		klog.Warningf("FUSE process not found for %s, cleaning up mount and state", key)
	}

	lazyUnmount := fm.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	if err := lazyUnmount(mntPath); err != nil {
		klog.Errorf("Failed to unmount %s: %v", mntPath, err)
		return fmt.Errorf("failed to unmount %s: %w", mntPath, err)
	}

	if exists {
		if err := fm.supervisor().Stop(proc); err != nil {
			klog.Errorf("Failed to stop FUSE process %d: %v", proc.PID, err)
			return fmt.Errorf("failed to stop FUSE process %d: %w", proc.PID, err)
		}
	}
	// Stop a successor or stray daemon still serving this mount point.
	for _, info := range fm.discoverFuseProcesses(mntPath) {
		if err := fm.killPID(info.PID); err != nil {
			klog.Errorf("Failed to kill FUSE process %d for %s: %v", info.PID, mntPath, err)
			return fmt.Errorf("failed to kill FUSE process %d for %s: %w", info.PID, mntPath, err)
		}
	}

	// Remove from mount state before dropping local ownership, so a failed
	// state write can still be retried against the same process entry.
	if fm.mountState != nil {
		if err := fm.mountState.RemoveMount(mntPath, clusterID); err != nil {
			klog.Errorf("Failed to remove mount state for %s: %v", key, err)
			return fmt.Errorf("failed to remove mount state for %s: %w", key, err)
		}
	}
	if exists {
		fm.mutex.Lock()
		if current, ok := fm.processes[key]; ok && current == proc {
			delete(fm.processes, key)
		}
		fm.mutex.Unlock()
	}

	klog.Infof("Stopped FUSE process for %s", key)
	return nil
}

// cleanupOrphanMountLocked detaches a runtime mount that has no mount-state
// entry and stops every daemon still serving that mount point. Callers hold
// the mount lifecycle lock and have already verified the path is owned by the
// CSI staging base and that no state entry references it.
func (fm *FuseManager) cleanupOrphanMountLocked(mntPath string) error {
	lazyUnmount := fm.lazyUnmount
	if lazyUnmount == nil {
		lazyUnmount = umountLazy
	}
	if err := lazyUnmount(mntPath); err != nil {
		return fmt.Errorf("failed to unmount %s: %w", mntPath, err)
	}

	fm.mutex.RLock()
	var tracked []*FuseProcess
	var trackedKeys []string
	for key, proc := range fm.processes {
		if proc != nil && proc.MntPath == mntPath {
			tracked = append(tracked, proc)
			trackedKeys = append(trackedKeys, key)
		}
	}
	fm.mutex.RUnlock()
	for i, proc := range tracked {
		if err := fm.supervisor().Stop(proc); err != nil {
			return fmt.Errorf("failed to stop FUSE process %d for %s: %w", proc.PID, mntPath, err)
		}
		fm.mutex.Lock()
		if current, ok := fm.processes[trackedKeys[i]]; ok && current == proc {
			delete(fm.processes, trackedKeys[i])
		}
		fm.mutex.Unlock()
	}

	for _, info := range fm.discoverFuseProcesses(mntPath) {
		if err := fm.killPID(info.PID); err != nil && !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("failed to kill FUSE process %d for %s: %w", info.PID, mntPath, err)
		}
	}
	return nil
}

// GetFuseProcess retrieves FUSE process information
func (fm *FuseManager) GetFuseProcess(mntPath, clusterID string) (*FuseProcess, bool) {
	fm.mutex.RLock()
	defer fm.mutex.RUnlock()

	key := getProcessKey(mntPath, clusterID)
	proc, exists := fm.processes[key]
	if exists {
		// Return a copy
		procCopy := *proc
		return &procCopy, true
	}
	return nil, false
}

func (fm *FuseManager) processAlive(proc *FuseProcess) bool {
	return fm.supervisor().Alive(proc)
}

func (fm *FuseManager) discoverFuseProcesses(mntPath string) []fuseProcInfo {
	return fm.supervisor().Discover(mntPath)
}

func (fm *FuseManager) killPID(pid int) error {
	return fm.supervisor().Kill(pid)
}

func (fm *FuseManager) killProcess(proc *FuseProcess) {
	if proc == nil {
		return
	}
	if err := fm.supervisor().Stop(proc); err != nil {
		klog.Warningf("Failed to kill FUSE process %d: %v", proc.PID, err)
	}
}

// reconcile keeps the process map in sync with a live daemon for the mount.
// Callers hold the per-mount lifecycle lock. An owned PID that is still alive
// is trusted; otherwise /proc is scanned for a successor (SIGUSR1 hot restart
// spawns a new process on the same --mnt-path). It never deletes the caller's
// dead map entry when no successor exists: exit handling owns that transition
// and the persisted PID update.
func (fm *FuseManager) reconcile(key, mntPath, clusterID string, fallback *FuseProcess) (*FuseProcess, bool) {
	fm.mutex.RLock()
	existing, exists := fm.processes[key]
	fm.mutex.RUnlock()
	if exists && fm.processAlive(existing) {
		return existing, true
	}

	var old *FuseProcess
	if exists {
		old = existing
	} else if fallback != nil {
		old = fallback
	}

	matches := fm.discoverFuseProcesses(mntPath)
	adopted, ok := fm.supervisor().Adopt(mntPath, clusterID, old, matches)
	if !ok {
		return nil, false
	}
	fm.mutex.Lock()
	fm.processes[key] = adopted
	fm.mutex.Unlock()
	return adopted, true
}

func (fm *FuseManager) mountReadyForReuse(mntPath string) (bool, error) {
	mounted, err := fm.mountedInTable(mntPath)
	if err != nil {
		return false, fmt.Errorf("cannot inspect mount table for %s: %v", mntPath, err)
	}
	if !mounted {
		return false, nil
	}

	var probeErr error
	if fm.probeMountRootFn != nil {
		probeErr = fm.probeMountRootFn(mntPath)
	} else {
		probeErr = fm.probeFuseMountRoot(mntPath)
	}
	if probeErr != nil {
		if isDeadFuseProbeError(probeErr) {
			klog.Warningf("FUSE mount %s is attached but its connection is dead: %v", mntPath, probeErr)
			return false, nil
		}
		// EIO/timeout can come from an unavailable Curvine backend while the
		// FUSE daemon and connection are healthy. Do not restage in that case.
		klog.Warningf("FUSE mount %s probe failed with %v; keeping mount while backend may be degraded", mntPath, probeErr)
	}
	return true, nil
}

// probeFuseMountRoot bounds hanging stat syscalls to one goroutine per mount
// path. Callers that time out share the in-flight probe and never stack more
// goroutines on the same stuck mount; the entry clears once stat returns.
func (fm *FuseManager) probeFuseMountRoot(mntPath string) error {
	timeout := fm.probeTimeout
	if timeout <= 0 {
		timeout = fuseProbeTimeout
	}
	stat := fm.statMountRootFn
	if stat == nil {
		stat = func(path string) error {
			_, err := os.Stat(path)
			return err
		}
	}

	fm.probeMu.Lock()
	if fm.probeInFlight == nil {
		fm.probeInFlight = make(map[string]*fuseMountProbe)
	}
	probe, ok := fm.probeInFlight[mntPath]
	if !ok {
		probe = &fuseMountProbe{done: make(chan struct{})}
		fm.probeInFlight[mntPath] = probe
		fm.probeMu.Unlock()
		go func() {
			err := stat(mntPath)
			fm.probeMu.Lock()
			probe.err = err
			if fm.probeInFlight[mntPath] == probe {
				delete(fm.probeInFlight, mntPath)
			}
			fm.probeMu.Unlock()
			close(probe.done)
		}()
	} else {
		fm.probeMu.Unlock()
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-probe.done:
		return probe.err
	case <-timer.C:
		return errFuseProbeTimeout
	}
}

func isDeadFuseProbeError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ENOTCONN) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EBADF)
}

// prepareMountPoint decides what to do with an existing mount point. Callers
// hold the per-mount lifecycle lock; map access is guarded separately and the
// long operations run without the manager-wide lock.
//
// A mount that is not in the process map cannot be adopted: embedded mode runs
// the daemon as this container's child, so the mount belongs to a previous
// container (or a surge peer). Reusing it would leave the health checker and
// StopFuseProcess blind to it. Only a mount owned by a running process is
// reused; everything else is detached and restaged.
func (fm *FuseManager) prepareMountPoint(mntPath, key string) (bool, error) {
	fm.mutex.RLock()
	proc, exists := fm.processes[key]
	fm.mutex.RUnlock()
	if exists {
		if fm.processAlive(proc) {
			klog.Infof("Mount point %s is in use by our FUSE process (PID: %d), will reuse", mntPath, proc.PID)
			return true, nil
		}
		fm.mutex.Lock()
		if current, ok := fm.processes[key]; ok && current == proc {
			delete(fm.processes, key)
		}
		fm.mutex.Unlock()
	}

	mounted, err := fm.mountedInTable(mntPath)
	if err != nil {
		return false, fmt.Errorf("cannot inspect mount table for %s: %v", mntPath, err)
	}
	if mounted {
		klog.Warningf("Mount point %s is mounted but not owned by this plugin (stale mount from a previous csi-plugin), detaching and restaging", mntPath)
	} else if dirHasEntries(mntPath) {
		klog.Warningf("Mount point directory %s holds leftovers from a previous FUSE session, clearing it", mntPath)
	} else {
		klog.Infof("Mount point directory %s is ready", mntPath)
		return false, nil
	}

	if err := fm.cleanupMountPoint(mntPath); err != nil {
		return false, err
	}
	return false, nil
}

// mountTableHas reports whether path is listed in the kernel mount table.
// It deliberately does not stat the path: os.Stat on a FUSE mount whose daemon
// died returns ENOTCONN even though the mount is still attached, so a stat-based
// "is it mounted" check skips the unmount for exactly the mounts this recovery
// exists for.
//
// Stale mounts from an earlier container are visible here because the
// daemonset mounts /var/lib/kubelet with mountPropagation: Bidirectional, which
// puts this container's mounts on the host and brings host mounts back into
// this namespace. If the hostPath is narrowed so it no longer covers the
// stage/publish paths, or the propagation is dropped, a live host mount becomes
// invisible here and the recovery path would treat it as detached.
func mountTableHas(path string) (bool, error) {
	mc := newMountCleanup()
	data, err := mc.readInfo()
	if err != nil {
		return false, err
	}
	return mountTableHasData(data, path)
}

// mountTableHasData is the testable half of mountTableHas. The kernel records
// canonical mount points, while the CSI path may traverse a symlinked kubelet
// root; resolve ancestors against mountinfo before comparing, without stat-ing
// the mount endpoint itself (a dead FUSE mount fails that with ENOTCONN).
func mountTableHasData(data []byte, path string) (bool, error) {
	mounts, err := parseMountInfo(data)
	if err != nil {
		return false, err
	}
	mc := newMountCleanup()
	resolved, err := mc.resolveMountPath(context.Background(), path, mounts)
	if err != nil {
		return false, err
	}
	return mounts[resolved], nil
}

// umountLazy detaches path with a lazy unmount, treating "not mounted" and a
// missing path as success. The syscall is used instead of umount(8): it cannot
// block on the FUSE daemon, needs no request context and reports the cases as
// errnos instead of message text (EINVAL: not a mount point, ENOENT: no path).
func umountLazy(path string) error {
	err := syscall.Unmount(path, syscall.MNT_DETACH)
	switch {
	case err == nil,
		errors.Is(err, syscall.EINVAL),
		errors.Is(err, syscall.ENOENT):
		return nil
	default:
		return fmt.Errorf("umount %s: %w", path, err)
	}
}

// dirHasEntries reports whether path exists and contains entries.
func dirHasEntries(path string) bool {
	entries, err := os.ReadDir(path)
	return err == nil && len(entries) > 0
}

// clearDirectoryTree removes the empty directory chains a previous FUSE session
// left under path, refusing to delete anything else: once the path is detached
// from the mount table, a remaining regular file means something nobody here
// understands is in there, and deleting it could lose data.
func clearDirectoryTree(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s exists and is not a directory", path)
	}
	return removeEmptyDirs(path)
}

func removeEmptyDirs(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		child := filepath.Join(path, entry.Name())
		if entry.IsDir() {
			if err := removeEmptyDirs(child); err != nil {
				return err
			}
			continue
		}
		return fmt.Errorf("refusing to delete %s: mount point is not empty after unmount", child)
	}
	return os.Remove(path)
}

// cleanupMountPoint detaches a stale mount (if any) and recreates an empty
// mount point directory so a fresh FUSE process can mount on it.
func (fm *FuseManager) cleanupMountPoint(mntPath string) error {
	mounted, err := fm.mountedInTable(mntPath)
	if err != nil {
		return fmt.Errorf("cannot inspect mount table for %s: %v", mntPath, err)
	}
	if mounted {
		lazyUnmount := fm.lazyUnmount
		if lazyUnmount == nil {
			lazyUnmount = umountLazy
		}
		if err := lazyUnmount(mntPath); err != nil {
			return fmt.Errorf("failed to unmount stale mount point %s: %v", mntPath, err)
		}
		// The detach must be observable in the mount table before the
		// directory is touched: deleting through a still-attached FUSE mount
		// would recurse into the Curvine namespace.
		stillMounted, err := fm.mountedInTable(mntPath)
		if err != nil {
			return fmt.Errorf("cannot verify unmount of %s: %v", mntPath, err)
		}
		if stillMounted {
			return fmt.Errorf("mount point %s is still mounted after unmount", mntPath)
		}
		klog.Infof("Successfully unmounted stale mount point: %s", mntPath)
	}

	if err := clearDirectoryTree(mntPath); err != nil {
		return fmt.Errorf("failed to clear mount point directory %s: %v", mntPath, err)
	}
	if err := os.MkdirAll(mntPath, 0750); err != nil {
		return fmt.Errorf("failed to recreate mount point directory %s: %v", mntPath, err)
	}
	return nil
}

// verifyMountPoint verifies that mount point is accessible
func (fm *FuseManager) verifyMountPoint(mntPath string) error {
	// Check if directory exists
	if _, err := os.Stat(mntPath); err != nil {
		return fmt.Errorf("mount point does not exist: %v", err)
	}

	// Check if it's a mount point
	cmd := exec.Command("mountpoint", "-q", mntPath)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("not a mount point: %v", err)
	}

	return nil
}

// unmount unmounts a mount point
func (fm *FuseManager) unmount(mntPath string) error {
	cmd := exec.Command("umount", mntPath)
	output, err := cmd.CombinedOutput()
	if err != nil {
		// Check if already unmounted
		if strings.Contains(string(output), "not mounted") {
			return nil
		}
		return fmt.Errorf("failed to unmount %s: %v, output: %s", mntPath, err, string(output))
	}
	return nil
}

// monitorProcess monitors a FUSE process and handles abnormal exits
func (fm *FuseManager) monitorProcess(key string, proc *FuseProcess) {
	if proc.Cmd == nil || proc.Cmd.Process == nil {
		return
	}

	state, err := proc.Cmd.Process.Wait()
	if err != nil {
		klog.Errorf("Error waiting for FUSE process %s (PID: %d): %v", key, proc.PID, err)
	} else if !state.Success() {
		klog.Errorf("FUSE process %s (PID: %d) exited unexpectedly with code %d", key, proc.PID, state.ExitCode())
	} else {
		klog.Infof("FUSE process %s (PID: %d) exited cleanly, checking for hot-restart successor", key, proc.PID)
	}
	fm.handleProcessExit(key, proc)
}

// handleProcessExit reconciles the process map and persisted PID after a daemon
// exits. A SIGUSR1 hot restart exits the old process after spawning a successor
// with the same --mnt-path; that successor is adopted and its PID persisted.
func (fm *FuseManager) handleProcessExit(key string, proc *FuseProcess) {
	if proc == nil {
		return
	}
	start := time.Now()
	unlockKey, lockErr := fm.lifecycle.acquire(context.Background(), getMountLifecycleKey(proc.MntPath))
	if lockErr != nil {
		return
	}
	defer unlockKey()

	fm.mutex.Lock()
	current, ok := fm.processes[key]
	if !ok || current != proc {
		fm.mutex.Unlock()
		return
	}
	if current.exiting {
		fm.mutex.Unlock()
		return
	}
	current.exiting = true
	fm.mutex.Unlock()
	requestID := generateRequestID()

	if proc.adopted {
		reapAdoptedProcess(proc)
	}

	deadline := time.Now().Add(fm.exitReconcileTimeout)
	for {
		fm.mutex.RLock()
		current, ok = fm.processes[key]
		fm.mutex.RUnlock()
		if !ok || current != proc {
			return
		}
		adopted, live := fm.reconcile(key, proc.MntPath, proc.ClusterID, proc)
		if live {
			ev := fuseHotRestartEvent{
				RequestID: requestID,
				Trigger:   "D1",
				MountKey:  mountKeyFromMntPath(proc.MntPath),
				MntPath:   proc.MntPath,
				ClusterID: adopted.ClusterID,
				Volumes:   fm.mountVolumeIDs(proc.MntPath, adopted.ClusterID),
				OldPID:    proc.PID,
				NewPID:    adopted.PID,
				Elapsed:   time.Since(start),
				Action:    "adopt_successor",
			}
			if err := fm.updateStatePID(proc.MntPath, adopted.ClusterID, adopted.PID); err != nil {
				ev.Result = "failed"
				ev.Err = err
				fm.emitD1HotRestartEvent(ev)
			} else {
				ev.Result = "completed"
				fm.emitD1HotRestartEvent(ev)
			}
			go fm.watchAdoptedProcess(key, adopted)
			return
		}
		if fm.exitReconcileTimeout <= 0 || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	fm.mutex.Lock()
	current, ok = fm.processes[key]
	if ok && current == proc {
		delete(fm.processes, key)
	}
	fm.mutex.Unlock()

	fallback := fuseHotRestartEvent{
		RequestID: requestID,
		Trigger:   "D1",
		MountKey:  mountKeyFromMntPath(proc.MntPath),
		MntPath:   proc.MntPath,
		ClusterID: proc.ClusterID,
		Volumes:   fm.mountVolumeIDs(proc.MntPath, proc.ClusterID),
		OldPID:    proc.PID,
		Elapsed:   time.Since(start),
		Action:    "clear_fuse_pid",
		Result:    "no_successor",
	}
	fm.emitD1HotRestartEvent(fallback)
	if err := fm.updateStatePID(proc.MntPath, proc.ClusterID, 0); err != nil {
		fallback.Result = "failed"
		fallback.Err = err
		fallback.Elapsed = time.Since(start)
		fm.emitD1HotRestartEvent(fallback)
	}
}

// watchAdoptedProcess polls a FUSE successor that is not our direct child (so
// Wait is unavailable) and reconciles its exit or next hot restart.
func (fm *FuseManager) watchAdoptedProcess(key string, proc *FuseProcess) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for range ticker.C {
		fm.mutex.RLock()
		current, ok := fm.processes[key]
		alive := ok && current == proc && fm.processAlive(proc)
		fm.mutex.RUnlock()
		if !ok || current != proc {
			return
		}
		if alive {
			continue
		}
		fm.handleProcessExit(key, proc)
		return
	}
}

// reapAdoptedProcess collects a SIGUSR1 successor, which was reparented to the
// container's PID 1 when its parent exited. Without this wait4 the killed
// successor stays as a zombie entry in /proc and can be mistaken for alive by
// a signal-0 check.
func reapAdoptedProcess(proc *FuseProcess) {
	if proc == nil || !proc.adopted || proc.PID <= 0 {
		return
	}
	var status syscall.WaitStatus
	for i := 0; i < 20; i++ {
		pid, err := syscall.Wait4(proc.PID, &status, syscall.WNOHANG, nil)
		if pid == proc.PID || errors.Is(err, syscall.ECHILD) {
			return
		}
		if err != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// isProcessRunning checks if a process is still running
func isProcessRunning(pid int) bool {
	process, err := os.FindProcess(pid)
	if err != nil {
		return false
	}

	// Send signal 0 to check if process exists
	// Signal 0 doesn't actually send a signal, it just checks if the process exists
	err = process.Signal(syscall.Signal(0))
	if err != nil {
		// Process doesn't exist or we don't have permission
		return false
	}
	return true
}

// listAllFuseProcesses scans /proc for every live curvine-fuse daemon and
// reports the mount path from its command line. A failure to read /proc is
// returned so callers can skip cleanup rather than treat it as no daemons.
func listAllFuseProcesses() ([]fuseProcInfo, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	var procs []fuseProcInfo
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		args, err := procCmdline(pid)
		if err != nil {
			continue
		}
		mntPath, ok := cmdlineMountPath(args)
		if !ok {
			continue
		}
		state, startTime, err := procStat(pid)
		if err != nil || state == "Z" || state == "X" || state == "x" {
			continue
		}
		procs = append(procs, fuseProcInfo{PID: pid, StartTime: startTime, MntPath: mntPath})
	}
	sort.Slice(procs, func(i, j int) bool { return procs[i].PID < procs[j].PID })
	return procs, nil
}

// listFuseProcesses scans /proc for curvine-fuse daemons serving mntPath.
func listFuseProcesses(mntPath string) []fuseProcInfo {
	procs, err := listAllFuseProcesses()
	if err != nil {
		return nil
	}
	filtered := make([]fuseProcInfo, 0, len(procs))
	for _, info := range procs {
		if info.MntPath == mntPath {
			filtered = append(filtered, info)
		}
	}
	return filtered
}

func cmdlineMountPath(args []string) (string, bool) {
	if len(args) == 0 || filepath.Base(args[0]) != "curvine-fuse" {
		return "", false
	}
	for i := 1; i < len(args); i++ {
		if args[i] == "--mnt-path" && i+1 < len(args) && args[i+1] != "" {
			return args[i+1], true
		}
		if strings.HasPrefix(args[i], "--mnt-path=") {
			value := strings.TrimPrefix(args[i], "--mnt-path=")
			if value != "" {
				return value, true
			}
		}
	}
	return "", false
}

func cmdlineServesMount(args []string, mntPath string) bool {
	got, ok := cmdlineMountPath(args)
	return ok && got == mntPath
}

// procStat returns the process state and start time (clock ticks since boot) so
// PID reuse or a zombie cannot be mistaken for the live FUSE daemon.
func procStat(pid int) (string, string, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return "", "", err
	}
	text := string(data)
	closeIdx := strings.LastIndexByte(text, ')')
	if closeIdx < 0 || closeIdx+1 >= len(text) {
		return "", "", fmt.Errorf("malformed proc stat for %d", pid)
	}
	fields := strings.Fields(text[closeIdx+1:])
	// fields[0] is state (field 3); starttime is field 22.
	if len(fields) <= 19 {
		return "", "", fmt.Errorf("short proc stat for %d", pid)
	}
	return fields[0], fields[19], nil
}

func procStartTime(pid int) (string, error) {
	_, startTime, err := procStat(pid)
	return startTime, err
}

// StopBackground stops the health checker and waits for it to exit.
func (fm *FuseManager) StopBackground() {
	if fm.healthCheck != nil {
		fm.healthCheck.Stop()
	}
}

// ResolveHealthCheckInterval returns the configured health check interval.
// Invalid values fall back to the conservative default.
func ResolveHealthCheckInterval() time.Duration {
	raw := strings.TrimSpace(os.Getenv(EnvHealthCheckInterval))
	if raw == "" {
		return defaultHealthCheckInterval
	}
	interval, err := time.ParseDuration(raw)
	if err != nil || interval < minHealthCheckInterval {
		klog.Errorf("%s must be a duration >= %s, got %q: using %s",
			EnvHealthCheckInterval, minHealthCheckInterval, raw, defaultHealthCheckInterval)
		return defaultHealthCheckInterval
	}
	return interval
}

// HealthChecker periodically checks FUSE process and mount health
type HealthChecker struct {
	fm            *FuseManager
	checkInterval time.Duration
	stopCh        chan struct{}
	doneCh        chan struct{}
	stopOnce      sync.Once
	mu            sync.Mutex
	started       bool
	stopped       bool
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(fm *FuseManager) *HealthChecker {
	return &HealthChecker{
		fm:            fm,
		checkInterval: ResolveHealthCheckInterval(),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
}

// Start starts the health checker
func (hc *HealthChecker) Start() {
	hc.mu.Lock()
	hc.started = true
	shouldReturn := hc.stopped
	hc.mu.Unlock()
	if shouldReturn {
		close(hc.doneCh)
		return
	}
	defer close(hc.doneCh)
	interval := hc.checkInterval
	if interval <= 0 {
		interval = defaultHealthCheckInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hc.checkHealth()
		case <-hc.stopCh:
			return
		}
	}
}

// Stop stops the health checker and waits for a running loop to exit.
func (hc *HealthChecker) Stop() {
	hc.mu.Lock()
	hc.stopped = true
	started := hc.started
	hc.mu.Unlock()
	hc.stopOnce.Do(func() { close(hc.stopCh) })
	if started {
		<-hc.doneCh
	}
}

// checkHealth checks health of all FUSE processes
func (hc *HealthChecker) checkHealth() {
	hc.fm.mutex.RLock()
	processes := make([]*FuseProcess, 0, len(hc.fm.processes))
	for _, proc := range hc.fm.processes {
		processes = append(processes, proc)
	}
	hc.fm.mutex.RUnlock()

	for _, proc := range processes {
		key := getProcessKey(proc.MntPath, proc.ClusterID)
		if !hc.fm.processAlive(proc) {
			klog.Warningf("FUSE process for %s@%s (PID: %d) is not running, reconciling",
				proc.MntPath, proc.ClusterID, proc.PID)
			hc.fm.handleProcessExit(key, proc)
			continue
		}
		healthy, err := hc.fm.mountReadyForReuse(proc.MntPath)
		if err != nil {
			klog.Warningf("Health check cannot inspect mount for %s (PID: %d): %v; keeping process",
				key, proc.PID, err)
			continue
		}
		if healthy {
			continue
		}
		klog.Warningf("FUSE process for %s (PID: %d) is alive but its mount is unusable, recovering",
			key, proc.PID)
		hc.fm.recoverUnusableMount(key, proc)
	}
}

// recoverUnusableMount stops a live daemon whose mount was proven detached or
// disconnected and clears its persisted PID, preserving volume references so
// the next stage/publish restages the mount. Backend EIO/timeout are not
// treated as unusable by mountReadyForReuse.
func (fm *FuseManager) recoverUnusableMount(key string, proc *FuseProcess) {
	if proc == nil {
		return
	}
	unlockKey, lockErr := fm.lifecycle.acquire(context.Background(), getMountLifecycleKey(proc.MntPath))
	if lockErr != nil {
		return
	}
	defer unlockKey()

	fm.mutex.Lock()
	current, ok := fm.processes[key]
	if !ok || current != proc || current.exiting {
		fm.mutex.Unlock()
		return
	}
	current.exiting = true
	fm.mutex.Unlock()

	if err := fm.supervisor().Stop(proc); err != nil {
		klog.Warningf("Health check failed to stop unusable FUSE process %d for %s: %v", proc.PID, key, err)
		fm.mutex.Lock()
		if cur, ok := fm.processes[key]; ok && cur == proc {
			cur.exiting = false
		}
		fm.mutex.Unlock()
		return
	}

	fm.mutex.Lock()
	if cur, ok := fm.processes[key]; ok && cur == proc {
		delete(fm.processes, key)
	}
	fm.mutex.Unlock()

	if err := fm.updateStatePID(proc.MntPath, proc.ClusterID, 0); err != nil {
		klog.Warningf("Health check failed to clear persisted PID for %s: %v", key, err)
	}
	klog.Warningf("Health check stopped FUSE process %d for %s after mount became unusable", proc.PID, key)
}
