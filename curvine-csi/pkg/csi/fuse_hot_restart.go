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
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/klog"
)

const (
	defaultHotRestartTimeout      = 10 * time.Second
	maxHotRestartTimeout          = 60 * time.Second
	defaultHotRestartPollInterval = 100 * time.Millisecond

	HotRestartStatusTriggered = "triggered"
	HotRestartStatusCompleted = "completed"
	HotRestartStatusFailed    = "failed"
	HotRestartStatusNotFound  = "not_found"
	HotRestartStatusInvalid   = "invalid"
)

var (
	ErrHotRestartMountNotFound      = errors.New("hot restart target mount not found")
	ErrHotRestartInvalidTarget      = errors.New("invalid hot restart target")
	ErrHotRestartNoLiveProcess      = errors.New("no live FUSE process for target mount")
	ErrHotRestartProcInspection     = errors.New("failed to inspect FUSE process command line")
	ErrHotRestartSignalFailed       = errors.New("failed to signal FUSE process")
	ErrHotRestartSuccessorMismatch  = errors.New("FUSE hot restart successor argv mismatch")
	ErrHotRestartMultipleSuccessors = errors.New("multiple FUSE successors found for target mount")
	ErrHotRestartMountNotReady      = errors.New("FUSE mount not present in mount table after hot restart")
	ErrHotRestartTimeout            = errors.New("timed out waiting for FUSE hot restart successor")
	ErrHotRestartStateSync          = errors.New("failed to sync successor FUSE PID to mount state")
	ErrHotRestartUnsupported        = errors.New("hot restart is only supported in embedded mode")
)

type HotRestartRequest struct {
	RequestID string `json:"requestId,omitempty"`
	VolumeID  string `json:"volumeId,omitempty"`
	MountKey  string `json:"mountKey,omitempty"`
	MntPath   string `json:"mntPath,omitempty"`
	ClusterID string `json:"clusterId,omitempty"`
	Wait      *bool  `json:"wait,omitempty"`
	TimeoutMs int64  `json:"timeoutMs,omitempty"`
}

type HotRestartResult struct {
	OperationID string `json:"operationId,omitempty"`
	RequestID   string `json:"requestId,omitempty"`
	Status      string `json:"status"`
	MountKey    string `json:"mountKey,omitempty"`
	MntPath     string `json:"mntPath,omitempty"`
	ClusterID   string `json:"clusterId,omitempty"`
	OldPID      int    `json:"oldPid,omitempty"`
	NewPID      int    `json:"newPid,omitempty"`
	ElapsedMs   int64  `json:"elapsedMs"`
	ErrorCode   string `json:"errorCode,omitempty"`
	Message     string `json:"message,omitempty"`
}

func mountKeyFromMntPath(mntPath string) string {
	clean := filepath.Clean(strings.TrimSpace(mntPath))
	if clean == "" || clean == "." {
		return ""
	}
	if filepath.Base(clean) == "fuse-mount" {
		parent := filepath.Base(filepath.Dir(clean))
		if parent != "" && parent != "." && parent != string(filepath.Separator) {
			return parent
		}
	}
	return clean
}

func (fm *FuseManager) processCmdline(pid int) ([]string, error) {
	if fm.cmdlineFn != nil {
		return fm.cmdlineFn(pid)
	}
	return procCmdline(pid)
}

// HotRestart triggers the upstream SIGUSR1 in-place restart for one mount and
// adopts the successor under the per-mount lifecycle lock. Callers must ensure
// the target has already been validated against mount state.
func (fm *FuseManager) HotRestart(ctx context.Context, mntPath, clusterID string, timeout time.Duration, requestID string) (res HotRestartResult, err error) {
	start := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	if requestID == "" {
		requestID = generateRequestID()
	}
	res = HotRestartResult{
		RequestID: requestID,
		MountKey:  mountKeyFromMntPath(mntPath),
		MntPath:   mntPath,
		ClusterID: clusterID,
	}
	mountKey := res.MountKey
	defer func() {
		res.ElapsedMs = time.Since(start).Milliseconds()
		if err != nil {
			klog.Warningf("HotRestart: requestID=%s mountKey=%s mntPath=%s clusterID=%s oldPID=%d newPID=%d elapsed=%s action=hot_restart result=failed sig=SIGUSR1 error=%v",
				requestID, mountKey, mntPath, clusterID, res.OldPID, res.NewPID, time.Since(start), err)
		}
	}()

	if mntPath == "" || clusterID == "" {
		return res, fmt.Errorf("%w: mount path and cluster ID are required", ErrHotRestartInvalidTarget)
	}
	if timeout <= 0 {
		timeout = defaultHotRestartTimeout
	}
	if timeout > maxHotRestartTimeout {
		timeout = maxHotRestartTimeout
	}

	lockCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	unlockKey, lockErr := fm.lifecycle.acquire(lockCtx, getMountLifecycleKey(mntPath))
	if lockErr != nil {
		if errors.Is(lockErr, context.DeadlineExceeded) {
			return res, fmt.Errorf("%w: lifecycle lock: %v", ErrHotRestartTimeout, lockErr)
		}
		return res, lockErr
	}
	defer unlockKey()

	if fm.mountState != nil {
		if _, ok := fm.mountState.GetMount(mntPath, clusterID); !ok {
			return res, fmt.Errorf("%w: %s@%s", ErrHotRestartMountNotFound, mntPath, clusterID)
		}
	}

	key := getProcessKey(mntPath, clusterID)
	proc, live := fm.reconcile(key, mntPath, clusterID, nil)
	if !live || proc == nil || proc.PID <= 0 {
		return res, fmt.Errorf("%w: %s", ErrHotRestartNoLiveProcess, key)
	}
	oldPID := proc.PID
	res.OldPID = oldPID

	oldArgs, err := fm.processCmdline(oldPID)
	if err != nil {
		return res, fmt.Errorf("%w: pid %d: %v", ErrHotRestartProcInspection, oldPID, err)
	}

	signalPID := fm.signalPIDFn
	if signalPID == nil {
		signalPID = func(pid int, sig syscall.Signal) error {
			return syscall.Kill(pid, sig)
		}
	}
	klog.Infof("HotRestart: requestID=%s mountKey=%s mntPath=%s clusterID=%s oldPID=%d action=trigger_sigusr1 result=triggered sig=SIGUSR1",
		requestID, mountKey, mntPath, clusterID, oldPID)
	if err := signalPID(oldPID, syscall.SIGUSR1); err != nil {
		return res, fmt.Errorf("%w: pid %d: %v", ErrHotRestartSignalFailed, oldPID, err)
	}

	poll := fm.hotRestartPollInterval
	if poll <= 0 {
		poll = defaultHotRestartPollInterval
	}
	deadline := time.Now().Add(timeout)
	var lastPIDs []int
	for {
		oldAlive := fm.processAlive(proc)
		matches := fm.discoverFuseProcesses(mntPath)
		successors := make([]fuseProcInfo, 0, len(matches))
		lastPIDs = lastPIDs[:0]
		for _, info := range matches {
			if info.PID <= 0 {
				continue
			}
			lastPIDs = append(lastPIDs, info.PID)
			if info.PID != oldPID {
				successors = append(successors, info)
			}
		}
		if !oldAlive {
			switch len(successors) {
			case 1:
				return fm.finishHotRestart(
					mntPath, clusterID, key, mountKey, requestID, start,
					proc, oldPID, oldArgs, successors[0], &res,
				)
			case 0:
				// Wait for the successor to appear within the restart window.
			default:
				return res, fmt.Errorf("%w: %s pids=%v", ErrHotRestartMultipleSuccessors, mntPath, lastPIDs)
			}
		}

		if !time.Now().Before(deadline) {
			return res, fmt.Errorf("%w: %s oldPID=%d observedPIDs=%v", ErrHotRestartTimeout, mntPath, oldPID, lastPIDs)
		}
		sleep := poll
		if remaining := time.Until(deadline); remaining < sleep {
			sleep = remaining
		}
		if sleep <= 0 {
			continue
		}
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return res, ctx.Err()
		case <-timer.C:
		}
	}
}

func (fm *FuseManager) finishHotRestart(
	mntPath, clusterID, key, mountKey, requestID string,
	start time.Time,
	proc *FuseProcess,
	oldPID int,
	oldArgs []string,
	successor fuseProcInfo,
	res *HotRestartResult,
) (HotRestartResult, error) {
	mountedFn := fm.mountedInTable
	if mountedFn == nil {
		mountedFn = mountTableHas
	}
	mounted, mountErr := mountedFn(mntPath)
	if mountErr != nil {
		return *res, fmt.Errorf("%w: inspect mount table for %s: %v", ErrHotRestartMountNotReady, mntPath, mountErr)
	}
	if !mounted {
		return *res, fmt.Errorf("%w: %s", ErrHotRestartMountNotReady, mntPath)
	}

	newArgs, err := fm.processCmdline(successor.PID)
	if err != nil {
		return *res, fmt.Errorf("%w: successor pid %d: %v", ErrHotRestartProcInspection, successor.PID, err)
	}
	if !reflect.DeepEqual(oldArgs, newArgs) {
		return *res, fmt.Errorf("%w: oldPID=%d oldArgs=%v newPID=%d newArgs=%v",
			ErrHotRestartSuccessorMismatch, oldPID, oldArgs, successor.PID, newArgs)
	}

	adopted, ok := fm.supervisor().Adopt(mntPath, clusterID, proc, []fuseProcInfo{successor})
	if !ok {
		return *res, fmt.Errorf("%w: %s", ErrHotRestartNoLiveProcess, key)
	}
	adopted.MntPath = mntPath
	fm.mutex.Lock()
	fm.processes[key] = adopted
	fm.mutex.Unlock()
	if proc.adopted {
		reapAdoptedProcess(proc)
	}
	go fm.watchAdoptedProcess(key, adopted)
	res.NewPID = adopted.PID

	if err := fm.updateStatePID(mntPath, adopted.ClusterID, adopted.PID); err != nil {
		return *res, fmt.Errorf("%w: %v", ErrHotRestartStateSync, err)
	}
	elapsed := time.Since(start)
	klog.Infof("HotRestart: requestID=%s mountKey=%s mntPath=%s clusterID=%s oldPID=%d newPID=%d elapsed=%s action=hot_restart result=completed sig=SIGUSR1",
		requestID, mountKey, mntPath, clusterID, oldPID, adopted.PID, elapsed)
	return *res, nil
}

func hotRestartTimeoutFromRequest(ms int64) time.Duration {
	if ms <= 0 {
		return defaultHotRestartTimeout
	}
	d := time.Duration(ms) * time.Millisecond
	if d > maxHotRestartTimeout {
		return maxHotRestartTimeout
	}
	return d
}

func hotRestartStatusForError(err error) string {
	switch {
	case err == nil:
		return HotRestartStatusCompleted
	case errors.Is(err, ErrHotRestartMountNotFound):
		return HotRestartStatusNotFound
	case errors.Is(err, ErrHotRestartInvalidTarget):
		return HotRestartStatusInvalid
	default:
		return HotRestartStatusFailed
	}
}

func hotRestartErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrHotRestartMountNotFound):
		return "mount_not_found"
	case errors.Is(err, ErrHotRestartInvalidTarget):
		return "invalid_target"
	case errors.Is(err, ErrHotRestartNoLiveProcess):
		return "no_live_fuse"
	case errors.Is(err, ErrHotRestartProcInspection):
		return "inspect_failed"
	case errors.Is(err, ErrHotRestartSignalFailed):
		return "signal_failed"
	case errors.Is(err, ErrHotRestartSuccessorMismatch):
		return "successor_argv_mismatch"
	case errors.Is(err, ErrHotRestartMultipleSuccessors):
		return "multiple_successors"
	case errors.Is(err, ErrHotRestartMountNotReady):
		return "mount_not_ready"
	case errors.Is(err, ErrHotRestartTimeout):
		return "successor_timeout"
	case errors.Is(err, ErrHotRestartStateSync):
		return "state_sync_failed"
	case errors.Is(err, ErrHotRestartUnsupported):
		return "unsupported"
	default:
		return "hot_restart_failed"
	}
}

type hotRestartTarget struct {
	mountKey  string
	mntPath   string
	clusterID string
}

func isSafeMountKey(mountKey string) bool {
	if mountKey == "" || mountKey == "." || mountKey == ".." || len(mountKey) > 256 {
		return false
	}
	for _, r := range mountKey {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '-' || r == '_':
		default:
			return false
		}
	}
	return true
}

func (n *nodeService) invalidHotRestartTarget(req HotRestartRequest, message string) (HotRestartResult, error) {
	res := HotRestartResult{
		RequestID: req.RequestID,
		Status:    HotRestartStatusInvalid,
		ErrorCode: "invalid_target",
		Message:   message,
		MountKey:  strings.TrimSpace(req.MountKey),
		MntPath:   strings.TrimSpace(req.MntPath),
		ClusterID: strings.TrimSpace(req.ClusterID),
	}
	return res, fmt.Errorf("%w: %s", ErrHotRestartInvalidTarget, message)
}

func (n *nodeService) notFoundHotRestartTarget(req HotRestartRequest, message string) (HotRestartResult, error) {
	res := HotRestartResult{
		RequestID: req.RequestID,
		Status:    HotRestartStatusNotFound,
		ErrorCode: "mount_not_found",
		Message:   message,
		MountKey:  strings.TrimSpace(req.MountKey),
		MntPath:   strings.TrimSpace(req.MntPath),
		ClusterID: strings.TrimSpace(req.ClusterID),
	}
	return res, fmt.Errorf("%w: %s", ErrHotRestartMountNotFound, message)
}

func (n *nodeService) resolveHotRestartTarget(req HotRestartRequest) (hotRestartTarget, HotRestartResult, error) {
	selectors := 0
	if strings.TrimSpace(req.VolumeID) != "" {
		selectors++
	}
	if strings.TrimSpace(req.MountKey) != "" {
		selectors++
	}
	if strings.TrimSpace(req.MntPath) != "" {
		selectors++
	}
	if selectors != 1 {
		res, err := n.invalidHotRestartTarget(req, "exactly one of volumeId, mountKey, or mntPath is required")
		return hotRestartTarget{}, res, err
	}

	staging := ResolveFuseStagingBaseDir()
	clusterFilter := strings.TrimSpace(req.ClusterID)
	var mount *MountInfo

	switch {
	case strings.TrimSpace(req.VolumeID) != "":
		volumeID := strings.TrimSpace(req.VolumeID)
		found, ok := n.lookupVolumeMount(volumeID)
		if !ok || found == nil {
			res, err := n.notFoundHotRestartTarget(req, fmt.Sprintf("volume %s is not mounted", volumeID))
			return hotRestartTarget{}, res, err
		}
		// lookupVolumeMount has a legacy structured-handle fallback for reads;
		// an explicit restart target must be an exact mounted reference so a
		// typo or deleted volume can never restart an unrelated shared mount.
		if !mountReferencesVolume(found, volumeID) {
			res, err := n.notFoundHotRestartTarget(req, fmt.Sprintf("volume %s is not registered on its mount", volumeID))
			return hotRestartTarget{}, res, err
		}
		mount = found
	case strings.TrimSpace(req.MountKey) != "":
		mountKey := strings.TrimSpace(req.MountKey)
		if !isSafeMountKey(mountKey) {
			res, err := n.invalidHotRestartTarget(req, fmt.Sprintf("invalid mountKey %q", req.MountKey))
			return hotRestartTarget{}, res, err
		}
		mntPath := ComputeFuseMntPath(mountKey)
		var ambiguous bool
		mount, ambiguous = n.findMountByPath(mntPath, clusterFilter)
		if ambiguous {
			res, err := n.invalidHotRestartTarget(req, fmt.Sprintf("mountKey %s is ambiguous; specify clusterId", mountKey))
			return hotRestartTarget{}, res, err
		}
		if mount == nil {
			res, err := n.notFoundHotRestartTarget(req, fmt.Sprintf("mountKey %s is not mounted", mountKey))
			return hotRestartTarget{}, res, err
		}
	case strings.TrimSpace(req.MntPath) != "":
		mntPath := filepath.Clean(strings.TrimSpace(req.MntPath))
		if !isCSIFusePath(staging, mntPath) {
			res, err := n.invalidHotRestartTarget(req, fmt.Sprintf("mntPath %q is not a managed CSI FUSE path", req.MntPath))
			return hotRestartTarget{}, res, err
		}
		var ambiguous bool
		mount, ambiguous = n.findMountByPath(mntPath, clusterFilter)
		if ambiguous {
			res, err := n.invalidHotRestartTarget(req, fmt.Sprintf("mntPath %s is ambiguous; specify clusterId", mntPath))
			return hotRestartTarget{}, res, err
		}
		if mount == nil {
			res, err := n.notFoundHotRestartTarget(req, fmt.Sprintf("mount path %s is not mounted", mntPath))
			return hotRestartTarget{}, res, err
		}
	}

	if mount == nil {
		res, err := n.notFoundHotRestartTarget(req, "mount not found")
		return hotRestartTarget{}, res, err
	}
	if clusterFilter != "" && mount.ClusterID != clusterFilter {
		res, err := n.notFoundHotRestartTarget(req, fmt.Sprintf("mount cluster %s does not match clusterId %s", mount.ClusterID, clusterFilter))
		return hotRestartTarget{}, res, err
	}
	if !isCSIFusePath(staging, mount.MntPath) {
		res, err := n.invalidHotRestartTarget(req, fmt.Sprintf("resolved mount path %q is outside %s", mount.MntPath, staging))
		return hotRestartTarget{}, res, err
	}
	mountKey := mountKeyFromMntPath(mount.MntPath)
	if requestedKey := strings.TrimSpace(req.MountKey); requestedKey != "" && requestedKey != mountKey {
		res, err := n.invalidHotRestartTarget(req, fmt.Sprintf("mountKey %q resolved to unexpected path %s", requestedKey, mount.MntPath))
		return hotRestartTarget{}, res, err
	}
	return hotRestartTarget{
		mountKey:  mountKey,
		mntPath:   mount.MntPath,
		clusterID: mount.ClusterID,
	}, HotRestartResult{}, nil
}

func mountReferencesVolume(mount *MountInfo, volumeID string) bool {
	if mount == nil || volumeID == "" {
		return false
	}
	for _, id := range mount.Volumes {
		if id == volumeID {
			return true
		}
	}
	for _, id := range mount.StageVolumes {
		if id == volumeID {
			return true
		}
	}
	return false
}

func (n *nodeService) findMountByPath(mntPath, clusterFilter string) (*MountInfo, bool) {
	if n.mountState == nil {
		return nil, false
	}
	var matches []*MountInfo
	for _, mount := range n.mountState.GetAllMounts() {
		if mount == nil || mount.MntPath != mntPath {
			continue
		}
		if clusterFilter != "" && mount.ClusterID != clusterFilter {
			continue
		}
		matches = append(matches, mount)
	}
	switch len(matches) {
	case 0:
		return nil, false
	case 1:
		return matches[0], false
	default:
		klog.Warningf("HotRestart target %s is ambiguous across %d mounts; clusterId filter required", mntPath, len(matches))
		return nil, true
	}
}

type hotRestartOp struct {
	mu   sync.Mutex
	snap HotRestartResult
	err  error
	done chan struct{}
}

func (o *hotRestartOp) current() (HotRestartResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.snap, o.err
}

func (o *hotRestartOp) finish(res HotRestartResult, err error) {
	o.mu.Lock()
	o.snap = res
	o.err = err
	o.mu.Unlock()
	close(o.done)
}

type hotRestartOperations struct {
	mu     sync.Mutex
	active map[string]*hotRestartOp
	ops    map[string]*hotRestartOp
	order  []string
}

func (m *hotRestartOperations) startOrJoin(targetKey, requestID string, target hotRestartTarget) (*hotRestartOp, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil {
		m.active = make(map[string]*hotRestartOp)
	}
	if m.ops == nil {
		m.ops = make(map[string]*hotRestartOp)
	}
	if op, ok := m.active[targetKey]; ok {
		return op, false
	}
	opID := fmt.Sprintf("hr-%s", generateRequestID())
	if requestID == "" {
		requestID = opID
	}
	op := &hotRestartOp{
		done: make(chan struct{}),
		snap: HotRestartResult{
			OperationID: opID,
			RequestID:   requestID,
			Status:      HotRestartStatusTriggered,
			MountKey:    target.mountKey,
			MntPath:     target.mntPath,
			ClusterID:   target.clusterID,
		},
	}
	m.active[targetKey] = op
	m.ops[opID] = op
	m.order = append(m.order, opID)
	for len(m.order) > 64 {
		removed := false
		for i, id := range m.order {
			oldOp, ok := m.ops[id]
			if ok {
				select {
				case <-oldOp.done:
				default:
					continue
				}
				delete(m.ops, id)
			}
			m.order = append(m.order[:i], m.order[i+1:]...)
			removed = true
			break
		}
		if !removed {
			break
		}
	}
	return op, true
}

func (m *hotRestartOperations) finish(targetKey, opID string, op *hotRestartOp, res HotRestartResult, err error) {
	op.finish(res, err)
	m.mu.Lock()
	if current, ok := m.active[targetKey]; ok && current == op {
		delete(m.active, targetKey)
	}
	m.mu.Unlock()
}

func (m *hotRestartOperations) lookup(opID string) (HotRestartResult, bool) {
	m.mu.Lock()
	op, ok := m.ops[opID]
	m.mu.Unlock()
	if !ok {
		return HotRestartResult{}, false
	}
	res, _ := op.current()
	return res, true
}

func (n *nodeService) HotRestartFuse(ctx context.Context, req HotRestartRequest) (HotRestartResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	target, failRes, err := n.resolveHotRestartTarget(req)
	if err != nil {
		return failRes, err
	}
	if n.fuseManager == nil {
		res := HotRestartResult{
			RequestID: req.RequestID,
			Status:    HotRestartStatusFailed,
			MountKey:  target.mountKey,
			MntPath:   target.mntPath,
			ClusterID: target.clusterID,
			ErrorCode: "fuse_manager_unavailable",
			Message:   "FUSE manager is not initialized",
		}
		return res, errors.New("FUSE manager is not initialized")
	}

	timeout := hotRestartTimeoutFromRequest(req.TimeoutMs)
	targetKey := getProcessKey(target.mntPath, target.clusterID)
	op, created := n.hotRestarts.startOrJoin(targetKey, strings.TrimSpace(req.RequestID), target)
	if created {
		snap, _ := op.current()
		opID := snap.OperationID
		requestID := snap.RequestID
		go func() {
			res, opErr := n.fuseManager.HotRestart(context.Background(), target.mntPath, target.clusterID, timeout, requestID)
			res.OperationID = opID
			res.RequestID = requestID
			res.MountKey = target.mountKey
			res.MntPath = target.mntPath
			res.ClusterID = target.clusterID
			if opErr != nil {
				res.Status = hotRestartStatusForError(opErr)
				res.ErrorCode = hotRestartErrorCode(opErr)
				res.Message = opErr.Error()
			} else {
				res.Status = HotRestartStatusCompleted
			}
			n.hotRestarts.finish(targetKey, opID, op, res, opErr)
			klog.Infof("HotRestart operation: operationId=%s requestID=%s mountKey=%s mntPath=%s oldPID=%d newPID=%d elapsedMs=%d status=%s",
				opID, requestID, res.MountKey, res.MntPath, res.OldPID, res.NewPID, res.ElapsedMs, res.Status)
		}()
	}

	wait := req.Wait == nil || *req.Wait
	if !wait {
		res, _ := op.current()
		return res, nil
	}
	select {
	case <-op.done:
		return op.current()
	case <-ctx.Done():
		res, _ := op.current()
		return res, ctx.Err()
	}
}

func (n *nodeService) HotRestartOperation(opID string) (HotRestartResult, bool) {
	return n.hotRestarts.lookup(opID)
}
