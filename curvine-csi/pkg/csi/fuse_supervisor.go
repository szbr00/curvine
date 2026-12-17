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
	"strconv"
	"strings"
	"syscall"
	"time"

	"k8s.io/klog"
)

// FuseSupervisor owns the identity and lifecycle of curvine-fuse daemons. A
// process is identified by PID, start time, cmdline and mount point so PID reuse
// or a stray process for another mount can never be mistaken for a healthy
// daemon.
type FuseSupervisor struct {
	processAliveFn  func(pid int) bool
	procStatFn      func(pid int) (string, string, error)
	cmdlineFn       func(pid int) ([]string, error)
	listFuseProcsFn func(mntPath string) []fuseProcInfo
	killPIDFn       func(pid int) error
}

func (fm *FuseManager) supervisor() *FuseSupervisor {
	return &FuseSupervisor{
		processAliveFn:  fm.processAliveFn,
		cmdlineFn:       fm.cmdlineFn,
		listFuseProcsFn: fm.listFuseProcsFn,
		killPIDFn:       fm.killPIDFn,
	}
}

// Alive verifies the full process identity. processAliveFn is a legacy test
// seam that overrides OS checks when set.
func (s *FuseSupervisor) Alive(proc *FuseProcess) bool {
	if proc == nil || proc.PID <= 0 {
		return false
	}
	if s.processAliveFn != nil {
		return s.processAliveFn(proc.PID)
	}
	if !isProcessRunning(proc.PID) {
		return false
	}
	stat := s.procStatFn
	if stat == nil {
		stat = procStat
	}
	state, startTime, err := stat(proc.PID)
	if err != nil || state == "Z" || state == "X" || state == "x" {
		return false
	}
	if proc.StartTime != "" && startTime != proc.StartTime {
		return false
	}
	if proc.MntPath != "" {
		cmdline := s.cmdlineFn
		if cmdline == nil {
			cmdline = procCmdline
		}
		args, err := cmdline(proc.PID)
		if err != nil || !cmdlineServesMount(args, proc.MntPath) {
			return false
		}
	}
	return true
}

// Discover lists live curvine-fuse processes serving mntPath, matched by
// cmdline and mount point.
func (s *FuseSupervisor) Discover(mntPath string) []fuseProcInfo {
	if s.listFuseProcsFn != nil {
		return s.listFuseProcsFn(mntPath)
	}
	return listFuseProcesses(mntPath)
}

// Start spawns or reuses a daemon for req and normalizes its identity fields.
func (s *FuseSupervisor) Start(ctx context.Context, req fuseSpawnRequest, spawn func(context.Context, fuseSpawnRequest) (*FuseProcess, error)) (*FuseProcess, error) {
	if spawn == nil {
		return nil, fmt.Errorf("no FUSE spawn function configured")
	}
	proc, err := spawn(ctx, req)
	if err != nil {
		return nil, err
	}
	if proc == nil {
		return nil, fmt.Errorf("FUSE spawn returned no process for %s", req.MountKey)
	}
	if proc.MntPath == "" {
		proc.MntPath = req.MntPath
	}
	if proc.ClusterID == "" {
		proc.ClusterID = req.ClusterID
	}
	if proc.MasterAddrs == "" {
		proc.MasterAddrs = req.MasterAddrs
	}
	if proc.FSPath == "" {
		proc.FSPath = req.FSPath
	}
	if proc.StartedAt.IsZero() {
		proc.StartedAt = time.Now()
	}
	return proc, nil
}

// Adopt turns a discovered process into the tracked record for a mount. The
// caller must pass matches produced by Discover for the same mount path.
func (s *FuseSupervisor) Adopt(mntPath, clusterID string, old *FuseProcess, matches []fuseProcInfo) (*FuseProcess, bool) {
	if len(matches) == 0 {
		return nil, false
	}
	if len(matches) > 1 {
		klog.Warningf("Multiple FUSE processes serve %s (%+v), adopting PID %d", mntPath, matches, matches[0].PID)
	}
	info := matches[0]
	adopted := &FuseProcess{
		MntPath:   mntPath,
		ClusterID: clusterID,
		PID:       info.PID,
		StartTime: info.StartTime,
		StartedAt: time.Now(),
		adopted:   true,
	}
	if old != nil {
		if old.ClusterID != "" {
			adopted.ClusterID = old.ClusterID
		}
		adopted.MasterAddrs = old.MasterAddrs
		adopted.FSPath = old.FSPath
	}
	return adopted, true
}

// Kill sends SIGKILL to pid, treating ESRCH as already stopped.
func (s *FuseSupervisor) Kill(pid int) error {
	if pid <= 0 {
		return nil
	}
	kill := s.killPIDFn
	if kill == nil {
		kill = func(pid int) error { return syscall.Kill(pid, syscall.SIGKILL) }
	}
	err := kill(pid)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

// Stop terminates a tracked daemon and reaps an adopted successor. ESRCH means
// the target is already stopped; other kill failures are returned.
func (s *FuseSupervisor) Stop(proc *FuseProcess) error {
	if proc == nil {
		return nil
	}
	if err := s.Kill(proc.PID); err != nil {
		return fmt.Errorf("kill FUSE process %d: %w", proc.PID, err)
	}
	if proc.adopted {
		reapAdoptedProcess(proc)
	}
	return nil
}

func procCmdline(pid int) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty cmdline for pid %d", pid)
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00"), nil
}
