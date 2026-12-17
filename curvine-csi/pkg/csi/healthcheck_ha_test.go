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
	"errors"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestPhase6ResolveHealthCheckInterval(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want time.Duration
	}{
		{name: "default", raw: "", want: defaultHealthCheckInterval},
		{name: "explicit", raw: " 5s ", want: 5 * time.Second},
		{name: "invalid text", raw: "later", want: defaultHealthCheckInterval},
		{name: "zero", raw: "0s", want: defaultHealthCheckInterval},
		{name: "negative", raw: "-1s", want: defaultHealthCheckInterval},
		{name: "below minimum", raw: "500ms", want: defaultHealthCheckInterval},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvHealthCheckInterval, tc.raw)
			if got := ResolveHealthCheckInterval(); got != tc.want {
				t.Fatalf("ResolveHealthCheckInterval() = %s, want %s", got, tc.want)
			}
		})
	}
	t.Setenv(EnvHealthCheckInterval, "7s")
	if hc := NewHealthChecker(&FuseManager{}); hc.checkInterval != 7*time.Second {
		t.Fatalf("NewHealthChecker interval = %s, want 7s", hc.checkInterval)
	}
}

func TestPhase6HealthCheckerRecoversUnusableMount(t *testing.T) {
	tests := []struct {
		name    string
		mounted bool
		probe   error
	}{
		{name: "detached mount", mounted: false},
		{name: "dead connection", mounted: true, probe: syscall.ENOTCONN},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ms := newTestMountState(t)
			mnt := filepath.Join(t.TempDir(), "fuse-mount")
			const cluster = "cluster-health"
			if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 111}); err != nil {
				t.Fatal(err)
			}
			if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			key := getProcessKey(mnt, cluster)
			fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
			fm.processAliveFn = func(pid int) bool { return pid == 111 }
			fm.mountedInTable = func(string) (bool, error) { return tc.mounted, nil }
			fm.probeMountRootFn = func(string) error { return tc.probe }
			var killed []int
			fm.killPIDFn = func(pid int) error {
				killed = append(killed, pid)
				return nil
			}

			hc := &HealthChecker{fm: fm}
			hc.checkHealth()

			if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
				t.Fatal("unusable mount process remained in the process map")
			}
			if len(killed) != 1 || killed[0] != 111 {
				t.Fatalf("killed = %v, want [111]", killed)
			}
			mount, ok := ms.GetMount(mnt, cluster)
			if !ok {
				t.Fatal("health recovery dropped the persisted mount entry")
			}
			if mount.FusePID != 0 {
				t.Fatalf("persisted FusePID = %d, want 0", mount.FusePID)
			}
			if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-a" {
				t.Fatalf("health recovery changed volume references: %+v", mount)
			}
		})
	}
}

func TestPhase6HealthCheckerKeepsProcessOnUnknownOrBackendErrors(t *testing.T) {
	tests := []struct {
		name     string
		mounted  bool
		tableErr error
		probe    error
	}{
		{name: "backend EIO", mounted: true, probe: syscall.EIO},
		{name: "probe timeout", mounted: true, probe: errFuseProbeTimeout},
		{name: "mount table unavailable", tableErr: errors.New("mountinfo unreadable")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ms := newTestMountState(t)
			mnt := filepath.Join(t.TempDir(), "fuse-mount")
			const cluster = "cluster-health"
			if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 111}); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			key := getProcessKey(mnt, cluster)
			fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
			fm.processAliveFn = func(pid int) bool { return pid == 111 }
			fm.mountedInTable = func(string) (bool, error) { return tc.mounted, tc.tableErr }
			fm.probeMountRootFn = func(string) error { return tc.probe }
			killed := 0
			fm.killPIDFn = func(int) error { killed++; return nil }

			hc := &HealthChecker{fm: fm}
			hc.checkHealth()

			if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
				t.Fatal("health check removed live process on non-definitive mount evidence")
			}
			if killed != 0 {
				t.Fatalf("health check killed %d processes, want 0", killed)
			}
			mount, ok := ms.GetMount(mnt, cluster)
			if !ok || mount.FusePID != 111 {
				t.Fatalf("persisted mount = %+v ok=%v, want FusePID 111", mount, ok)
			}
		})
	}
}

func TestPhase6ProbeSingleflightBoundsHangingStat(t *testing.T) {
	release := make(chan struct{})
	var statCalls atomic.Int32
	fm := &FuseManager{
		probeTimeout: 25 * time.Millisecond,
		statMountRootFn: func(string) error {
			statCalls.Add(1)
			<-release
			return nil
		},
	}
	const path = "/m/phase6-hang/fuse-mount"

	for i := 0; i < 3; i++ {
		if err := fm.probeFuseMountRoot(path); !errors.Is(err, errFuseProbeTimeout) {
			t.Fatalf("probe %d error = %v, want timeout", i, err)
		}
	}
	if got := statCalls.Load(); got != 1 {
		t.Fatalf("stat calls = %d, want 1 bounded in-flight probe", got)
	}
	fm.probeMu.Lock()
	inFlight := len(fm.probeInFlight)
	fm.probeMu.Unlock()
	if inFlight != 1 {
		t.Fatalf("in-flight probes = %d, want 1", inFlight)
	}

	close(release)
	deadline := time.Now().Add(time.Second)
	for {
		fm.probeMu.Lock()
		remaining := len(fm.probeInFlight)
		fm.probeMu.Unlock()
		if remaining == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("in-flight probe entry was not cleared after stat returned")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := fm.probeFuseMountRoot(path); err != nil {
		t.Fatalf("probe after release error = %v, want nil", err)
	}
	if got := statCalls.Load(); got != 2 {
		t.Fatalf("stat calls after release = %d, want 2", got)
	}
}

func TestPhase6ProbeSingleflightSharesInFlightResult(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var statCalls atomic.Int32
	fm := &FuseManager{
		probeTimeout: time.Second,
		statMountRootFn: func(string) error {
			statCalls.Add(1)
			close(started)
			<-release
			return nil
		},
	}
	const path = "/m/phase6-share/fuse-mount"
	first := make(chan error, 1)
	go func() { first <- fm.probeFuseMountRoot(path) }()
	<-started

	second := make(chan error, 1)
	go func() { second <- fm.probeFuseMountRoot(path) }()
	time.Sleep(10 * time.Millisecond)
	close(release)

	if err := <-first; err != nil {
		t.Fatalf("first probe error = %v", err)
	}
	if err := <-second; err != nil {
		t.Fatalf("second probe error = %v", err)
	}
	if got := statCalls.Load(); got != 1 {
		t.Fatalf("stat calls = %d, want 1 shared probe", got)
	}
}

func TestPhase6MountReadyForReuseUsesBoundedDefaultProbe(t *testing.T) {
	fm := &FuseManager{
		mountedInTable: func(string) (bool, error) { return true, nil },
		probeTimeout:   25 * time.Millisecond,
		statMountRootFn: func(string) error {
			return syscall.ENOTCONN
		},
	}
	ready, err := fm.mountReadyForReuse("/m/phase6-reuse/fuse-mount")
	if err != nil {
		t.Fatalf("mountReadyForReuse error: %v", err)
	}
	if ready {
		t.Fatal("mountReadyForReuse kept a mount whose default probe returned ENOTCONN")
	}

	release := make(chan struct{})
	var statCalls atomic.Int32
	fm.probeInFlight = nil
	fm.probeTimeout = 25 * time.Millisecond
	fm.statMountRootFn = func(string) error {
		statCalls.Add(1)
		<-release
		return nil
	}
	const path = "/m/phase6-reuse-timeout/fuse-mount"
	for i := 0; i < 2; i++ {
		ready, err := fm.mountReadyForReuse(path)
		if err != nil {
			t.Fatalf("mountReadyForReuse timeout error: %v", err)
		}
		if !ready {
			t.Fatal("mountReadyForReuse restaged on probe timeout")
		}
	}
	if got := statCalls.Load(); got != 1 {
		t.Fatalf("stat calls = %d, want 1 bounded probe", got)
	}
	close(release)
}
