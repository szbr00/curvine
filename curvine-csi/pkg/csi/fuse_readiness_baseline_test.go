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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

func phase5FakeFuseBinary(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "curvine-fuse")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexec sleep 30\n"), 0755); err != nil {
		t.Fatalf("write fake fuse binary: %v", err)
	}
	t.Setenv("FUSE_BINARY_PATH", path)
	return path
}

// TestPhase5BaselineFuseLaunchLatency measures the real launchFuseProcess path
// against a mount point that is already a kernel mount point (/), so the only
// delay is process start, any fixed wait in launchFuseProcess, and verification.
// It records timing instead of enforcing a threshold so it can be rerun after
// the readiness-polling change for a before/after comparison.
func TestPhase5BaselineFuseLaunchLatency(t *testing.T) {
	phase5FakeFuseBinary(t)

	for _, workers := range []int{1, 8} {
		t.Run(fmt.Sprintf("workers-%d", workers), func(t *testing.T) {
			fm := &FuseManager{}
			procs := make([]*FuseProcess, workers)
			errs := make(chan error, workers)
			var wg sync.WaitGroup
			startedAt := time.Now()
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					req := fuseSpawnRequest{
						MntPath:     "/",
						ClusterID:   "cluster-phase5",
						MasterAddrs: "m1:8995",
						FSPath:      "/data",
						MountKey:    fmt.Sprintf("phase5-baseline-%d-%d", workers, i),
					}
					proc, err := fm.launchFuseProcess(context.Background(), req)
					if err != nil {
						errs <- err
						return
					}
					procs[i] = proc
					_ = os.Remove(filepath.Join("/tmp", fmt.Sprintf("curvine-fuse-%s.log",
						strings.ReplaceAll(req.MountKey, "/", "_"))))
				}(i)
			}
			wg.Wait()
			elapsed := time.Since(startedAt)
			close(errs)
			for err := range errs {
				t.Fatalf("launchFuseProcess: %v", err)
			}
			for _, proc := range procs {
				if proc == nil || proc.Cmd == nil || proc.Cmd.Process == nil {
					t.Fatal("launchFuseProcess returned no process")
				}
				_ = proc.Cmd.Process.Kill()
				_, _ = proc.Cmd.Process.Wait()
			}
			t.Logf("workers=%d elapsed=%s avg_per_launch=%s mount_verify=already_ready",
				workers, elapsed, elapsed/time.Duration(workers))
		})
	}
}

// TestPhase5BaselineMultiMountRecovery measures StartFuseProcess coordination
// overhead for many mounts with a seam spawn, isolating the per-mount lock and
// process map costs from real daemon startup.
func TestPhase5BaselineMultiMountRecovery(t *testing.T) {
	for _, n := range []int{1, 100, 200, 1000} {
		t.Run(fmt.Sprintf("mounts-%d", n), func(t *testing.T) {
			fm := newSeamFuseManager(nil)
			var seq atomic.Int32
			var active int32
			var maxActive int32
			fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
				current := atomic.AddInt32(&active, 1)
				for {
					previous := atomic.LoadInt32(&maxActive)
					if current <= previous || atomic.CompareAndSwapInt32(&maxActive, previous, current) {
						break
					}
				}
				pid := int(seq.Add(1))
				atomic.AddInt32(&active, -1)
				return &FuseProcess{
					MntPath:     req.MntPath,
					ClusterID:   req.ClusterID,
					MasterAddrs: req.MasterAddrs,
					FSPath:      req.FSPath,
					PID:         pid,
					StartTime:   fmt.Sprintf("%d", pid),
				}, nil
			}

			base := filepath.Join(t.TempDir(), "csi")
			mountPoints := make([]string, n)
			for i := range mountPoints {
				mountPoints[i] = filepath.Join(base, fmt.Sprintf("mount-%04d", i), "fuse-mount")
			}
			start := make(chan struct{})
			var wg sync.WaitGroup
			errs := make(chan error, n)
			startedAt := time.Now()
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					if err := fm.StartFuseProcess(context.Background(), mountPoints[i],
						"cluster-phase5", "m1:8995", fmt.Sprintf("/data/t%04d", i), nil); err != nil {
						errs <- err
					}
				}(i)
			}
			close(start)
			wg.Wait()
			elapsed := time.Since(startedAt)
			close(errs)
			for err := range errs {
				t.Fatalf("StartFuseProcess: %v", err)
			}
			if got := len(fm.processes); got != n {
				t.Fatalf("process entries = %d, want %d", got, n)
			}
			t.Logf("mounts=%d elapsed=%s avg_per_mount=%s max_concurrent_spawns=%d spawn_delay=0s",
				n, elapsed, elapsed/time.Duration(n), atomic.LoadInt32(&maxActive))
		})
	}
}

// TestPhase5BaselineSecretSnapshotWrite measures mounts.json mutation write
// latency through the fake Kubernetes client at test-relevant mount counts.
func TestPhase5BaselineSecretSnapshotWrite(t *testing.T) {
	for _, n := range []int{1, 100, 200, 1000} {
		t.Run(fmt.Sprintf("mounts-%d", n), func(t *testing.T) {
			mounts, _ := embeddedPerMountTypical(n)
			client := &K8sClient{
				clientset:  fake.NewSimpleClientset(),
				namespace:  "curvine",
				nodeName:   "node-1",
				secretName: "curvine-csi-mount-node-1",
			}
			ms := &MountState{
				client: client,
				mounts: mounts,
				ctx:    context.Background(),
			}
			if err := ms.saveToSecret(); err != nil {
				t.Fatalf("initial saveToSecret: %v", err)
			}
			secret, err := client.GetSecret(context.Background())
			if err != nil {
				t.Fatalf("GetSecret: %v", err)
			}
			payload := len(secret.Data[SecretDataKeyMounts])

			iterations := 20
			if n >= 1000 {
				iterations = 5
			}
			var total time.Duration
			var minDuration time.Duration
			var maxDuration time.Duration
			for i := 0; i < iterations; i++ {
				start := time.Now()
				if err := ms.saveToSecret(); err != nil {
					t.Fatalf("saveToSecret[%d]: %v", i, err)
				}
				d := time.Since(start)
				total += d
				if i == 0 || d < minDuration {
					minDuration = d
				}
				if d > maxDuration {
					maxDuration = d
				}
			}
			t.Logf("mounts=%d payload=%d bytes iterations=%d avg=%s min=%s max=%s",
				n, payload, iterations, total/time.Duration(iterations), minDuration, maxDuration)
		})
	}
}

func phase5ReconcileMountInfo(paths []string) []byte {
	return phase3MountInfoFor(paths...)
}

// TestPhase5BaselineReconcilerPass measures one ReconcileOnce pass at several
// mount counts and records the default cleanup timing parameters.
func TestPhase5BaselineReconcilerPass(t *testing.T) {
	t.Setenv(EnvReconcileInterval, "")
	t.Setenv(EnvReconcileGraceRuns, "")
	for _, n := range []int{1, 100, 200, 1000} {
		t.Run(fmt.Sprintf("mounts-%d", n), func(t *testing.T) {
			mounts, _ := embeddedPerMountTypical(n)
			base := t.TempDir()
			list := make([]*MountInfo, 0, n)
			paths := make([]string, 0, n)
			ms := &MountState{
				client: &K8sClient{},
				mounts: make(map[string]*MountInfo, n),
				ctx:    context.Background(),
			}
			for key, mount := range mounts {
				mount.MntPath = filepath.Join(base, fmt.Sprintf("m-%04d", len(list)), "fuse-mount")
				key = getMountKey(mount.MntPath, mount.ClusterID)
				ms.mounts[key] = mount
				list = append(list, copyMountInfo(mount))
				paths = append(paths, mount.MntPath)
			}
			fm := newSeamFuseManager(ms)
			r := newMountReconciler(ms, fm, &fm.lifecycle)
			r.stagingBase = func() string { return base }
			r.readSecretSnapshot = func(context.Context) ([]*MountInfo, error) { return list, nil }
			r.readMountInfo = func() ([]byte, error) { return phase5ReconcileMountInfo(paths), nil }
			r.listFuseProcs = func() ([]fuseProcInfo, error) { return nil, nil }

			const iterations = 5
			start := time.Now()
			for i := 0; i < iterations; i++ {
				if err := r.ReconcileOnce(context.Background()); err != nil {
					t.Fatalf("ReconcileOnce[%d]: %v", i, err)
				}
			}
			elapsed := time.Since(start)
			t.Logf("mounts=%d iterations=%d pass_avg=%s total=%s default_interval=%s default_grace_runs=%d cleanup_window_floor=%s",
				n, iterations, elapsed/time.Duration(iterations), elapsed,
				r.interval, r.graceRuns, r.interval*time.Duration(r.graceRuns))
		})
	}
}
