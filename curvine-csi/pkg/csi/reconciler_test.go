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
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func phase3MountInfoFor(paths ...string) []byte {
	var b strings.Builder
	b.WriteString("1 0 0:1 / / rw - rootfs rootfs rw\n")
	for i, path := range paths {
		b.WriteString(strconv.Itoa(100 + i))
		b.WriteString(" 1 0:42 / ")
		b.WriteString(path)
		b.WriteString(" rw - fuse.curvinefs curvinefs rw\n")
	}
	return []byte(b.String())
}

func phase3StagingMount(t *testing.T, mountKey string) (base, mnt string) {
	t.Helper()
	base = t.TempDir()
	mnt = filepath.Join(base, mountKey, "fuse-mount")
	return base, mnt
}

func phase3SeamReconciler(t *testing.T, ms *MountState, fm *FuseManager, locks *keyedLifecycleLocks) (*mountReconciler, *[]reconcileEvent) {
	t.Helper()
	var mu sync.Mutex
	var events []reconcileEvent
	r := newMountReconciler(ms, fm, locks)
	r.emit = func(ev reconcileEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}
	return r, &events
}

func phase3FindEvent(t *testing.T, events []reconcileEvent, action, result string) reconcileEvent {
	t.Helper()
	for _, ev := range events {
		if ev.Action == action && ev.Result == result {
			return ev
		}
	}
	t.Fatalf("event action=%q result=%q not found in %+v", action, result, events)
	return reconcileEvent{}
}

func TestPhase3ReconcilerCleansStableZeroReferenceOrphanAndLogs(t *testing.T) {
	base, mnt := phase3StagingMount(t, "orphan-mount-key")
	const cluster = "cluster-orphan"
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
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 4200, StartTime: "42", MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("first observation cleaned the orphan without the stability window")
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("first observation had side effects: unmounted=%v killed=%v", unmounted, killed)
	}
	phase3FindEvent(t, *events, "stop_zero_reference_mount", "pending")

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("stable zero-reference orphan state was not removed")
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatal("stable zero-reference orphan process entry was not removed")
	}
	if len(unmounted) != 1 || unmounted[0] != mnt {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
	if len(killed) != 1 || killed[0] != 42 {
		t.Fatalf("killed = %v, want [42]", killed)
	}
	ev := phase3FindEvent(t, *events, "stop_zero_reference_mount", "ok")
	if !strings.HasPrefix(ev.RequestID, "req-") {
		t.Fatalf("event requestID = %q, want req- prefix", ev.RequestID)
	}
	if ev.MountKey != getMountKey(mnt, cluster) {
		t.Fatalf("event mountKey = %q, want %q", ev.MountKey, getMountKey(mnt, cluster))
	}
	if ev.OldPID != 42 || ev.NewPID != 0 {
		t.Fatalf("event PIDs old=%d new=%d, want 42 -> 0", ev.OldPID, ev.NewPID)
	}
}

func TestPhase3ReconcilerSkipsWhileMountOperationIsActive(t *testing.T) {
	for _, tc := range []struct {
		name    string
		acquire func(n *nodeService, fm *FuseManager, mnt string) (func(), error)
	}{
		{
			name: "node lifecycle",
			acquire: func(n *nodeService, _ *FuseManager, mnt string) (func(), error) {
				return n.lifecycle.acquire(context.Background(), getMountLifecycleKey(mnt))
			},
		},
		{
			name: "fuse lifecycle",
			acquire: func(_ *nodeService, fm *FuseManager, mnt string) (func(), error) {
				return fm.lifecycle.acquire(context.Background(), getMountLifecycleKey(mnt))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, mnt := phase3StagingMount(t, "active-mount")
			const cluster = "cluster-active"
			ms := newTestMountState(t)
			if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 51}); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 51}
			unmounted := 0
			fm.lazyUnmount = func(string) error { unmounted++; return nil }
			fm.killPIDFn = func(int) error { return nil }
			n := &nodeService{mountState: ms, fuseManager: fm}
			r, events := phase3SeamReconciler(t, ms, fm, &n.lifecycle)
			r.stagingBase = func() string { return base }
			r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
			r.listFuseProcs = func() ([]fuseProcInfo, error) {
				return []fuseProcInfo{{PID: 5100, StartTime: "51", MntPath: mnt, ClusterID: cluster}}, nil
			}

			unlock, err := tc.acquire(n, fm, mnt)
			if err != nil {
				t.Fatalf("acquire active operation: %v", err)
			}
			for i := 0; i < 3; i++ {
				if err := r.ReconcileOnce(context.Background()); err != nil {
					t.Fatalf("reconcile while active: %v", err)
				}
			}
			if _, ok := ms.GetMount(mnt, cluster); !ok {
				t.Fatal("reconciler removed state while mount lifecycle was active")
			}
			if unmounted != 0 {
				t.Fatalf("reconciler unmounted %d times during active operation", unmounted)
			}
			phase3FindEvent(t, *events, "stop_zero_reference_mount", "skip_busy")
			unlock()

			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("first reconcile after unlock: %v", err)
			}
			if _, ok := ms.GetMount(mnt, cluster); !ok {
				t.Fatal("orphan cleanup skipped the stability window after active operation ended")
			}
			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("second reconcile after unlock: %v", err)
			}
			if _, ok := ms.GetMount(mnt, cluster); ok {
				t.Fatal("orphan state was not cleaned after active operation ended")
			}
		})
	}
}

func TestPhase3ReconcilerSkipsStaleSecretSnapshot(t *testing.T) {
	base, mnt := phase3StagingMount(t, "stale-mount")
	const cluster = "cluster-stale"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 61}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-live"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 61}
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset %T", ms.client.clientset)
	}
	stale := &MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 61}
	staleJSON, err := json.Marshal(struct {
		Mounts []*MountInfo `json:"mounts"`
	}{Mounts: []*MountInfo{stale}})
	if err != nil {
		t.Fatal(err)
	}
	var staleMode atomic.Bool
	staleMode.Store(true)
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if !staleMode.Load() {
			return false, nil, nil
		}
		return true, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ms.client.secretName, Namespace: ms.client.namespace},
			Data:       map[string][]byte{SecretDataKeyMounts: staleJSON},
		}, nil
	})
	locks := &keyedLifecycleLocks{}
	r, events := phase3SeamReconciler(t, ms, fm, locks)
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 6100, StartTime: "61", MntPath: mnt, ClusterID: cluster}}, nil
	}

	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with stale secret: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("stale Secret snapshot triggered %d unmount(s)", unmounted)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-live" {
		t.Fatalf("stale snapshot altered live state: %+v ok=%v", mount, ok)
	}
	phase3FindEvent(t, *events, "validate_snapshot", "skip_stale")

	// Once the Secret view catches up, the live reference still protects the mount.
	staleMode.Store(false)
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with fresh secret: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("referenced mount was unmounted: %d", unmounted)
	}
	if mount, ok := ms.GetMount(mnt, cluster); !ok || mount.RefCount != 1 {
		t.Fatalf("live mount changed: %+v ok=%v", mount, ok)
	}
}

func TestPhase3ReconcilerSkipsOnSnapshotErrors(t *testing.T) {
	base, mnt := phase3StagingMount(t, "error-mount")
	const cluster = "cluster-err"
	newSetup := func(t *testing.T) (*mountReconciler, *MountState, *FuseManager, *int) {
		t.Helper()
		ms := newTestMountState(t)
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 71}); err != nil {
			t.Fatal(err)
		}
		fm := newSeamFuseManager(ms)
		fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 71}
		unmounted := 0
		fm.lazyUnmount = func(string) error { unmounted++; return nil }
		fm.killPIDFn = func(int) error { return nil }
		r, _ := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 7100, StartTime: "71", MntPath: mnt, ClusterID: cluster}}, nil
		}
		return r, ms, fm, &unmounted
	}

	t.Run("secret read error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.readSecretSnapshot = func(context.Context) ([]*MountInfo, error) {
			return nil, errors.New("secret unavailable")
		}
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce succeeded despite Secret read error")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("secret read error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("secret read error removed mount state")
		}
	})
	t.Run("mountinfo read error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.readMountInfo = func() ([]byte, error) { return nil, errors.New("mountinfo unavailable") }
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce succeeded despite mountinfo read error")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("mountinfo error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("mountinfo error removed mount state")
		}
	})
	t.Run("empty mountinfo", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.readMountInfo = func() ([]byte, error) { return []byte(""), nil }
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce accepted empty mountinfo")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("empty mountinfo triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("empty mountinfo removed mount state")
		}
	})
	t.Run("proc scan error", func(t *testing.T) {
		r, ms, _, unmounted := newSetup(t)
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return nil, errors.New("/proc unavailable")
		}
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err == nil {
				t.Fatal("ReconcileOnce succeeded despite proc scan error")
			}
		}
		if *unmounted != 0 {
			t.Fatalf("proc scan error triggered unmount: %d", *unmounted)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("proc scan error removed mount state")
		}
	})
}

func TestPhase3ReconcilerRetriesCleanupFailure(t *testing.T) {
	base, mnt := phase3StagingMount(t, "retry-mount")
	const cluster = "cluster-retry"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 81}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 81}
	failUnmount := atomic.Bool{}
	failUnmount.Store(true)
	unmountErr := errors.New("still busy")
	fm.lazyUnmount = func(string) error {
		if failUnmount.Load() {
			return unmountErr
		}
		return nil
	}
	fm.killPIDFn = func(int) error { return nil }
	r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 8100, StartTime: "81", MntPath: mnt, ClusterID: cluster}}, nil
	}

	// First pass records observation; second pass attempts and fails.
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if err := r.ReconcileOnce(context.Background()); err == nil {
		t.Fatal("reconcile succeeded despite unmount failure")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("unmount failure dropped mount ownership")
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
		t.Fatal("unmount failure dropped tracked process ownership")
	}
	ev := phase3FindEvent(t, *events, "stop_zero_reference_mount", "error")
	if !strings.Contains(ev.Detail, unmountErr.Error()) {
		t.Fatalf("error detail = %q, want unmount error", ev.Detail)
	}

	// Retry succeeds without waiting for a new stability window.
	failUnmount.Store(false)
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("retry reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retry left mount state")
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatal("retry left process entry")
	}
	phase3FindEvent(t, *events, "stop_zero_reference_mount", "ok")
}

func TestPhase3ReconcilerSkipsWhenSecretSnapshotUnavailable(t *testing.T) {
	base, mnt := phase3StagingMount(t, "missing-key")
	const cluster = "cluster-missing"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 131}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 131}
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset %T", ms.client.clientset)
	}
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: ms.client.secretName, Namespace: ms.client.namespace},
			Data:       map[string][]byte{"other-key": []byte("value")},
		}, nil
	})
	r, _ := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 1310, StartTime: "131", MntPath: mnt, ClusterID: cluster}}, nil
	}
	for i := 0; i < 4; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile with unavailable snapshot: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("unavailable Secret snapshot triggered unmount: %d", unmounted)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("unavailable Secret snapshot removed mount state")
	}
}

func TestPhase3ReconcilerResetsObservationWhenOrphanEvidenceChanges(t *testing.T) {
	base, mnt := phase3StagingMount(t, "evidence-change")
	const cluster = "cluster-change"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 141}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 141}
	fm.lazyUnmount = func(string) error { return nil }
	fm.killPIDFn = func(int) error { return nil }
	procPID := atomic.Int32{}
	procPID.Store(141)
	r, _ := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: int(procPID.Load()), StartTime: strconv.Itoa(int(procPID.Load())), MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if err := ms.UpdateFusePID(mnt, cluster, 142); err != nil {
		t.Fatalf("UpdateFusePID: %v", err)
	}
	fm.mutex.Lock()
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 142}
	fm.mutex.Unlock()
	procPID.Store(142)

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile with changed PID: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("changed orphan evidence did not reset the stability window")
	}
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("third reconcile: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("orphan was not cleaned after stable evidence window")
	}
}

func TestPhase3ReconcilerCleansOrphanRuntimeWithoutState(t *testing.T) {
	base, mnt := phase3StagingMount(t, "runtime-orphan")
	const cluster = "cluster-runtime"
	client, _ := newPhase3K8sClient()
	if err := client.CreateOrUpdateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: `{"mounts":[]}`,
	}); err != nil {
		t.Fatal(err)
	}
	ms := newTestMountStateFrom(t, client)
	fm := newSeamFuseManager(ms)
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
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 91, StartTime: "91", MntPath: mnt, ClusterID: cluster}}
	}
	probeCalls := 0
	fm.probeMountRootFn = func(string) error {
		probeCalls++
		return syscall.EIO
	}
	r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 91, StartTime: "91", MntPath: mnt, ClusterID: cluster}}, nil
	}

	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if len(unmounted) != 0 || len(killed) != 0 {
		t.Fatalf("first observation had side effects: unmounted=%v killed=%v", unmounted, killed)
	}
	if err := r.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if len(unmounted) != 1 || unmounted[0] != mnt {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
	}
	if len(killed) != 1 || killed[0] != 91 {
		t.Fatalf("killed = %v, want [91]", killed)
	}
	if probeCalls != 0 {
		t.Fatalf("reconciler probed mount root %d times; must rely on mountinfo/proc snapshots", probeCalls)
	}
	ev := phase3FindEvent(t, *events, "cleanup_orphan_mount", "ok")
	if ev.OldPID != 91 || ev.NewPID != 0 {
		t.Fatalf("event PIDs old=%d new=%d, want 91 -> 0", ev.OldPID, ev.NewPID)
	}
	if ev.MountKey == "" || !strings.Contains(ev.MountKey, mnt) {
		t.Fatalf("event mountKey = %q, want path-based mountKey", ev.MountKey)
	}
}

func TestPhase3ReconcilerDoesNotTouchPathsOutsideStagingBase(t *testing.T) {
	const outside = "/mnt/outside/fuse-mount"
	const cluster = "cluster-outside"
	ms := newTestMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: outside, ClusterID: cluster, FusePID: 101}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(outside, cluster)] = &FuseProcess{MntPath: outside, ClusterID: cluster, PID: 101}
	unmounted := 0
	fm.lazyUnmount = func(string) error { unmounted++; return nil }
	fm.killPIDFn = func(int) error { return nil }
	base := t.TempDir()
	r, _ := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
	r.stagingBase = func() string { return base }
	r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(outside), nil }
	r.listFuseProcs = func() ([]fuseProcInfo, error) {
		return []fuseProcInfo{{PID: 10100, StartTime: "101", MntPath: outside, ClusterID: cluster}}, nil
	}
	for i := 0; i < 3; i++ {
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	if unmounted != 0 {
		t.Fatalf("reconciler unmounted path outside staging base: %d", unmounted)
	}
	if _, ok := ms.GetMount(outside, cluster); !ok {
		t.Fatal("reconciler removed state outside staging base")
	}
}

func TestPhase3ReconcilerKeepsReferencedMountEvenOnBackendErrors(t *testing.T) {
	for _, probeErr := range []error{syscall.EIO, errFuseProbeTimeout} {
		t.Run(probeErr.Error(), func(t *testing.T) {
			base, mnt := phase3StagingMount(t, "backend-eio")
			const cluster = "cluster-eio"
			ms := newTestMountState(t)
			if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 111}); err != nil {
				t.Fatal(err)
			}
			if err := ms.AddVolume(mnt, cluster, "vol-eio"); err != nil {
				t.Fatal(err)
			}
			fm := newSeamFuseManager(ms)
			fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 111}
			unmounted := 0
			fm.lazyUnmount = func(string) error { unmounted++; return nil }
			fm.killPIDFn = func(int) error { return nil }
			probeCalls := 0
			fm.probeMountRootFn = func(string) error {
				probeCalls++
				return probeErr
			}
			r, _ := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
			r.stagingBase = func() string { return base }
			r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
			r.listFuseProcs = func() ([]fuseProcInfo, error) {
				return []fuseProcInfo{{PID: 11100, StartTime: "111", MntPath: mnt, ClusterID: cluster}}, nil
			}
			for i := 0; i < 3; i++ {
				if err := r.ReconcileOnce(context.Background()); err != nil {
					t.Fatalf("reconcile: %v", err)
				}
			}
			if unmounted != 0 {
				t.Fatalf("backend error triggered unmount: %d", unmounted)
			}
			if probeCalls != 0 {
				t.Fatalf("reconciler probed mount root %d times", probeCalls)
			}
			if _, ok := ms.GetMount(mnt, cluster); !ok {
				t.Fatal("referenced mount was removed")
			}
		})
	}
}

func TestPhase3NodeServiceStartsAndStopsReconcilerLoop(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	n := &nodeService{mountState: ms, fuseManager: fm}
	var calls atomic.Int32
	r := newMountReconciler(ms, fm, &n.lifecycle)
	r.interval = 5 * time.Millisecond
	r.readSecretSnapshot = func(context.Context) ([]*MountInfo, error) {
		calls.Add(1)
		return nil, errMountSecretSnapshotUnavailable
	}
	n.reconciler = r
	n.startReconciler()

	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatalf("reconciler loop ran %d times, want at least 2", calls.Load())
	}
	n.Stop()
	n.Stop()
	after := calls.Load()
	time.Sleep(25 * time.Millisecond)
	if got := calls.Load(); got != after {
		t.Fatalf("reconciler loop continued after Stop: %d -> %d", after, got)
	}
}

func TestPhase3LifecycleLocksTryAcquire(t *testing.T) {
	var locks keyedLifecycleLocks
	unlock, ok := locks.tryAcquire(context.Background(), getMountLifecycleKey("/mnt/a"))
	if !ok {
		t.Fatal("tryAcquire failed on free lock")
	}
	if _, ok := locks.tryAcquire(context.Background(), getMountLifecycleKey("/mnt/a")); ok {
		t.Fatal("tryAcquire succeeded on held lock")
	}
	if unlockOther, ok := locks.tryAcquire(context.Background(), getMountLifecycleKey("/mnt/b")); !ok {
		t.Fatal("tryAcquire blocked on an unrelated mount")
	} else {
		unlockOther()
	}
	unlock()
	if unlock, ok := locks.tryAcquire(context.Background(), getMountLifecycleKey("/mnt/a")); !ok {
		t.Fatal("tryAcquire failed after unlock")
	} else {
		unlock()
	}
}
