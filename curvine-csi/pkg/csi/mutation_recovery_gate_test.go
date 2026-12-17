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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func phase4NewMountState(t *testing.T) (*MountState, *fake.Clientset) {
	t.Helper()
	client, clientset := newPhase3K8sClient()
	if err := client.UpdateSecretData(context.Background(), SecretDataKeyMounts, `{"mounts":[]}`); err != nil {
		t.Fatalf("seed mount state Secret: %v", err)
	}
	return newTestMountStateFrom(t, client), clientset
}

func phase4AssertAligned(t *testing.T, ms *MountState) {
	t.Helper()
	ctx := context.Background()
	memory := ms.GetAllMounts()
	persisted, err := ms.readSecretSnapshot(ctx)
	if err != nil {
		t.Fatalf("read Secret snapshot: %v", err)
	}
	if !mountSnapshotsEqual(memory, persisted) {
		t.Fatalf("in-memory and Secret mount snapshots differ: memory=%+v secret=%+v", memory, persisted)
	}
	reloaded, err := NewMountState(ms.client)
	if err != nil {
		t.Fatalf("reload mount state from Secret: %v", err)
	}
	if !mountSnapshotsEqual(memory, reloaded.GetAllMounts()) {
		t.Fatalf("reloaded mount state differs: memory=%+v reloaded=%+v", memory, reloaded.GetAllMounts())
	}
}

func phase4WriteMounts(t *testing.T, ms *MountState, mounts []*MountInfo) {
	t.Helper()
	payload, err := json.Marshal(struct {
		Mounts []*MountInfo `json:"mounts"`
	}{Mounts: mounts})
	if err != nil {
		t.Fatalf("marshal mount snapshot: %v", err)
	}
	if err := ms.client.UpdateSecretData(context.Background(), SecretDataKeyMounts, string(payload)); err != nil {
		t.Fatalf("overwrite mount snapshot: %v", err)
	}
}

func phase4DropMountsKeyKeepingOtherData(t *testing.T, ms *MountState, clientset *fake.Clientset) {
	t.Helper()
	ctx := context.Background()
	secret, err := ms.client.GetSecret(ctx)
	if err != nil {
		t.Fatalf("get Secret: %v", err)
	}
	secret = secret.DeepCopy()
	secret.Data = map[string][]byte{"keep": []byte("v")}
	if _, err := clientset.CoreV1().Secrets(ms.client.namespace).Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("drop mounts key: %v", err)
	}
}

func phase4MustMount(t *testing.T, ms *MountState, mntPath, clusterID string) *MountInfo {
	t.Helper()
	mount, ok := ms.GetMount(mntPath, clusterID)
	if !ok {
		t.Fatalf("mount %s@%s missing from state", mntPath, clusterID)
	}
	return mount
}

func phase4AssertStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if !sortedStringsEqual(got, want) {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}

func phase4HasEvent(events []reconcileEvent, action, result string) bool {
	for _, ev := range events {
		if ev.Action == action && ev.Result == result {
			return true
		}
	}
	return false
}

func TestPhase4GateMutationFailureRollsBackAndRetries(t *testing.T) {
	mnt := "/mnt/a"
	const cluster = "c1"

	cases := []struct {
		name              string
		seed              func(t *testing.T, ms *MountState)
		mutate            func(ms *MountState) error
		assertAfterFailed func(t *testing.T, ms *MountState)
		assertAfterRetry  func(t *testing.T, ms *MountState)
	}{
		{
			name: "AddStageVolume",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 1}); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(ms *MountState) error {
				return ms.AddStageVolume(mnt, cluster, "vol-a")
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				if len(got.StageVolumes) != 0 || len(got.Volumes) != 0 || got.RefCount != 0 {
					t.Fatalf("AddStageVolume failure left state %+v", got)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				phase4AssertStrings(t, "StageVolumes", got.StageVolumes, []string{"vol-a"})
				if len(got.Volumes) != 0 || got.RefCount != 0 {
					t.Fatalf("AddStageVolume changed published fields: %+v", got)
				}
			},
		},
		{
			name: "AddVolumePromotesStaged",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 1}); err != nil {
					t.Fatal(err)
				}
				if err := ms.AddStageVolume(mnt, cluster, "vol-a"); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(ms *MountState) error {
				return ms.AddVolume(mnt, cluster, "vol-a")
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				phase4AssertStrings(t, "StageVolumes", got.StageVolumes, []string{"vol-a"})
				if len(got.Volumes) != 0 || got.RefCount != 0 {
					t.Fatalf("AddVolume failure left state %+v", got)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				phase4AssertStrings(t, "Volumes", got.Volumes, []string{"vol-a"})
				phase4AssertStrings(t, "StageVolumes", got.StageVolumes, nil)
				if got.RefCount != 1 {
					t.Fatalf("RefCount = %d, want 1", got.RefCount)
				}
			},
		},
		{
			name: "RemoveVolumeSharedMount",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 1}); err != nil {
					t.Fatal(err)
				}
				for _, vol := range []string{"vol-a", "vol-b"} {
					if err := ms.AddVolume(mnt, cluster, vol); err != nil {
						t.Fatal(err)
					}
				}
			},
			mutate: func(ms *MountState) error {
				return ms.RemoveVolume(mnt, cluster, "vol-a")
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				phase4AssertStrings(t, "Volumes", got.Volumes, []string{"vol-a", "vol-b"})
				if got.RefCount != 2 {
					t.Fatalf("RefCount = %d, want 2", got.RefCount)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				phase4AssertStrings(t, "Volumes", got.Volumes, []string{"vol-b"})
				if got.RefCount != 1 {
					t.Fatalf("RefCount = %d, want 1", got.RefCount)
				}
			},
		},
		{
			name: "UpdateFusePID",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 10}); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(ms *MountState) error {
				return ms.UpdateFusePID(mnt, cluster, 20)
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				if got := phase4MustMount(t, ms, mnt, cluster); got.FusePID != 10 {
					t.Fatalf("FusePID = %d after failed update, want 10", got.FusePID)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				if got := phase4MustMount(t, ms, mnt, cluster); got.FusePID != 20 {
					t.Fatalf("FusePID = %d after retry, want 20", got.FusePID)
				}
			},
		},
		{
			name: "UpsertMountRuntimeExisting",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 10}); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(ms *MountState) error {
				return ms.UpsertMountRuntime(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 20})
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				if got.FusePID != 10 || got.FSPath != "/data" || got.MasterAddrs != "m1:8995" {
					t.Fatalf("UpsertMountRuntime failure left state %+v", got)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				if got.FusePID != 20 || got.FSPath != "/data" || got.MasterAddrs != "m1:8995" {
					t.Fatalf("UpsertMountRuntime retry state = %+v", got)
				}
			},
		},
		{
			name: "UpsertMountRuntimeNew",
			seed: func(t *testing.T, ms *MountState) {},
			mutate: func(ms *MountState) error {
				return ms.UpsertMountRuntime(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 30})
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				if _, ok := ms.GetMount(mnt, cluster); ok {
					t.Fatal("UpsertMountRuntime failure left a new mount entry")
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				if got.FusePID != 30 || got.RefCount != 0 {
					t.Fatalf("UpsertMountRuntime retry state = %+v", got)
				}
			},
		},
		{
			name: "InvalidateFusePIDs",
			seed: func(t *testing.T, ms *MountState) {
				for _, item := range []struct {
					path string
					pid  int
				}{{"/mnt/a", 10}, {"/mnt/b", 20}} {
					if err := ms.AddMount(&MountInfo{MntPath: item.path, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: item.pid}); err != nil {
						t.Fatal(err)
					}
				}
			},
			mutate: func(ms *MountState) error {
				return ms.InvalidateFusePIDs()
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				if got := phase4MustMount(t, ms, "/mnt/a", cluster); got.FusePID != 10 {
					t.Fatalf("FusePID /mnt/a = %d after failure, want 10", got.FusePID)
				}
				if got := phase4MustMount(t, ms, "/mnt/b", cluster); got.FusePID != 20 {
					t.Fatalf("FusePID /mnt/b = %d after failure, want 20", got.FusePID)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				for _, path := range []string{"/mnt/a", "/mnt/b"} {
					if got := phase4MustMount(t, ms, path, cluster); got.FusePID != 0 {
						t.Fatalf("FusePID %s = %d after retry, want 0", path, got.FusePID)
					}
				}
			},
		},
		{
			name: "AddMountNew",
			seed: func(t *testing.T, ms *MountState) {},
			mutate: func(ms *MountState) error {
				return ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 1})
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				if _, ok := ms.GetMount(mnt, cluster); ok {
					t.Fatal("AddMount failure left a new mount entry")
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				if got := phase4MustMount(t, ms, mnt, cluster); got.FusePID != 1 {
					t.Fatalf("AddMount retry state = %+v", got)
				}
			},
		},
		{
			name: "AddMountOverwriteExisting",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 10}); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(ms *MountState) error {
				return ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data2", MasterAddrs: "m2:8995", FusePID: 20})
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				if got.FusePID != 10 || got.FSPath != "/data" || got.MasterAddrs != "m1:8995" {
					t.Fatalf("AddMount overwrite failure left state %+v", got)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				got := phase4MustMount(t, ms, mnt, cluster)
				if got.FusePID != 20 || got.FSPath != "/data2" || got.MasterAddrs != "m2:8995" {
					t.Fatalf("AddMount overwrite retry state = %+v", got)
				}
			},
		},
		{
			name: "RemoveMount",
			seed: func(t *testing.T, ms *MountState) {
				if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 1}); err != nil {
					t.Fatal(err)
				}
			},
			mutate: func(ms *MountState) error {
				return ms.RemoveMount(mnt, cluster)
			},
			assertAfterFailed: func(t *testing.T, ms *MountState) {
				if got := phase4MustMount(t, ms, mnt, cluster); got.FusePID != 1 {
					t.Fatalf("RemoveMount failure left state %+v", got)
				}
			},
			assertAfterRetry: func(t *testing.T, ms *MountState) {
				if _, ok := ms.GetMount(mnt, cluster); ok {
					t.Fatal("RemoveMount retry left mount entry")
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ms, clientset := phase4NewMountState(t)
			tc.seed(t, ms)
			phase4AssertAligned(t, ms)

			var fail atomic.Bool
			clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
				if fail.Load() {
					return true, nil, errors.New("injected secret update failure")
				}
				return false, nil, nil
			})

			fail.Store(true)
			if err := tc.mutate(ms); err == nil {
				t.Fatal("mutation succeeded despite injected Secret update failure")
			}
			tc.assertAfterFailed(t, ms)
			phase4AssertAligned(t, ms)

			fail.Store(false)
			if err := tc.mutate(ms); err != nil {
				t.Fatalf("mutation retry failed: %v", err)
			}
			tc.assertAfterRetry(t, ms)
			phase4AssertAligned(t, ms)
		})
	}
}

func TestPhase4GateSecretLossAndStaleConverge(t *testing.T) {
	t.Run("deleted secret fails safe then heals on next mutation", func(t *testing.T) {
		base, mnt := phase3StagingMount(t, "secret-loss")
		const cluster = "cluster-loss"
		ms := newTestMountState(t)
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 42}); err != nil {
			t.Fatal(err)
		}
		fm := newSeamFuseManager(ms)
		fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 42}
		unmounted, killed := 0, 0
		fm.lazyUnmount = func(string) error { unmounted++; return nil }
		fm.killPIDFn = func(int) error { killed++; return nil }
		r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 4200, StartTime: "42", MntPath: mnt, ClusterID: cluster}}, nil
		}

		if err := ms.client.DeleteSecret(context.Background()); err != nil {
			t.Fatalf("delete Secret: %v", err)
		}
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("reconcile with missing Secret: %v", err)
			}
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("reconciler removed state while Secret snapshot was unavailable")
		}
		if unmounted != 0 || killed != 0 || len(*events) != 0 {
			t.Fatalf("reconciler acted on missing Secret: unmounted=%d killed=%d events=%+v", unmounted, killed, *events)
		}

		if err := ms.AddStageVolume(mnt, cluster, "vol-a"); err != nil {
			t.Fatalf("mutation after Secret loss: %v", err)
		}
		phase4AssertAligned(t, ms)
		got := phase4MustMount(t, ms, mnt, cluster)
		phase4AssertStrings(t, "StageVolumes", got.StageVolumes, []string{"vol-a"})
	})

	t.Run("missing mounts key preserves other data and heals", func(t *testing.T) {
		ms, clientset := phase4NewMountState(t)
		base, mnt := phase3StagingMount(t, "missing-key")
		const cluster = "cluster-key"
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 42}); err != nil {
			t.Fatal(err)
		}
		phase4DropMountsKeyKeepingOtherData(t, ms, clientset)

		fm := newSeamFuseManager(ms)
		fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 42}
		unmounted, killed := 0, 0
		fm.lazyUnmount = func(string) error { unmounted++; return nil }
		fm.killPIDFn = func(int) error { killed++; return nil }
		r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 4200, StartTime: "42", MntPath: mnt, ClusterID: cluster}}, nil
		}
		for i := 0; i < 2; i++ {
			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("reconcile with missing mounts key: %v", err)
			}
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("reconciler removed state while mounts key was missing")
		}
		if unmounted != 0 || killed != 0 || len(*events) != 0 {
			t.Fatalf("reconciler acted on missing mounts key: unmounted=%d killed=%d events=%+v", unmounted, killed, *events)
		}

		if err := ms.UpdateFusePID(mnt, cluster, 43); err != nil {
			t.Fatalf("mutation with missing mounts key: %v", err)
		}
		secret, err := ms.client.GetSecret(context.Background())
		if err != nil {
			t.Fatalf("get healed Secret: %v", err)
		}
		if string(secret.Data["keep"]) != "v" {
			t.Fatalf("unrelated Secret key changed: %q", string(secret.Data["keep"]))
		}
		phase4AssertAligned(t, ms)
		if got := phase4MustMount(t, ms, mnt, cluster); got.FusePID != 43 {
			t.Fatalf("FusePID = %d, want 43", got.FusePID)
		}
	})

	t.Run("corrupt snapshot fails closed then heals on next mutation", func(t *testing.T) {
		base, mnt := phase3StagingMount(t, "corrupt-snapshot")
		const cluster = "cluster-corrupt"
		ms := newTestMountState(t)
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 42}); err != nil {
			t.Fatal(err)
		}
		if err := ms.AddVolume(mnt, cluster, "vol-live"); err != nil {
			t.Fatal(err)
		}
		if err := ms.client.UpdateSecretData(context.Background(), SecretDataKeyMounts, `{"mounts":[{`); err != nil {
			t.Fatalf("corrupt Secret: %v", err)
		}
		fm := newSeamFuseManager(ms)
		unmounted, killed := 0, 0
		fm.lazyUnmount = func(string) error { unmounted++; return nil }
		fm.killPIDFn = func(int) error { killed++; return nil }
		r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) { return nil, nil }

		if err := r.ReconcileOnce(context.Background()); err == nil {
			t.Fatal("reconcile succeeded on corrupt Secret snapshot")
		}
		if _, err := NewMountState(ms.client); err == nil {
			t.Fatal("NewMountState accepted corrupt Secret snapshot")
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok || unmounted != 0 || killed != 0 || len(*events) != 0 {
			t.Fatalf("reconciler acted on corrupt Secret: stateExists=%v unmounted=%d killed=%d events=%+v",
				ok, unmounted, killed, *events)
		}

		if err := ms.UpdateFusePID(mnt, cluster, 44); err != nil {
			t.Fatalf("mutation after corrupt Secret: %v", err)
		}
		phase4AssertAligned(t, ms)
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("reconcile after healing corrupt Secret: %v", err)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("healed mount state was removed")
		}
	})

	t.Run("external stale snapshot skips cleanup and heals on next mutation", func(t *testing.T) {
		base, mnt := phase3StagingMount(t, "stale-live")
		const cluster = "cluster-stale"
		ms := newTestMountState(t)
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 61}); err != nil {
			t.Fatal(err)
		}
		if err := ms.AddVolume(mnt, cluster, "vol-live"); err != nil {
			t.Fatal(err)
		}
		fm := newSeamFuseManager(ms)
		fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 61}
		unmounted, killed := 0, 0
		fm.lazyUnmount = func(string) error { unmounted++; return nil }
		fm.killPIDFn = func(int) error { killed++; return nil }
		r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 6100, StartTime: "61", MntPath: mnt, ClusterID: cluster}}, nil
		}

		phase4WriteMounts(t, ms, []*MountInfo{
			{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 61, RefCount: 0, Volumes: []string{}},
			{MntPath: filepath.Join(base, "stale-other", "fuse-mount"), ClusterID: "stale-cluster", FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 9, RefCount: 0, Volumes: []string{}},
		})
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("reconcile on stale Secret: %v", err)
			}
		}
		if !phase4HasEvent(*events, "validate_snapshot", "skip_stale") {
			t.Fatalf("stale Secret did not emit validate_snapshot/skip_stale: %+v", *events)
		}
		got := phase4MustMount(t, ms, mnt, cluster)
		phase4AssertStrings(t, "Volumes", got.Volumes, []string{"vol-live"})
		if want := 1; got.RefCount != want {
			t.Fatalf("RefCount = %d, want %d", got.RefCount, want)
		}
		if unmounted != 0 || killed != 0 {
			t.Fatalf("reconciler acted on stale Secret: unmounted=%d killed=%d", unmounted, killed)
		}

		if err := ms.UpdateFusePID(mnt, cluster, 62); err != nil {
			t.Fatalf("mutation after stale Secret: %v", err)
		}
		phase4AssertAligned(t, ms)
		*events = nil
		for i := 0; i < 3; i++ {
			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("reconcile after stale Secret healed: %v", err)
			}
		}
		if len(*events) != 0 || unmounted != 0 || killed != 0 {
			t.Fatalf("healed live mount had cleanup activity: events=%+v unmounted=%d killed=%d", *events, unmounted, killed)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("healed live mount was removed")
		}
	})

	t.Run("zero reference mount with stale snapshot converges after heal", func(t *testing.T) {
		base, mnt := phase3StagingMount(t, "stale-zero-ref")
		const cluster = "cluster-zero"
		ms := newTestMountState(t)
		if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 42}); err != nil {
			t.Fatal(err)
		}
		fm := newSeamFuseManager(ms)
		var unmounted []string
		var killed []int
		fm.lazyUnmount = func(path string) error {
			unmounted = append(unmounted, path)
			return nil
		}
		fm.killPIDFn = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		r, events := phase3SeamReconciler(t, ms, fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 4300, StartTime: "43", MntPath: mnt, ClusterID: cluster}}, nil
		}

		phase4WriteMounts(t, ms, []*MountInfo{
			{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 99, RefCount: 0, Volumes: []string{}},
		})
		for i := 0; i < 2; i++ {
			if err := r.ReconcileOnce(context.Background()); err != nil {
				t.Fatalf("reconcile on stale zero-ref snapshot: %v", err)
			}
		}
		if !phase4HasEvent(*events, "validate_snapshot", "skip_stale") {
			t.Fatalf("stale zero-ref snapshot did not skip: %+v", *events)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("stale zero-ref state was cleaned before snapshot agreement")
		}
		if len(unmounted) != 0 || len(killed) != 0 {
			t.Fatalf("stale zero-ref cleanup side effects: unmounted=%v killed=%v", unmounted, killed)
		}

		if err := ms.UpdateFusePID(mnt, cluster, 43); err != nil {
			t.Fatalf("heal zero-ref snapshot: %v", err)
		}
		phase4AssertAligned(t, ms)
		fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 43}
		*events = nil

		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("first reconcile after heal: %v", err)
		}
		if _, ok := ms.GetMount(mnt, cluster); !ok {
			t.Fatal("cleaned zero-ref mount without stability window")
		}
		if !phase4HasEvent(*events, "stop_zero_reference_mount", "pending") {
			t.Fatalf("missing pending event: %+v", *events)
		}
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("second reconcile after heal: %v", err)
		}
		if _, ok := ms.GetMount(mnt, cluster); ok {
			t.Fatal("zero-ref mount was not removed after stability window")
		}
		if !phase4HasEvent(*events, "stop_zero_reference_mount", "ok") {
			t.Fatalf("missing ok event: %+v", *events)
		}
		if len(unmounted) != 1 || unmounted[0] != mnt {
			t.Fatalf("unmounted = %v, want [%s]", unmounted, mnt)
		}
		if len(killed) != 1 || killed[0] != 43 {
			t.Fatalf("killed PIDs = %v, want [43]", killed)
		}
		if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
			t.Fatal("zero-ref FUSE process remained tracked after cleanup")
		}
	})
}

type phase4StageFixture struct {
	base        string
	mnt         string
	clusterID   string
	masterAddrs string
	volumeID    string
	ms          *MountState
	clientset   *fake.Clientset
	fm          *FuseManager
	n           *nodeService
	req         *csipb.NodeStageVolumeRequest
	mounted     atomic.Bool
	spawns      atomic.Int32
}

func newPhase4StageFixture(t *testing.T) *phase4StageFixture {
	t.Helper()
	base := t.TempDir()
	t.Setenv(EnvFuseStagingBaseDir, base)
	const masterAddrs = "m1:8995"
	const fsPath = "/data"
	const volumeID = "abcdef12@/data@pvc-a"
	clusterID := GenerateClusterID(masterAddrs)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(masterAddrs, fsPath, nil))

	ms, clientset := phase4NewMountState(t)
	fm := newSeamFuseManager(ms)
	fx := &phase4StageFixture{
		base:        base,
		mnt:         mnt,
		clusterID:   clusterID,
		masterAddrs: masterAddrs,
		volumeID:    volumeID,
		ms:          ms,
		clientset:   clientset,
		fm:          fm,
		n:           &nodeService{mountState: ms, fuseManager: fm},
		req: &csipb.NodeStageVolumeRequest{
			VolumeId:          volumeID,
			StagingTargetPath: filepath.Join(t.TempDir(), "stage"),
			VolumeContext: map[string]string{
				"master-addrs": masterAddrs,
				"fs-path":      fsPath,
				"curvine-path": "/data/pvc-a",
			},
		},
	}
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		fx.spawns.Add(1)
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         123,
			StartTime:   "123",
		}, nil
	}
	fm.mountedInTable = func(string) (bool, error) { return fx.mounted.Load(), nil }
	fm.processAliveFn = func(pid int) bool { return pid == 123 }
	fm.listFuseProcsFn = func(string) []fuseProcInfo { return nil }
	return fx
}

func TestPhase4GateStageSyncFailureRetryReusesStartedFuse(t *testing.T) {
	fx := newPhase4StageFixture(t)
	var fail atomic.Bool
	fx.clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail.Load() {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})

	fail.Store(true)
	_, err := fx.n.NodeStageVolume(context.Background(), fx.req)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeStageVolume error = %v, want Unavailable", err)
	}
	if fx.spawns.Load() != 1 {
		t.Fatalf("spawn count = %d, want 1", fx.spawns.Load())
	}
	if _, ok := fx.fm.GetFuseProcess(fx.mnt, fx.clusterID); !ok {
		t.Fatal("started FUSE process was dropped after state persistence failure")
	}
	if _, ok := fx.ms.GetMount(fx.mnt, fx.clusterID); ok {
		t.Fatal("syncMountState failure left a mount entry in memory")
	}
	phase4AssertAligned(t, fx.ms)

	fail.Store(false)
	fx.mounted.Store(true)
	if _, err := fx.n.NodeStageVolume(context.Background(), fx.req); err != nil {
		t.Fatalf("NodeStageVolume retry: %v", err)
	}
	if fx.spawns.Load() != 1 {
		t.Fatalf("retry spawned another FUSE process: spawn count = %d, want 1", fx.spawns.Load())
	}
	got := phase4MustMount(t, fx.ms, fx.mnt, fx.clusterID)
	if got.FusePID != 123 || got.FSPath != "/data" || got.MasterAddrs != fx.masterAddrs {
		t.Fatalf("mount runtime state = %+v", got)
	}
	phase4AssertStrings(t, "StageVolumes", got.StageVolumes, []string{fx.volumeID})
	if len(got.Volumes) != 0 || got.RefCount != 0 {
		t.Fatalf("stage changed published fields: %+v", got)
	}
	phase4AssertAligned(t, fx.ms)
}

func TestPhase4GateStageReferenceFailureRetryReusesStartedFuse(t *testing.T) {
	fx := newPhase4StageFixture(t)
	var updates atomic.Int32
	var failSecond atomic.Bool
	fx.clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		call := updates.Add(1)
		if failSecond.Load() && call == 2 {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})
	failSecond.Store(true)

	_, err := fx.n.NodeStageVolume(context.Background(), fx.req)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeStageVolume error = %v, want Unavailable", err)
	}
	if fx.spawns.Load() != 1 {
		t.Fatalf("spawn count = %d, want 1", fx.spawns.Load())
	}
	if _, ok := fx.fm.GetFuseProcess(fx.mnt, fx.clusterID); !ok {
		t.Fatal("started FUSE process was dropped after stage reference failure")
	}
	got := phase4MustMount(t, fx.ms, fx.mnt, fx.clusterID)
	if got.FusePID != 123 || len(got.StageVolumes) != 0 || len(got.Volumes) != 0 || got.RefCount != 0 {
		t.Fatalf("stage reference failure state = %+v", got)
	}
	phase4AssertAligned(t, fx.ms)

	fx.mounted.Store(true)
	if _, err := fx.n.NodeStageVolume(context.Background(), fx.req); err != nil {
		t.Fatalf("NodeStageVolume retry: %v", err)
	}
	if fx.spawns.Load() != 1 {
		t.Fatalf("retry spawned another FUSE process: spawn count = %d, want 1", fx.spawns.Load())
	}
	got = phase4MustMount(t, fx.ms, fx.mnt, fx.clusterID)
	phase4AssertStrings(t, "StageVolumes", got.StageVolumes, []string{fx.volumeID})
	phase4AssertAligned(t, fx.ms)
}

func TestPhase4GateStageFailureReconcilerConverges(t *testing.T) {
	t.Run("runtime orphan after sync failure", func(t *testing.T) {
		fx := newPhase4StageFixture(t)
		fx.clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("injected secret update failure")
		})
		_, err := fx.n.NodeStageVolume(context.Background(), fx.req)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodeStageVolume error = %v, want Unavailable", err)
		}
		if _, ok := fx.ms.GetMount(fx.mnt, fx.clusterID); ok {
			t.Fatal("sync failure left a mount state entry")
		}
		if _, ok := fx.fm.GetFuseProcess(fx.mnt, fx.clusterID); !ok {
			t.Fatal("sync failure did not leave a running FUSE process")
		}

		var unmounted []string
		var killed []int
		fx.fm.lazyUnmount = func(path string) error {
			unmounted = append(unmounted, path)
			return nil
		}
		fx.fm.killPIDFn = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		r, events := phase3SeamReconciler(t, fx.ms, fx.fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return fx.base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(fx.mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 123, StartTime: "123", MntPath: fx.mnt, ClusterID: fx.clusterID}}, nil
		}

		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("first reconcile: %v", err)
		}
		if !phase4HasEvent(*events, "cleanup_orphan_mount", "pending") {
			t.Fatalf("missing pending orphan event: %+v", *events)
		}
		if len(unmounted) != 0 || len(killed) != 0 {
			t.Fatalf("first reconcile had side effects: unmounted=%v killed=%v", unmounted, killed)
		}
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("second reconcile: %v", err)
		}
		if !phase4HasEvent(*events, "cleanup_orphan_mount", "ok") {
			t.Fatalf("missing ok orphan event: %+v", *events)
		}
		if len(unmounted) != 1 || unmounted[0] != fx.mnt {
			t.Fatalf("unmounted = %v, want [%s]", unmounted, fx.mnt)
		}
		if len(killed) != 1 || killed[0] != 123 {
			t.Fatalf("killed PIDs = %v, want [123]", killed)
		}
		if _, ok := fx.fm.GetFuseProcess(fx.mnt, fx.clusterID); ok {
			t.Fatal("runtime orphan FUSE process remained after cleanup")
		}
	})

	t.Run("zero reference state after stage reference failure", func(t *testing.T) {
		fx := newPhase4StageFixture(t)
		var updates atomic.Int32
		fx.clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
			if updates.Add(1) == 2 {
				return true, nil, errors.New("injected secret update failure")
			}
			return false, nil, nil
		})
		_, err := fx.n.NodeStageVolume(context.Background(), fx.req)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("NodeStageVolume error = %v, want Unavailable", err)
		}
		got := phase4MustMount(t, fx.ms, fx.mnt, fx.clusterID)
		if got.FusePID != 123 || len(got.StageVolumes) != 0 || len(got.Volumes) != 0 || got.RefCount != 0 {
			t.Fatalf("stage reference failure state = %+v", got)
		}

		var unmounted []string
		var killed []int
		fx.fm.lazyUnmount = func(path string) error {
			unmounted = append(unmounted, path)
			return nil
		}
		fx.fm.killPIDFn = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		r, events := phase3SeamReconciler(t, fx.ms, fx.fm, &keyedLifecycleLocks{})
		r.stagingBase = func() string { return fx.base }
		r.readMountInfo = func() ([]byte, error) { return phase3MountInfoFor(fx.mnt), nil }
		r.listFuseProcs = func() ([]fuseProcInfo, error) {
			return []fuseProcInfo{{PID: 123, StartTime: "123", MntPath: fx.mnt, ClusterID: fx.clusterID}}, nil
		}

		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("first reconcile: %v", err)
		}
		if !phase4HasEvent(*events, "stop_zero_reference_mount", "pending") {
			t.Fatalf("missing pending zero-ref event: %+v", *events)
		}
		if _, ok := fx.ms.GetMount(fx.mnt, fx.clusterID); !ok {
			t.Fatal("zero-ref state was cleaned before stability window")
		}
		if err := r.ReconcileOnce(context.Background()); err != nil {
			t.Fatalf("second reconcile: %v", err)
		}
		if !phase4HasEvent(*events, "stop_zero_reference_mount", "ok") {
			t.Fatalf("missing ok zero-ref event: %+v", *events)
		}
		if _, ok := fx.ms.GetMount(fx.mnt, fx.clusterID); ok {
			t.Fatal("zero-ref state remained after cleanup")
		}
		if len(unmounted) != 1 || unmounted[0] != fx.mnt {
			t.Fatalf("unmounted = %v, want [%s]", unmounted, fx.mnt)
		}
		if len(killed) != 1 || killed[0] != 123 {
			t.Fatalf("killed PIDs = %v, want [123]", killed)
		}
		if _, ok := fx.fm.GetFuseProcess(fx.mnt, fx.clusterID); ok {
			t.Fatal("zero-ref FUSE process remained after cleanup")
		}
		phase4AssertAligned(t, fx.ms)
	})
}

func TestPhase4GatePublishReferenceFailureRollsBackBindAndRetries(t *testing.T) {
	base := t.TempDir()
	t.Setenv(EnvFuseStagingBaseDir, base)
	const masterAddrs = "m1:8995"
	const fsPath = "/data"
	const curvinePath = "/data/pv-a"
	const volumeID = "abcdef12@/data@pvc-a"
	clusterID := GenerateClusterID(masterAddrs)
	mnt := ComputeFuseMntPath(GenerateMountKeyWithFuseParams(masterAddrs, fsPath, nil))
	hostSubPath := filepath.Join(mnt, "pv-a")
	if err := os.MkdirAll(hostSubPath, 0750); err != nil {
		t.Fatalf("create host sub-path: %v", err)
	}

	ms, clientset := phase4NewMountState(t)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: clusterID, FSPath: fsPath, MasterAddrs: masterAddrs, FusePID: 700}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, clusterID, volumeID); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	fm.processes[getProcessKey(mnt, clusterID)] = &FuseProcess{
		MntPath: mnt, ClusterID: clusterID, MasterAddrs: masterAddrs, FSPath: fsPath, PID: 700,
	}
	fm.processAliveFn = func(pid int) bool { return pid == 700 }
	fm.mountedInTable = func(string) (bool, error) { return true, nil }

	var fail atomic.Bool
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail.Load() {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})

	target := filepath.Join(t.TempDir(), "target")
	bindCalls := 0
	var unmounted []string
	n := &nodeService{mountState: ms, fuseManager: fm}
	n.bindMount = func(source, target string, readOnly bool) error {
		bindCalls++
		return nil
	}
	n.lazyUnmount = func(path string) error {
		unmounted = append(unmounted, path)
		return nil
	}
	request := publishRequest(volumeID, target, map[string]string{
		"master-addrs": masterAddrs,
		"fs-path":      fsPath,
		"curvine-path": curvinePath,
	})

	fail.Store(true)
	_, err := n.NodePublishVolume(context.Background(), request)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodePublishVolume error = %v, want Unavailable", err)
	}
	if bindCalls != 1 {
		t.Fatalf("bind calls = %d, want 1", bindCalls)
	}
	if len(unmounted) != 1 || unmounted[0] != target {
		t.Fatalf("bind rollback unmounted = %v, want [%s]", unmounted, target)
	}
	got := phase4MustMount(t, ms, mnt, clusterID)
	phase4AssertStrings(t, "StageVolumes", got.StageVolumes, []string{volumeID})
	if len(got.Volumes) != 0 || got.RefCount != 0 {
		t.Fatalf("publish reference failure state = %+v", got)
	}
	phase4AssertAligned(t, ms)

	fail.Store(false)
	if _, err := n.NodePublishVolume(context.Background(), request); err != nil {
		t.Fatalf("NodePublishVolume retry: %v", err)
	}
	if bindCalls != 2 {
		t.Fatalf("bind calls after retry = %d, want 2", bindCalls)
	}
	if len(unmounted) != 1 {
		t.Fatalf("retry performed unexpected rollback unmounts: %v", unmounted)
	}
	got = phase4MustMount(t, ms, mnt, clusterID)
	phase4AssertStrings(t, "Volumes", got.Volumes, []string{volumeID})
	phase4AssertStrings(t, "StageVolumes", got.StageVolumes, nil)
	if got.RefCount != 1 {
		t.Fatalf("RefCount = %d, want 1", got.RefCount)
	}
	phase4AssertAligned(t, ms)
}

func TestPhase4GateSecretDeletedRecreatePreservesState(t *testing.T) {
	ms, _ := phase4NewMountState(t)
	mnt := filepath.Join(t.TempDir(), "fuse-mount")
	const cluster = "cluster-recreate"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", MasterAddrs: "m1:8995", FusePID: 5}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	if err := ms.client.DeleteSecret(context.Background()); err != nil {
		t.Fatalf("delete Secret: %v", err)
	}
	if err := ms.UpdateFusePID(mnt, cluster, 6); err != nil {
		t.Fatalf("mutation after Secret deletion: %v", err)
	}
	phase4AssertAligned(t, ms)
	got := phase4MustMount(t, ms, mnt, cluster)
	if got.FusePID != 6 || got.FSPath != "/data" {
		t.Fatalf("recreated state = %+v", got)
	}
	phase4AssertStrings(t, "Volumes", got.Volumes, []string{"vol-a"})
	if got.RefCount != 1 {
		t.Fatalf("RefCount = %d, want 1", got.RefCount)
	}
}
