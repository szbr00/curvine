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
	"reflect"
	"syscall"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestPhase2StopFuseProcessPreservesOwnershipOnFailures(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-error"
		cluster = "cluster-stop-error"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 55}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 55}

	unmountErr := errors.New("device busy")
	fm.lazyUnmount = func(string) error { return unmountErr }
	err := fm.StopFuseProcess(mnt, cluster)
	if err == nil || !errors.Is(err, unmountErr) {
		t.Fatalf("StopFuseProcess unmount err = %v, want wrapped %v", err, unmountErr)
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
		t.Fatal("unmount failure dropped process ownership")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("unmount failure dropped mount state")
	}

	fm.lazyUnmount = func(string) error { return nil }
	killErr := errors.New("kill denied")
	fm.killPIDFn = func(int) error { return killErr }
	err = fm.StopFuseProcess(mnt, cluster)
	if err == nil || !errors.Is(err, killErr) {
		t.Fatalf("StopFuseProcess kill err = %v, want wrapped %v", err, killErr)
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); !ok {
		t.Fatal("kill failure dropped process ownership")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("kill failure dropped mount state")
	}

	fm.killPIDFn = func(int) error { return syscall.ESRCH }
	if err := fm.StopFuseProcess(mnt, cluster); err != nil {
		t.Fatalf("StopFuseProcess retry: %v", err)
	}
	if _, ok := fm.GetFuseProcess(mnt, cluster); ok {
		t.Fatal("successful Stop left process entry")
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("successful Stop left mount state")
	}
	if err := fm.StopFuseProcess(mnt, cluster); err != nil {
		t.Fatalf("idempotent StopFuseProcess: %v", err)
	}
}

func TestPhase2StopFuseProcessRetriesStateRemovalFailure(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/stop-state"
		cluster = "cluster-stop-state"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 55}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, cluster, "opaque-vol"); err != nil {
		t.Fatal(err)
	}
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset type %T", ms.client.clientset)
	}
	fail := true
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, errors.New("secret write failed")
		}
		return false, nil, nil
	})
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 55}

	if err := fm.StopFuseProcess(mnt, cluster); err == nil {
		t.Fatal("StopFuseProcess succeeded despite state removal failure")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("failed state removal lost mount ownership")
	}

	fail = false
	if err := fm.StopFuseProcess(mnt, cluster); err != nil {
		t.Fatalf("retry StopFuseProcess: %v", err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retry StopFuseProcess left mount state")
	}
}

func TestPhase2UnstageOpaqueHandleRetriesAfterStopFailure(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/opaque-retry"
		cluster = "abcdef12"
		volID   = "opaque-static-pv-retry"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddStageVolume(mnt, cluster, volID); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	failUnmount := true
	unmountErr := errors.New("still busy")
	fm.lazyUnmount = func(string) error {
		if failUnmount {
			return unmountErr
		}
		return nil
	}
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	fm.processes[getProcessKey(mnt, cluster)] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 11}
	n := &nodeService{mountState: ms, fuseManager: fm}

	_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volID})
	if err == nil {
		t.Fatal("NodeUnstageVolume succeeded despite stop failure")
	}
	if status.Code(err) != codes.Unavailable && status.Code(err) != codes.Internal {
		t.Fatalf("code=%v err=%v, want retryable status error", status.Code(err), err)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || !reflect.DeepEqual(mount.StageVolumes, []string{volID}) {
		t.Fatalf("failed unstage lost ownership: %+v ok=%v", mount, ok)
	}
	if len(killed) != 0 {
		t.Fatalf("unmount failure still killed FUSE: %v", killed)
	}

	failUnmount = false
	resp, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volID})
	if err != nil || resp == nil {
		t.Fatalf("retry NodeUnstageVolume = (%v, %v)", resp, err)
	}
	if _, ok := ms.GetMount(mnt, cluster); ok {
		t.Fatal("retry NodeUnstageVolume left mount state")
	}
	if !reflect.DeepEqual(killed, []int{11}) {
		t.Fatalf("killed = %v, want [11]", killed)
	}
}

func TestPhase2UnstageSharedVolumeReturnsErrorOnStateWriteFailure(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/shared-state"
		cluster = "cluster-shared"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 21}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-a"); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, "vol-b"); err != nil {
		t.Fatal(err)
	}
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset type %T", ms.client.clientset)
	}
	fail := true
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, errors.New("secret write failed")
		}
		return false, nil, nil
	})
	fm := newSeamFuseManager(ms)
	unmounted := false
	fm.lazyUnmount = func(string) error { unmounted = true; return nil }
	key := getProcessKey(mnt, cluster)
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: cluster, PID: 21}
	var killed []int
	fm.killPIDFn = func(pid int) error { killed = append(killed, pid); return nil }
	n := &nodeService{mountState: ms, fuseManager: fm}

	_, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"})
	if err == nil {
		t.Fatal("NodeUnstageVolume succeeded despite state write failure")
	}
	if status.Code(err) != codes.Unavailable && status.Code(err) != codes.Internal {
		t.Fatalf("code=%v err=%v, want retryable status error", status.Code(err), err)
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok || len(mount.Volumes) != 2 || mount.RefCount != 2 {
		t.Fatalf("failed unstage changed shared state: %+v ok=%v", mount, ok)
	}
	if unmounted || len(killed) != 0 {
		t.Fatalf("shared unstage failure touched FUSE: unmounted=%v killed=%v", unmounted, killed)
	}

	fail = false
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "vol-a"}); err != nil {
		t.Fatalf("retry NodeUnstageVolume: %v", err)
	}
	mount, ok = ms.GetMount(mnt, cluster)
	if !ok || len(mount.Volumes) != 1 || mount.Volumes[0] != "vol-b" {
		t.Fatalf("retry left mount = %+v ok=%v", mount, ok)
	}
	if unmounted || len(killed) != 0 {
		t.Fatalf("shared mount stopped too early: unmounted=%v killed=%v", unmounted, killed)
	}
}

func TestPhase2SecretSchemaStaysReadableAcrossStageReferenceField(t *testing.T) {
	const legacyJSON = `{"mounts":[{"mnt-path":"/mnt/legacy","fs-path":"/data","master-addrs":"m1:8995","cluster-id":"72b342c5","fuse-pid":42,"ref-count":1,"volumes":["vol-a"]}]}`
	clientset := fake.NewSimpleClientset()
	client := &K8sClient{
		clientset: clientset, namespace: "curvine", nodeName: "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
	if err := client.CreateOrUpdateSecret(context.Background(), map[string]string{SecretDataKeyMounts: legacyJSON}); err != nil {
		t.Fatal(err)
	}
	ms := newTestMountStateFrom(t, client)
	mount, ok := ms.GetMount("/mnt/legacy", "72b342c5")
	if !ok || mount.FusePID != 42 || mount.RefCount != 1 || len(mount.StageVolumes) != 0 {
		t.Fatalf("legacy mount loaded as %+v ok=%v", mount, ok)
	}
	if err := ms.AddStageVolume("/mnt/legacy", "72b342c5", "opaque-stage"); err != nil {
		t.Fatalf("AddStageVolume: %v", err)
	}
	secret, err := client.GetSecret(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	raw := secret.Data[SecretDataKeyMounts]
	var legacyView struct {
		Mounts []struct {
			MntPath     string   `json:"mnt-path"`
			FSPath      string   `json:"fs-path"`
			MasterAddrs string   `json:"master-addrs"`
			ClusterID   string   `json:"cluster-id"`
			FusePID     int      `json:"fuse-pid"`
			RefCount    int      `json:"ref-count"`
			Volumes     []string `json:"volumes"`
		} `json:"mounts"`
	}
	if err := json.Unmarshal(raw, &legacyView); err != nil {
		t.Fatalf("legacy reader cannot decode new Secret: %v\n%s", err, raw)
	}
	if len(legacyView.Mounts) != 1 {
		t.Fatalf("legacy view mounts = %+v", legacyView.Mounts)
	}
	got := legacyView.Mounts[0]
	if got.MntPath != "/mnt/legacy" || got.FusePID != 42 || got.RefCount != 1 ||
		!reflect.DeepEqual(got.Volumes, []string{"vol-a"}) {
		t.Fatalf("legacy view mount = %+v", got)
	}
}
