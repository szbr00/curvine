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
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestPhase2ConcurrentDifferentMountStartsOverlap(t *testing.T) {
	fm := newSeamFuseManager(nil)
	entered := make(chan string, 2)
	release := make(chan struct{})
	var seq atomic.Int32
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		entered <- req.MntPath
		<-release
		return &FuseProcess{
			MntPath:     req.MntPath,
			ClusterID:   req.ClusterID,
			MasterAddrs: req.MasterAddrs,
			FSPath:      req.FSPath,
			PID:         int(seq.Add(1)),
		}, nil
	}

	base := filepath.Join(t.TempDir(), "csi")
	mnts := []string{
		filepath.Join(base, "mount-a", "fuse-mount"),
		filepath.Join(base, "mount-b", "fuse-mount"),
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(mnts))
	for i := range mnts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- fm.StartFuseProcess(context.Background(), mnts[i], "cluster-a", "m1:8995", "/data/a", nil)
		}(i)
	}

	seen := make(map[string]bool)
	deadline := time.After(time.Second)
	for len(seen) < len(mnts) {
		select {
		case mnt := <-entered:
			seen[mnt] = true
		case <-deadline:
			close(release)
			wg.Wait()
			t.Fatalf("different mount starts blocked each other; reached spawn: %v", seen)
		}
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("StartFuseProcess: %v", err)
		}
	}
}

func phase2StageRequest(volumeID, curvinePath string) *csipb.NodeStageVolumeRequest {
	return &csipb.NodeStageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: filepath.Join("/tmp", "stage-"+volumeID),
		VolumeContext: map[string]string{
			"master-addrs": "m1:8995",
			"fs-path":      "/data",
			"curvine-path": curvinePath,
		},
	}
}

func TestPhase2SameMountStageWaitersHonorContext(t *testing.T) {
	ms := newTestMountState(t)
	fm := newSeamFuseManager(ms)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fm.spawnFuseFn = func(_ context.Context, req fuseSpawnRequest) (*FuseProcess, error) {
		once.Do(func() { close(entered) })
		<-release
		return &FuseProcess{
			MntPath: req.MntPath, ClusterID: req.ClusterID, MasterAddrs: req.MasterAddrs,
			FSPath: req.FSPath, PID: 321, StartTime: "321",
		}, nil
	}
	n := &nodeService{mountState: ms, fuseManager: fm}

	firstDone := make(chan error, 1)
	go func() {
		_, err := n.NodeStageVolume(context.Background(), phase2StageRequest("abcdef12@/data@pv-a", "/data/pv-a"))
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("first stage did not reach spawn")
	}

	waiterCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	waiterDone := make(chan error, 1)
	started := time.Now()
	go func() {
		_, err := n.NodeStageVolume(waiterCtx, phase2StageRequest("abcdef12@/data@pv-b", "/data/pv-b"))
		waiterDone <- err
	}()
	var waiterErr error
	select {
	case waiterErr = <-waiterDone:
	case <-time.After(400 * time.Millisecond):
		close(release)
		<-firstDone
		t.Fatal("same-mount stage waiter ignored request context and blocked behind the holder")
	}
	elapsed := time.Since(started)
	if code := status.Code(waiterErr); code != codes.DeadlineExceeded && code != codes.Canceled {
		close(release)
		<-firstDone
		t.Fatalf("waiter code = %v (err=%v), want context error", code, waiterErr)
	}
	if elapsed > 300*time.Millisecond {
		close(release)
		<-firstDone
		t.Fatalf("waiter returned after %s, want prompt cancellation", elapsed)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first stage: %v", err)
	}
}

func TestPhase2InvalidPublishPathHasNoMountSideEffects(t *testing.T) {
	fm := newSeamFuseManager(nil)
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		t.Error("invalid publish must not scan processes or probe mounts")
		return nil
	}
	fm.mountedInTable = func(string) (bool, error) {
		t.Error("invalid publish must not inspect mount table")
		return false, nil
	}
	fm.spawnFuseFn = func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		t.Error("invalid publish must not spawn a FUSE process")
		return nil, nil
	}
	n := &nodeService{fuseManager: fm}
	req := publishRequest("abcdef12@/data@pv-bad", "/tmp/phase2-target", map[string]string{
		"master-addrs": "m1:8995",
		"fs-path":      "/data",
		"curvine-path": "/outside/pv-bad",
	})
	_, err := n.NodePublishVolume(context.Background(), req)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code=%v err=%v, want InvalidArgument", status.Code(err), err)
	}
}

func TestPhase2StateReadNotBlockedBySecretWrite(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	client := &K8sClient{
		clientset: clientset, namespace: "curvine", nodeName: "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
	ms := newTestMountStateFrom(t, client)
	const (
		mnt     = "/mnt/curvine"
		cluster = "cluster-state"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FusePID: 42}); err != nil {
		t.Fatal(err)
	}
	updateEntered := make(chan struct{})
	releaseUpdate := make(chan struct{})
	var once sync.Once
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { close(updateEntered) })
		<-releaseUpdate
		return false, nil, nil
	})
	writeDone := make(chan error, 1)
	go func() { writeDone <- ms.UpdateFusePID(mnt, cluster, 77) }()
	select {
	case <-updateEntered:
	case <-time.After(2 * time.Second):
		close(releaseUpdate)
		t.Fatal("UpdateFusePID did not reach Secret update")
	}

	readDone := make(chan *MountInfo, 1)
	go func() {
		mount, _ := ms.GetMount(mnt, cluster)
		readDone <- mount
	}()
	var read *MountInfo
	readBlocked := false
	select {
	case read = <-readDone:
	case <-time.After(200 * time.Millisecond):
		readBlocked = true
	}
	close(releaseUpdate)
	if err := <-writeDone; err != nil {
		t.Fatalf("UpdateFusePID: %v", err)
	}
	if readBlocked {
		t.Fatal("state read blocked while Secret network write was in progress")
	}
	if read == nil {
		t.Fatal("state read returned no mount")
	}
	stored, ok := ms.GetMount(mnt, cluster)
	if !ok || stored.FusePID != 77 {
		t.Fatalf("stored mount = %+v ok=%v, want PID 77", stored, ok)
	}
}

func TestPhase2StateMutationRollsBackOnSecretWriteFailure(t *testing.T) {
	ms := newTestMountState(t)
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatalf("unexpected clientset type %T", ms.client.clientset)
	}
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/state", ClusterID: "cluster-state", FusePID: 42}); err != nil {
		t.Fatal(err)
	}
	var fail atomic.Bool
	fail.Store(true)
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if fail.Load() {
			return true, nil, errors.New("secret write failed")
		}
		return false, nil, nil
	})

	if err := ms.UpdateFusePID("/mnt/state", "cluster-state", 77); err == nil {
		t.Fatal("UpdateFusePID succeeded despite Secret write failure")
	}
	mount, ok := ms.GetMount("/mnt/state", "cluster-state")
	if !ok || mount.FusePID != 42 {
		t.Fatalf("state after failed UpdateFusePID = %+v ok=%v, want rollback to PID 42", mount, ok)
	}
	if err := ms.RemoveMount("/mnt/state", "cluster-state"); err == nil {
		t.Fatal("RemoveMount succeeded despite Secret write failure")
	}
	if _, ok := ms.GetMount("/mnt/state", "cluster-state"); !ok {
		t.Fatal("failed RemoveMount removed mount from memory; retry would lose ownership")
	}
	if err := ms.AddVolume("/mnt/state", "cluster-state", "vol-a"); err == nil {
		t.Fatal("AddVolume succeeded despite Secret write failure")
	}
	mount, ok = ms.GetMount("/mnt/state", "cluster-state")
	if !ok || len(mount.Volumes) != 0 || mount.RefCount != 0 {
		t.Fatalf("failed AddVolume left volume reference in memory: %+v ok=%v", mount, ok)
	}

	fail.Store(false)
	if err := ms.UpdateFusePID("/mnt/state", "cluster-state", 77); err != nil {
		t.Fatalf("retry UpdateFusePID: %v", err)
	}
	reloaded := newTestMountStateFrom(t, ms.client)
	if got, ok := reloaded.GetMount("/mnt/state", "cluster-state"); !ok || got.FusePID != 77 {
		t.Fatalf("persisted state after retry = %+v ok=%v, want PID 77", got, ok)
	}
}
