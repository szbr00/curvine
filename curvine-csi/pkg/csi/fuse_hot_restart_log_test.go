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
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func recordD1Events(fm *FuseManager) *[]fuseHotRestartEvent {
	events := make([]fuseHotRestartEvent, 0)
	fm.hotRestartEventFn = func(ev fuseHotRestartEvent) {
		events = append(events, ev)
	}
	return &events
}

func removeProcessForTest(fm *FuseManager, key string) {
	fm.mutex.Lock()
	delete(fm.processes, key)
	fm.mutex.Unlock()
}

func failSecretUpdates(ms *MountState) {
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		return
	}
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("secret write failed")
	})
}

func TestD1HotRestartEventFormatCarriesObservabilityFields(t *testing.T) {
	line := formatFuseHotRestartEvent(fuseHotRestartEvent{
		RequestID: "req-1234",
		Trigger:   "D1",
		MountKey:  "mk1",
		MntPath:   "/m/mk1/fuse-mount",
		ClusterID: "cluster-1",
		Volumes:   []string{"vol-a", "vol-b"},
		OldPID:    111,
		NewPID:    333,
		Elapsed:   12 * time.Millisecond,
		Action:    "adopt_successor",
		Result:    "completed",
	})
	for _, token := range []string{
		"HotRestart:",
		"requestID=req-1234",
		"trigger=D1",
		"mountKey=mk1",
		"/m/mk1/fuse-mount",
		"clusterID=cluster-1",
		"volumes=vol-a,vol-b",
		"oldPID=111",
		"newPID=333",
		"elapsed=12ms",
		"action=adopt_successor",
		"result=completed",
		"sig=SIGUSR1",
	} {
		if !strings.Contains(line, token) {
			t.Fatalf("event line %q missing %q", line, token)
		}
	}

	failed := formatFuseHotRestartEvent(fuseHotRestartEvent{
		RequestID: "req-9",
		MountKey:  "mk1",
		MntPath:   "/m/mk1/fuse-mount",
		ClusterID: "cluster-1",
		OldPID:    111,
		NewPID:    0,
		Elapsed:   time.Second,
		Action:    "clear_fuse_pid",
		Result:    "failed",
		Err:       errors.New("secret write failed"),
	})
	if !strings.Contains(failed, "trigger=D1") {
		t.Fatalf("default trigger missing: %q", failed)
	}
	if !strings.Contains(failed, "volumes=none") {
		t.Fatalf("empty volumes should be explicit: %q", failed)
	}
	if !strings.Contains(failed, `error="secret write failed"`) {
		t.Fatalf("failure event missing error: %q", failed)
	}
}

func TestHandleProcessExitLogsStructuredTakeover(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "mk1", "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, "cluster-1", "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	proc := &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processes[key] = proc
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 333, StartTime: "77"}}
	}
	fm.processAliveFn = func(int) bool { return false }
	events := recordD1Events(fm)

	fm.handleProcessExit(key, proc)
	removeProcessForTest(fm, key)

	if len(*events) != 1 {
		t.Fatalf("events = %+v, want one takeover event", *events)
	}
	ev := (*events)[0]
	if ev.RequestID == "" || !strings.HasPrefix(ev.RequestID, "req-") {
		t.Fatalf("requestID = %q, want generated req-*", ev.RequestID)
	}
	if ev.Trigger != "D1" || ev.Action != "adopt_successor" || ev.Result != "completed" || ev.Err != nil {
		t.Fatalf("unexpected event metadata: %+v", ev)
	}
	if ev.MountKey != "mk1" || ev.MntPath != mnt || ev.ClusterID != "cluster-1" {
		t.Fatalf("unexpected mount identity in event: %+v", ev)
	}
	if len(ev.Volumes) != 1 || ev.Volumes[0] != "vol-a" {
		t.Fatalf("volumes = %v, want [vol-a]", ev.Volumes)
	}
	if ev.OldPID != 111 || ev.NewPID != 333 || ev.Elapsed < 0 {
		t.Fatalf("unexpected PID/elapsed in event: %+v", ev)
	}
}

func TestHandleProcessExitLogsStructuredStateSyncFailure(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "mk1", "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	failSecretUpdates(ms)
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	proc := &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processes[key] = proc
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 333, StartTime: "77"}}
	}
	fm.processAliveFn = func(int) bool { return false }
	events := recordD1Events(fm)

	fm.handleProcessExit(key, proc)
	removeProcessForTest(fm, key)

	if len(*events) != 1 {
		t.Fatalf("events = %+v, want one state sync failure event", *events)
	}
	ev := (*events)[0]
	if ev.Action != "adopt_successor" || ev.Result != "failed" || ev.Err == nil {
		t.Fatalf("unexpected failure event: %+v", ev)
	}
	if !strings.Contains(ev.Err.Error(), "secret write failed") {
		t.Fatalf("error = %v, want secret write failure", ev.Err)
	}
	if ev.OldPID != 111 || ev.NewPID != 333 || ev.MountKey != "mk1" {
		t.Fatalf("unexpected failure event fields: %+v", ev)
	}
	mount, ok := ms.GetMount(mnt, "cluster-1")
	if !ok || mount.FusePID != 111 {
		t.Fatalf("state after failed sync = %+v ok=%v, want rollback PID 111", mount, ok)
	}
}

func TestHandleProcessExitLogsStructuredNoSuccessorFallback(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "mk1", "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	proc := &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processes[key] = proc
	events := recordD1Events(fm)

	fm.handleProcessExit(key, proc)

	if len(*events) != 1 {
		t.Fatalf("events = %+v, want one fallback event", *events)
	}
	ev := (*events)[0]
	if ev.Action != "clear_fuse_pid" || ev.Result != "no_successor" || ev.Err != nil {
		t.Fatalf("unexpected fallback event: %+v", ev)
	}
	if ev.OldPID != 111 || ev.NewPID != 0 || ev.MountKey != "mk1" || ev.MntPath != mnt {
		t.Fatalf("unexpected fallback fields: %+v", ev)
	}
	if ev.RequestID == "" || ev.Trigger != "D1" {
		t.Fatalf("missing requestID/trigger: %+v", ev)
	}
	mount, ok := ms.GetMount(mnt, "cluster-1")
	if !ok || mount.FusePID != 0 {
		t.Fatalf("persisted mount = %+v ok=%v, want FusePID 0", mount, ok)
	}
}

func TestHandleProcessExitLogsStructuredStateClearFailure(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "mk1", "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	failSecretUpdates(ms)
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	proc := &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processes[key] = proc
	events := recordD1Events(fm)

	fm.handleProcessExit(key, proc)

	if len(*events) != 2 {
		t.Fatalf("events = %+v, want no_successor and state clear failure", *events)
	}
	if (*events)[0].Action != "clear_fuse_pid" || (*events)[0].Result != "no_successor" {
		t.Fatalf("first event = %+v, want no_successor fallback", (*events)[0])
	}
	failed := (*events)[1]
	if failed.Action != "clear_fuse_pid" || failed.Result != "failed" || failed.Err == nil {
		t.Fatalf("second event = %+v, want clear state failure", failed)
	}
	if failed.RequestID != (*events)[0].RequestID {
		t.Fatalf("failure event requestID %q does not correlate with %q",
			failed.RequestID, (*events)[0].RequestID)
	}
	mount, ok := ms.GetMount(mnt, "cluster-1")
	if !ok || mount.FusePID != 111 {
		t.Fatalf("persisted mount = %+v ok=%v, want unchanged PID 111", mount, ok)
	}
}

func TestMountReadyLogsStructuredTakeover(t *testing.T) {
	ms := newTestMountState(t)
	mnt := filepath.Join(t.TempDir(), "mk1", "fuse-mount")
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: "cluster-1", FusePID: 111}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, "cluster-1", "vol-a"); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	key := getProcessKey(mnt, "cluster-1")
	fm.processes[key] = &FuseProcess{MntPath: mnt, ClusterID: "cluster-1", PID: 111}
	fm.processAliveFn = func(int) bool { return false }
	fm.listFuseProcsFn = func(string) []fuseProcInfo {
		return []fuseProcInfo{{PID: 333, StartTime: "77"}}
	}
	fm.mountedInTable = func(string) (bool, error) { return true, nil }
	events := recordD1Events(fm)

	ready, err := fm.MountReady(mnt, "cluster-1")
	if err != nil || !ready {
		t.Fatalf("MountReady ready=%v err=%v, want ready after successor adoption", ready, err)
	}
	if len(*events) != 1 {
		t.Fatalf("events = %+v, want one takeover event", *events)
	}
	ev := (*events)[0]
	if ev.Action != "adopt_successor" || ev.Result != "completed" || ev.OldPID != 111 || ev.NewPID != 333 {
		t.Fatalf("unexpected MountReady takeover event: %+v", ev)
	}
	if ev.MountKey != "mk1" || ev.Trigger != "D1" || ev.RequestID == "" {
		t.Fatalf("missing identity metadata: %+v", ev)
	}
}
