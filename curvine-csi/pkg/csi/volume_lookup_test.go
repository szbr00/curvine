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
	"reflect"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

type phase2RecordingLookup struct {
	mount   *MountInfo
	found   bool
	queries []string
}

func (l *phase2RecordingLookup) FindMountForVolume(volumeID string) (*MountInfo, bool) {
	l.queries = append(l.queries, volumeID)
	if l.found && l.mount != nil && l.mount.MntPath == "/mnt/from-lookup" {
		copy := copyMountInfo(l.mount)
		return copy, true
	}
	return nil, l.found
}

func TestPhase2NodeUnstageUsesOpaqueVolumeLookup(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/from-lookup"
		cluster = "opaque-cluster"
		volID   = "completely-opaque-static-id"
		other   = "other-volume"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data"}); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, volID); err != nil {
		t.Fatal(err)
	}
	if err := ms.AddVolume(mnt, cluster, other); err != nil {
		t.Fatal(err)
	}

	fm := newSeamFuseManager(ms)
	fm.lazyUnmount = func(string) error { return nil }
	var killed []int
	fm.killPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	lookup := &phase2RecordingLookup{found: true, mount: &MountInfo{
		MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 7,
	}}
	n := &nodeService{mountState: ms, fuseManager: fm, volumeLookup: lookup}

	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: volID}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if len(lookup.queries) == 0 {
		t.Fatal("NodeUnstageVolume did not query the opaque volume lookup")
	}
	for _, q := range lookup.queries {
		if q != volID {
			t.Fatalf("lookup queries = %v, want exact opaque id %q", lookup.queries, volID)
		}
	}
	mount, ok := ms.GetMount(mnt, cluster)
	if !ok {
		t.Fatal("unrelated reference was removed with the unstaged volume")
	}
	if mount.RefCount != 1 || len(mount.Volumes) != 1 || mount.Volumes[0] != other {
		t.Fatalf("mount after unstage = %+v, want only %s", mount, other)
	}
	if len(killed) != 0 {
		t.Fatalf("shared mount stopped FUSE process: killed=%v", killed)
	}
}

func TestPhase2NodeUnstageDoesNotParseHandleWhenLookupReturnsMiss(t *testing.T) {
	ms := newTestMountState(t)
	const (
		mnt     = "/mnt/legacy-match"
		cluster = "abcdef12"
	)
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: "/data", FusePID: 11}); err != nil {
		t.Fatal(err)
	}
	fm := newSeamFuseManager(ms)
	unmounted := false
	fm.lazyUnmount = func(string) error { unmounted = true; return nil }
	lookup := &phase2RecordingLookup{found: false}
	n := &nodeService{mountState: ms, fuseManager: fm, volumeLookup: lookup}

	// The ID is structured, but the lifecycle path must trust the lookup.
	// Falling back to ParseVolumeHandle here would tear down an unrelated mount.
	handle := cluster + "@/data@pvc-not-registered"
	if _, err := n.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: handle}); err != nil {
		t.Fatalf("NodeUnstageVolume: %v", err)
	}
	if !reflect.DeepEqual(lookup.queries, []string{handle}) {
		t.Fatalf("lookup queries = %v", lookup.queries)
	}
	if unmounted {
		t.Fatal("NodeUnstageVolume parsed the handle itself and touched another mount")
	}
	if _, ok := ms.GetMount(mnt, cluster); !ok {
		t.Fatal("unrelated mount was removed")
	}
}

func TestPhase2DefaultVolumeLookupPreservesLegacyFallback(t *testing.T) {
	ms := newTestMountState(t)
	const (
		cluster = "abcdef12"
		fsPath  = "/data"
	)
	mnt := "/mnt/unique"
	if err := ms.AddMount(&MountInfo{MntPath: mnt, ClusterID: cluster, FSPath: fsPath}); err != nil {
		t.Fatal(err)
	}
	lookup := mountStateVolumeLookup{state: ms, parse: ParseVolumeHandle}

	// Exact registered lookup wins.
	if err := ms.AddVolume(mnt, cluster, "opaque-id"); err != nil {
		t.Fatal(err)
	}
	if got, ok := lookup.FindMountForVolume("opaque-id"); !ok || got.MntPath != mnt {
		t.Fatalf("exact lookup = (%+v, %v), want %s", got, ok, mnt)
	}

	// Structured handle remains a compatibility fallback when unique.
	if got, ok := lookup.FindMountForVolume(cluster + "@/data@pv-name"); !ok || got.MntPath != mnt {
		t.Fatalf("legacy fallback = (%+v, %v), want %s", got, ok, mnt)
	}
	// Opaque miss is not an error and must not match anything.
	if got, ok := lookup.FindMountForVolume("other-opaque"); ok || got != nil {
		t.Fatalf("opaque miss = (%+v, %v), want (nil,false)", got, ok)
	}

	// Ambiguous cluster/fs pair is refused rather than guessing one mount.
	if err := ms.AddMount(&MountInfo{MntPath: "/mnt/second", ClusterID: cluster, FSPath: fsPath}); err != nil {
		t.Fatal(err)
	}
	if got, ok := lookup.FindMountForVolume(cluster + "@/data@pv-name"); ok || got != nil {
		t.Fatalf("ambiguous fallback = (%+v, %v), want (nil,false)", got, ok)
	}
}
