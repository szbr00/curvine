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
	"os"
	"syscall"
	"testing"
)

func supervisorIdentitySeams(state, startTime string, args []string) *FuseSupervisor {
	return &FuseSupervisor{
		procStatFn: func(int) (string, string, error) {
			return state, startTime, nil
		},
		cmdlineFn: func(int) ([]string, error) {
			if args == nil {
				return nil, errors.New("no cmdline")
			}
			return args, nil
		},
	}
}

func TestPhase2SupervisorIdentityRequiresStartTimeAndCmdlineMount(t *testing.T) {
	pid := os.Getpid()
	mnt := "/var/lib/kubelet/plugins/kubernetes.io/csi/curvine/key/fuse-mount"
	cases := []struct {
		name string
		proc *FuseProcess
		sup  *FuseSupervisor
		want bool
	}{
		{
			name: "matching pid starttime cmdline and mount",
			proc: &FuseProcess{PID: pid, StartTime: "42", MntPath: mnt},
			sup:  supervisorIdentitySeams("S", "42", []string{"curvine-fuse", "--mnt-path", mnt}),
			want: true,
		},
		{
			name: "starttime mismatch rejects pid reuse",
			proc: &FuseProcess{PID: pid, StartTime: "42", MntPath: mnt},
			sup:  supervisorIdentitySeams("S", "43", []string{"curvine-fuse", "--mnt-path", mnt}),
			want: false,
		},
		{
			name: "zombie rejected",
			proc: &FuseProcess{PID: pid, StartTime: "42", MntPath: mnt},
			sup:  supervisorIdentitySeams("Z", "42", []string{"curvine-fuse", "--mnt-path", mnt}),
			want: false,
		},
		{
			name: "cmdline serving another mount rejected",
			proc: &FuseProcess{PID: pid, StartTime: "42", MntPath: mnt},
			sup:  supervisorIdentitySeams("S", "42", []string{"curvine-fuse", "--mnt-path", "/other/fuse-mount"}),
			want: false,
		},
		{
			name: "non curvine cmdline rejected",
			proc: &FuseProcess{PID: pid, StartTime: "42", MntPath: mnt},
			sup:  supervisorIdentitySeams("S", "42", []string{"sleep", "1000"}),
			want: false,
		},
		{
			name: "missing cmdline rejected",
			proc: &FuseProcess{PID: pid, StartTime: "42", MntPath: mnt},
			sup:  supervisorIdentitySeams("S", "42", nil),
			want: false,
		},
		{
			name: "legacy process without mount path still usable",
			proc: &FuseProcess{PID: pid},
			sup:  supervisorIdentitySeams("S", "42", nil),
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.sup.Alive(tc.proc); got != tc.want {
				t.Fatalf("Alive(%+v) = %v, want %v", tc.proc, got, tc.want)
			}
		})
	}
}

func TestPhase2SupervisorStartNormalizesIdentity(t *testing.T) {
	sup := &FuseSupervisor{}
	req := fuseSpawnRequest{
		MntPath: "/mnt/a", ClusterID: "cluster-a", MasterAddrs: "m1:8995",
		FSPath: "/data", MountKey: "/mnt/a@cluster-a",
	}
	proc, err := sup.Start(context.Background(), req, func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return &FuseProcess{PID: 100, StartTime: "7"}, nil
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if proc.MntPath != req.MntPath || proc.ClusterID != req.ClusterID ||
		proc.MasterAddrs != req.MasterAddrs || proc.FSPath != req.FSPath {
		t.Fatalf("normalized proc = %+v", proc)
	}
	if proc.StartedAt.IsZero() {
		t.Fatal("StartedAt not set")
	}
	if _, err := sup.Start(context.Background(), req, func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, errors.New("boom")
	}); err == nil {
		t.Fatal("spawn error not propagated")
	}
	if _, err := sup.Start(context.Background(), req, func(context.Context, fuseSpawnRequest) (*FuseProcess, error) {
		return nil, nil
	}); err == nil {
		t.Fatal("nil process accepted")
	}
}

func TestPhase2SupervisorAdoptPreservesOldMetadata(t *testing.T) {
	sup := &FuseSupervisor{}
	old := &FuseProcess{
		ClusterID: "cluster-old", MasterAddrs: "m1:8995", FSPath: "/data", PID: 11,
	}
	adopted, ok := sup.Adopt("/mnt/a", "cluster-new", old, []fuseProcInfo{{PID: 333, StartTime: "88"}})
	if !ok {
		t.Fatal("Adopt returned false")
	}
	if adopted.PID != 333 || adopted.StartTime != "88" || !adopted.adopted {
		t.Fatalf("adopted = %+v", adopted)
	}
	if adopted.ClusterID != "cluster-old" || adopted.MasterAddrs != "m1:8995" || adopted.FSPath != "/data" {
		t.Fatalf("adopted lost old metadata: %+v", adopted)
	}
	if _, ok := sup.Adopt("/mnt/a", "cluster-new", old, nil); ok {
		t.Fatal("Adopt with no matches returned true")
	}
}

func TestPhase2SupervisorStopTreatsESRCHAsSuccessAndReturnsRealErrors(t *testing.T) {
	sup := &FuseSupervisor{killPIDFn: func(int) error { return syscall.ESRCH }}
	if err := sup.Stop(&FuseProcess{PID: 5}); err != nil {
		t.Fatalf("Stop ESRCH = %v, want nil", err)
	}
	realErr := errors.New("permission denied")
	sup.killPIDFn = func(int) error { return realErr }
	if err := sup.Stop(&FuseProcess{PID: 5}); !errors.Is(err, realErr) {
		t.Fatalf("Stop real error = %v, want wrapped %v", err, realErr)
	}
}
