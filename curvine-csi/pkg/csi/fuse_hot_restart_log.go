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
	"fmt"
	"strings"
	"time"

	"k8s.io/klog"
)

// fuseHotRestartEvent is the structured log record for externally triggered
// (D1) SIGUSR1 takeovers detected by the node plugin.
type fuseHotRestartEvent struct {
	RequestID string
	Trigger   string
	MountKey  string
	MntPath   string
	ClusterID string
	Volumes   []string
	OldPID    int
	NewPID    int
	Elapsed   time.Duration
	Action    string
	Result    string
	Err       error
}

func hotRestartResult(err error) string {
	if err != nil {
		return "failed"
	}
	return "completed"
}

func formatFuseHotRestartEvent(ev fuseHotRestartEvent) string {
	trigger := ev.Trigger
	if trigger == "" {
		trigger = "D1"
	}
	volumes := "none"
	if len(ev.Volumes) > 0 {
		volumes = strings.Join(ev.Volumes, ",")
	}
	msg := fmt.Sprintf("HotRestart: requestID=%s trigger=%s mountKey=%s mntPath=%s clusterID=%s volumes=%s oldPID=%d newPID=%d elapsed=%s action=%s result=%s sig=SIGUSR1",
		ev.RequestID, trigger, ev.MountKey, ev.MntPath, ev.ClusterID, volumes, ev.OldPID, ev.NewPID, ev.Elapsed, ev.Action, ev.Result)
	if ev.Err != nil {
		msg += fmt.Sprintf(" error=%q", ev.Err.Error())
	}
	return msg
}

func (fm *FuseManager) emitD1HotRestartEvent(ev fuseHotRestartEvent) {
	if ev.RequestID == "" {
		ev.RequestID = generateRequestID()
	}
	if ev.Trigger == "" {
		ev.Trigger = "D1"
	}
	if ev.MountKey == "" {
		ev.MountKey = mountKeyFromMntPath(ev.MntPath)
	}
	if ev.Volumes == nil {
		ev.Volumes = fm.mountVolumeIDs(ev.MntPath, ev.ClusterID)
	}
	if fm.hotRestartEventFn != nil {
		fm.hotRestartEventFn(ev)
		return
	}
	msg := formatFuseHotRestartEvent(ev)
	if ev.Result == "completed" {
		klog.Infof("%s", msg)
		return
	}
	klog.Warningf("%s", msg)
}

func (fm *FuseManager) currentFusePID(key, mntPath, clusterID string) int {
	fm.mutex.RLock()
	proc := fm.processes[key]
	fm.mutex.RUnlock()
	if proc != nil && proc.PID > 0 {
		return proc.PID
	}
	if fm.mountState != nil {
		if mount, ok := fm.mountState.GetMount(mntPath, clusterID); ok {
			return mount.FusePID
		}
	}
	return 0
}

func (fm *FuseManager) mountVolumeIDs(mntPath, clusterID string) []string {
	if fm.mountState == nil {
		return nil
	}
	mount, ok := fm.mountState.GetMount(mntPath, clusterID)
	if !ok {
		return nil
	}
	volumes := make([]string, 0, len(mount.Volumes)+len(mount.StageVolumes))
	seen := make(map[string]bool, len(mount.Volumes)+len(mount.StageVolumes))
	for _, volumeID := range append(append([]string{}, mount.Volumes...), mount.StageVolumes...) {
		if volumeID == "" || seen[volumeID] {
			continue
		}
		seen[volumeID] = true
		volumes = append(volumes, volumeID)
	}
	return volumes
}
