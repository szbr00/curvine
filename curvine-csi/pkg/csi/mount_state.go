// Copyright 2025 OPPO.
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
	"fmt"
	"path/filepath"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog"
)

const (
	// SecretDataKeyMounts is the key for mount state data in Secret
	SecretDataKeyMounts = "mounts.json"
)

// MountInfo represents information about a FUSE mount point
type MountInfo struct {
	MntPath     string   `json:"mnt-path"`
	FSPath      string   `json:"fs-path"`
	MasterAddrs string   `json:"master-addrs"`
	ClusterID   string   `json:"cluster-id"`
	FusePID     int      `json:"fuse-pid"`
	RefCount    int      `json:"ref-count"`
	Volumes     []string `json:"volumes"`
	// StageVolumes keeps Stage-to-Unstage references until Publish promotes
	// them into Volumes. Existing ref-count/volumes fields stay published-only.
	StageVolumes []string `json:"staged-volumes,omitempty"`
}

// MountState manages mount point state persisted in Kubernetes Secret
type MountState struct {
	client *K8sClient
	mounts map[string]*MountInfo // key: mnt-path@cluster-id
	mutex  sync.RWMutex
	// persistMu serializes Secret snapshots so concurrent mutations cannot
	// overwrite a newer state. It is never held while taking mutex and never
	// covers Secret network I/O while mutex is held.
	persistMu sync.Mutex
	ctx       context.Context
}

var errMountSecretSnapshotUnavailable = errors.New("mount state Secret snapshot unavailable")

// NewMountState creates a new MountState manager. A missing Secret or missing
// mounts key means this node has no recorded state yet; any other read error or
// an invalid snapshot fails closed instead of silently starting empty.
func NewMountState(client *K8sClient) (*MountState, error) {
	ctx := context.Background()
	mounts, _, err := loadMountStateFromSecret(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("failed to load mount state from Secret: %w", err)
	}
	ms := &MountState{
		client: client,
		mounts: make(map[string]*MountInfo, len(mounts)),
		ctx:    ctx,
	}
	for _, mount := range mounts {
		ms.mounts[getMountKey(mount.MntPath, mount.ClusterID)] = copyMountInfo(mount)
	}
	if len(ms.mounts) > 0 {
		klog.Infof("Loaded %d mount(s) from Secret", len(ms.mounts))
	}
	return ms, nil
}

// getMountKey generates a key for mount map
func getMountKey(mntPath, clusterID string) string {
	return fmt.Sprintf("%s@%s", mntPath, clusterID)
}

func loadMountStateFromSecret(ctx context.Context, client *K8sClient) ([]*MountInfo, bool, error) {
	secret, err := client.GetSecret(ctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, ok := secret.Data[SecretDataKeyMounts]
	if !ok {
		return nil, false, nil
	}
	if len(raw) == 0 {
		return nil, true, nil
	}
	mounts, err := decodeMountState(string(raw))
	if err != nil {
		return nil, true, fmt.Errorf("invalid mount state Secret: %w", err)
	}
	return mounts, true, nil
}

// readSecretSnapshot returns the persisted mount snapshot for reconciliation.
// A missing Secret is reported as unavailable so callers never treat absence
// of evidence as proof that a mount is orphaned.
func (ms *MountState) readSecretSnapshot(ctx context.Context) ([]*MountInfo, error) {
	mounts, present, err := loadMountStateFromSecret(ctx, ms.client)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, errMountSecretSnapshotUnavailable
	}
	return mounts, nil
}

func decodeMountState(data string) ([]*MountInfo, error) {
	var payload struct {
		Mounts []*MountInfo `json:"mounts"`
	}
	if err := json.Unmarshal([]byte(data), &payload); err != nil {
		return nil, fmt.Errorf("failed to unmarshal mount state: %w", err)
	}
	seenKeys := make(map[string]bool, len(payload.Mounts))
	for i, mount := range payload.Mounts {
		if mount == nil {
			return nil, fmt.Errorf("mount[%d] is null", i)
		}
		if mount.MntPath == "" || !filepath.IsAbs(mount.MntPath) {
			return nil, fmt.Errorf("mount[%d] has invalid mnt-path %q", i, mount.MntPath)
		}
		if mount.ClusterID == "" {
			return nil, fmt.Errorf("mount[%d] %s has empty cluster-id", i, mount.MntPath)
		}
		if mount.FusePID < 0 {
			return nil, fmt.Errorf("mount[%d] %s has negative fuse-pid %d", i, mount.MntPath, mount.FusePID)
		}
		if mount.RefCount < 0 || mount.RefCount != len(mount.Volumes) {
			return nil, fmt.Errorf("mount[%d] %s has ref-count %d for %d volume(s)", i, mount.MntPath, mount.RefCount, len(mount.Volumes))
		}
		key := getMountKey(mount.MntPath, mount.ClusterID)
		if seenKeys[key] {
			return nil, fmt.Errorf("duplicate mount key %s", key)
		}
		seenKeys[key] = true
		volumes := make(map[string]bool, len(mount.Volumes)+len(mount.StageVolumes))
		for _, v := range mount.Volumes {
			if volumes[v] {
				return nil, fmt.Errorf("mount %s has duplicate volume %q", key, v)
			}
			volumes[v] = true
		}
		for _, v := range mount.StageVolumes {
			if volumes[v] {
				return nil, fmt.Errorf("mount %s has duplicate or overlapping staged volume %q", key, v)
			}
			volumes[v] = true
		}
	}
	return payload.Mounts, nil
}

// saveToSecret persists a snapshot of the current state. The state mutex is
// only held while marshalling; the Kubernetes API call runs without it so
// readers and unrelated lifecycle work are never blocked on the network.
func (ms *MountState) saveToSecret() error {
	ms.persistMu.Lock()
	defer ms.persistMu.Unlock()
	return ms.persistLocked()
}

// persistLocked writes the current state while the caller holds persistMu.
func (ms *MountState) persistLocked() error {
	ms.mutex.RLock()
	mountsList := make([]*MountInfo, 0, len(ms.mounts))
	for _, mount := range ms.mounts {
		mountsList = append(mountsList, mount)
	}
	data, err := json.Marshal(struct {
		Mounts []*MountInfo `json:"mounts"`
	}{
		Mounts: mountsList,
	})
	ms.mutex.RUnlock()
	if err != nil {
		return fmt.Errorf("failed to marshal mount state: %v", err)
	}

	// Use context with timeout to avoid blocking indefinitely
	ctx, cancel := context.WithTimeout(ms.ctx, 5*time.Second)
	defer cancel()

	klog.Infof("Saving mount state to Secret (timeout: 5s)")
	if err := ms.client.UpdateSecretData(ctx, SecretDataKeyMounts, string(data)); err != nil {
		klog.Errorf("Failed to save mount state to Secret: %v", err)
		return err
	}
	klog.Infof("Mount state saved to Secret successfully")
	return nil
}

// mutateMount applies mutate to a single mount and persists it. If persistence
// fails the in-memory entry is rolled back so memory and Secret stay aligned.
func (ms *MountState) mutateMount(key string, mutate func(*MountInfo) bool) error {
	ms.persistMu.Lock()
	defer ms.persistMu.Unlock()

	ms.mutex.Lock()
	mount, exists := ms.mounts[key]
	if !exists {
		ms.mutex.Unlock()
		return fmt.Errorf("mount not found: %s", key)
	}
	previous := copyMountInfo(mount)
	if !mutate(mount) {
		ms.mutex.Unlock()
		return nil
	}
	ms.mutex.Unlock()

	if err := ms.persistLocked(); err != nil {
		ms.mutex.Lock()
		if _, exists := ms.mounts[key]; exists {
			ms.mounts[key] = previous
		}
		ms.mutex.Unlock()
		return err
	}
	return nil
}

// GetMount retrieves mount information
func (ms *MountState) GetMount(mntPath, clusterID string) (*MountInfo, bool) {
	klog.Infof("GetMount: acquiring RLock for mntPath: %s, clusterID: %s", mntPath, clusterID)
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()
	klog.Infof("GetMount: RLock acquired, checking mounts map")

	key := getMountKey(mntPath, clusterID)
	klog.Infof("GetMount: looking for key: %s", key)
	mount, exists := ms.mounts[key]
	if exists {
		klog.Infof("GetMount: mount found, FusePID: %d", mount.FusePID)
		// Return a copy to avoid race conditions
		return copyMountInfo(mount), true
	}
	klog.Infof("GetMount: mount not found for key: %s", key)
	return nil, false
}

// GetMountByClusterID finds mount information by cluster-id (returns first match)
func (ms *MountState) GetMountByClusterID(clusterID string) (*MountInfo, bool) {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	for _, mount := range ms.mounts {
		if mount.ClusterID == clusterID {
			// Return a copy to avoid race conditions
			return copyMountInfo(mount), true
		}
	}
	return nil, false
}

// FindMountForVolume returns the mount entry that references volumeID.
func (ms *MountState) FindMountForVolume(volumeID string) (*MountInfo, bool) {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	for _, mount := range ms.mounts {
		for _, v := range mount.Volumes {
			if v == volumeID {
				return copyMountInfo(mount), true
			}
		}
		for _, v := range mount.StageVolumes {
			if v == volumeID {
				return copyMountInfo(mount), true
			}
		}
	}
	return nil, false
}

// FindMountsByClusterIDAndFSPath returns all mount entries for a cluster and
// fs-path. The same pair can map to more than one mount when FUSE parameters
// differ, so callers must not assume the first match is their volume's mount.
func (ms *MountState) FindMountsByClusterIDAndFSPath(clusterID, fsPath string) []*MountInfo {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	var matches []*MountInfo
	for _, mount := range ms.mounts {
		if mount.ClusterID == clusterID && mount.FSPath == fsPath {
			matches = append(matches, copyMountInfo(mount))
		}
	}
	return matches
}

func copyMountInfo(mount *MountInfo) *MountInfo {
	mountCopy := *mount
	if mount.Volumes != nil {
		mountCopy.Volumes = append([]string(nil), mount.Volumes...)
	}
	if mount.StageVolumes != nil {
		mountCopy.StageVolumes = append([]string(nil), mount.StageVolumes...)
	}
	return &mountCopy
}

// GetAllMounts returns all mount information
func (ms *MountState) GetAllMounts() []*MountInfo {
	ms.mutex.RLock()
	defer ms.mutex.RUnlock()

	mounts := make([]*MountInfo, 0, len(ms.mounts))
	for _, mount := range ms.mounts {
		mounts = append(mounts, copyMountInfo(mount))
	}
	return mounts
}

// InvalidateFusePIDs forgets the FUSE PIDs loaded from the Secret. Embedded
// mode runs the daemon as this container's child, so a persisted PID cannot
// name anything in the new container; a zero PID routes NodePublishVolume
// through NodeStageVolume, whose staging path restages a stale mount.
func (ms *MountState) InvalidateFusePIDs() error {
	ms.persistMu.Lock()
	defer ms.persistMu.Unlock()

	type previousPID struct {
		key string
		pid int
	}
	var changed []previousPID
	ms.mutex.Lock()
	for key, mount := range ms.mounts {
		if mount.FusePID != 0 {
			changed = append(changed, previousPID{key: key, pid: mount.FusePID})
			mount.FusePID = 0
		}
	}
	ms.mutex.Unlock()

	if len(changed) == 0 {
		return nil
	}
	klog.Infof("Invalidated %d persisted FUSE PID(s): they belong to a previous container", len(changed))
	if err := ms.persistLocked(); err != nil {
		ms.mutex.Lock()
		for _, item := range changed {
			if mount, exists := ms.mounts[item.key]; exists {
				mount.FusePID = item.pid
			}
		}
		ms.mutex.Unlock()
		return err
	}
	return nil
}

// UpsertMountRuntime records the FUSE process serving a mount. An existing
// entry keeps its volumes and reference count: replacing them with an empty
// list would let a later unstage stop this daemon while another volume still
// uses it.
func (ms *MountState) UpsertMountRuntime(info *MountInfo) error {
	ms.persistMu.Lock()
	defer ms.persistMu.Unlock()

	key := getMountKey(info.MntPath, info.ClusterID)
	ms.mutex.Lock()
	if mount, exists := ms.mounts[key]; exists {
		prevFusePID, prevFSPath, prevMasterAddrs := mount.FusePID, mount.FSPath, mount.MasterAddrs
		changed := false
		if mount.FusePID != info.FusePID {
			mount.FusePID = info.FusePID
			changed = true
		}
		if mount.FSPath == "" && info.FSPath != "" {
			mount.FSPath = info.FSPath
			changed = true
		}
		if mount.MasterAddrs == "" && info.MasterAddrs != "" {
			mount.MasterAddrs = info.MasterAddrs
			changed = true
		}
		ms.mutex.Unlock()
		if !changed {
			return nil
		}
		if err := ms.persistLocked(); err != nil {
			ms.mutex.Lock()
			if mount, exists := ms.mounts[key]; exists {
				mount.FusePID = prevFusePID
				mount.FSPath = prevFSPath
				mount.MasterAddrs = prevMasterAddrs
			}
			ms.mutex.Unlock()
			return err
		}
		return nil
	}
	ms.mounts[key] = copyMountInfo(info)
	ms.mutex.Unlock()

	if err := ms.persistLocked(); err != nil {
		ms.mutex.Lock()
		delete(ms.mounts, key)
		ms.mutex.Unlock()
		return err
	}
	return nil
}

// AddMount adds or updates a mount point
func (ms *MountState) AddMount(mount *MountInfo) error {
	key := getMountKey(mount.MntPath, mount.ClusterID)

	ms.persistMu.Lock()
	defer ms.persistMu.Unlock()

	ms.mutex.Lock()
	previous, existed := ms.mounts[key]
	ms.mounts[key] = copyMountInfo(mount)
	ms.mutex.Unlock()

	if err := ms.persistLocked(); err != nil {
		ms.mutex.Lock()
		if existed {
			ms.mounts[key] = previous
		} else {
			delete(ms.mounts, key)
		}
		ms.mutex.Unlock()
		return err
	}
	return nil
}

// RemoveMount removes a mount point
func (ms *MountState) RemoveMount(mntPath, clusterID string) error {
	key := getMountKey(mntPath, clusterID)

	ms.persistMu.Lock()
	defer ms.persistMu.Unlock()

	ms.mutex.Lock()
	previous, existed := ms.mounts[key]
	if !existed {
		ms.mutex.Unlock()
		return nil
	}
	delete(ms.mounts, key)
	ms.mutex.Unlock()

	if err := ms.persistLocked(); err != nil {
		ms.mutex.Lock()
		ms.mounts[key] = previous
		ms.mutex.Unlock()
		return err
	}
	return nil
}

// IncrementRefCount increments reference count for a mount
func (ms *MountState) IncrementRefCount(mntPath, clusterID string) error {
	key := getMountKey(mntPath, clusterID)
	return ms.mutateMount(key, func(mount *MountInfo) bool {
		mount.RefCount++
		return true
	})
}

// DecrementRefCount decrements reference count for a mount
func (ms *MountState) DecrementRefCount(mntPath, clusterID string) error {
	key := getMountKey(mntPath, clusterID)
	return ms.mutateMount(key, func(mount *MountInfo) bool {
		if mount.RefCount == 0 {
			return false
		}
		mount.RefCount--
		return true
	})
}

// AddStageVolume records a Stage-to-Unstage reference without changing the
// published ref-count/volumes projection.
func (ms *MountState) AddStageVolume(mntPath, clusterID, volumeID string) error {
	key := getMountKey(mntPath, clusterID)
	return ms.mutateMount(key, func(mount *MountInfo) bool {
		if containsVolume(mount.Volumes, volumeID) || containsVolume(mount.StageVolumes, volumeID) {
			return false
		}
		mount.StageVolumes = append(mount.StageVolumes, volumeID)
		return true
	})
}

// AddVolume promotes a staged reference into the published volume list.
func (ms *MountState) AddVolume(mntPath, clusterID, volumeID string) error {
	key := getMountKey(mntPath, clusterID)
	return ms.mutateMount(key, func(mount *MountInfo) bool {
		changed := false
		if !containsVolume(mount.Volumes, volumeID) {
			mount.Volumes = append(mount.Volumes, volumeID)
			mount.RefCount++
			changed = true
		}
		if filtered, removed := removeVolume(mount.StageVolumes, volumeID); removed {
			mount.StageVolumes = filtered
			changed = true
		}
		return changed
	})
}

func containsVolume(volumes []string, volumeID string) bool {
	for _, v := range volumes {
		if v == volumeID {
			return true
		}
	}
	return false
}

func removeVolume(volumes []string, volumeID string) ([]string, bool) {
	filtered := make([]string, 0, len(volumes))
	removed := false
	for _, v := range volumes {
		if v == volumeID {
			removed = true
			continue
		}
		filtered = append(filtered, v)
	}
	if !removed {
		return volumes, false
	}
	if len(filtered) == 0 {
		return nil, true
	}
	return filtered, true
}

// RemoveVolume removes a volume from a mount's volume list
func (ms *MountState) RemoveVolume(mntPath, clusterID, volumeID string) error {
	key := getMountKey(mntPath, clusterID)
	return ms.mutateMount(key, func(mount *MountInfo) bool {
		// Remove volume from list. Only adjust the reference count when the
		// volume was actually present, otherwise a repeated (idempotent)
		// NodeUnpublish/NodeUnstage call would keep decrementing the shared
		// mount's refcount and could stop a FUSE mount still in use.
		newVolumes, removedPublished := removeVolume(mount.Volumes, volumeID)
		newStaged, removedStaged := removeVolume(mount.StageVolumes, volumeID)
		if !removedPublished && !removedStaged {
			return false
		}
		mount.Volumes = newVolumes
		mount.StageVolumes = newStaged
		mount.RefCount = len(newVolumes)
		return true
	})
}

// UpdateFusePID updates FUSE process ID for a mount
func (ms *MountState) UpdateFusePID(mntPath, clusterID string, pid int) error {
	key := getMountKey(mntPath, clusterID)
	return ms.mutateMount(key, func(mount *MountInfo) bool {
		mount.FusePID = pid
		return true
	})
}
