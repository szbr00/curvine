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

import "k8s.io/klog"

// volumeMountLookup resolves an opaque volume ID to the mount currently owning
// its stage/publish references. Lifecycle code must not depend on the handle
// format; format compatibility belongs to the lookup implementation.
type volumeMountLookup interface {
	FindMountForVolume(volumeID string) (*MountInfo, bool)
}

// mountStateVolumeLookup is the default lookup. Exact registered references
// are authoritative; structured-handle fallback exists only for legacy state
// that predates stage-reference tracking, and is refused when ambiguous.
type mountStateVolumeLookup struct {
	state *MountState
	parse func(string) (*VolumeHandleComponents, error)
}

func (l mountStateVolumeLookup) FindMountForVolume(volumeID string) (*MountInfo, bool) {
	if l.state == nil {
		return nil, false
	}
	if mount, ok := l.state.FindMountForVolume(volumeID); ok {
		return mount, true
	}
	if l.parse == nil {
		return nil, false
	}
	components, err := l.parse(volumeID)
	if err != nil {
		return nil, false
	}
	matches := l.state.FindMountsByClusterIDAndFSPath(components.ClusterID, components.FSPath)
	switch len(matches) {
	case 0:
		return nil, false
	case 1:
		return matches[0], true
	default:
		klog.Warningf("Multiple mounts match cluster-id %s and fs-path %s, but volume %s is not registered on any; skipping",
			components.ClusterID, components.FSPath, volumeID)
		return nil, false
	}
}
