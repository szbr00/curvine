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
	"strings"
	"sync/atomic"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func newPhase3K8sClient() (*K8sClient, *fake.Clientset) {
	clientset := fake.NewSimpleClientset()
	return &K8sClient{
		clientset:  clientset,
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}, clientset
}

func TestPhase3NewMountStateFailsOnSecretReadError(t *testing.T) {
	client, clientset := newPhase3K8sClient()
	clientset.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})

	ms, err := NewMountState(client)
	if err == nil {
		t.Fatalf("NewMountState returned state %+v despite Secret read failure", ms)
	}
	if !strings.Contains(err.Error(), "apiserver unavailable") {
		t.Fatalf("NewMountState error = %v, want underlying Secret read failure", err)
	}
}

func TestPhase3NewMountStateFailsOnCorruptSnapshot(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{
			name: "invalid json",
			data: `{"mounts":[`,
		},
		{
			name: "duplicate mount key",
			data: `{"mounts":[` +
				`{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":0,"volumes":[]},` +
				`{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":0,"volumes":[]}]}`,
		},
		{
			name: "volume in both reference lists",
			data: `{"mounts":[` +
				`{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":1,"volumes":["vol-a"],"staged-volumes":["vol-a"]}]}`,
		},
		{
			name: "ref count drift",
			data: `{"mounts":[` +
				`{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":2,"volumes":["vol-a"]}]}`,
		},
		{
			name: "relative mount path",
			data: `{"mounts":[` +
				`{"mnt-path":"relative/path","cluster-id":"c1","ref-count":0,"volumes":[]}]}`,
		},
		{
			name: "negative fuse pid",
			data: `{"mounts":[` +
				`{"mnt-path":"/mnt/a","cluster-id":"c1","fuse-pid":-1,"ref-count":0,"volumes":[]}]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := newPhase3K8sClient()
			if err := client.CreateOrUpdateSecret(context.Background(), map[string]string{
				SecretDataKeyMounts: tc.data,
			}); err != nil {
				t.Fatalf("seed secret: %v", err)
			}
			ms, err := NewMountState(client)
			if err == nil {
				t.Fatalf("NewMountState accepted invalid snapshot: %+v", ms)
			}
		})
	}
}

func TestPhase3NewMountStateAllowsAbsentSecretOrKey(t *testing.T) {
	t.Run("absent secret", func(t *testing.T) {
		client, _ := newPhase3K8sClient()
		ms, err := NewMountState(client)
		if err != nil {
			t.Fatalf("NewMountState on absent Secret: %v", err)
		}
		if len(ms.GetAllMounts()) != 0 {
			t.Fatalf("mounts = %+v, want empty", ms.GetAllMounts())
		}
	})

	t.Run("secret without mounts key", func(t *testing.T) {
		client, _ := newPhase3K8sClient()
		if err := client.CreateOrUpdateSecret(context.Background(), map[string]string{
			"other-key": "value",
		}); err != nil {
			t.Fatal(err)
		}
		ms, err := NewMountState(client)
		if err != nil {
			t.Fatalf("NewMountState without mounts key: %v", err)
		}
		if len(ms.GetAllMounts()) != 0 {
			t.Fatalf("mounts = %+v, want empty", ms.GetAllMounts())
		}
	})
}

func TestPhase3DecodeMountStateRejectsInvalidSnapshots(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"empty mount path", `{"mounts":[{"cluster-id":"c1"}]}`},
		{"missing cluster id", `{"mounts":[{"mnt-path":"/mnt/a"}]}`},
		{"duplicate volume", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":2,"volumes":["vol-a","vol-a"]}]}`},
		{"duplicate stage volume", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":0,"volumes":[],"staged-volumes":["vol-a","vol-a"]}]}`},
		{"negative ref count", `{"mounts":[{"mnt-path":"/mnt/a","cluster-id":"c1","ref-count":-1,"volumes":[]}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeMountState(tc.data); err == nil {
				t.Fatal("decodeMountState accepted invalid snapshot")
			}
		})
	}
}

func TestPhase3UpdateSecretDataRetriesConflict(t *testing.T) {
	client, clientset := newPhase3K8sClient()
	if err := client.CreateOrUpdateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: "old",
	}); err != nil {
		t.Fatal(err)
	}
	var updates atomic.Int32
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		if updates.Add(1) == 1 {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: "", Resource: "secrets"},
				client.secretName,
				errors.New("resource version changed"),
			)
		}
		return false, nil, nil
	})

	if err := client.UpdateSecretData(context.Background(), SecretDataKeyMounts, "new"); err != nil {
		t.Fatalf("UpdateSecretData after conflict: %v", err)
	}
	if got := updates.Load(); got != 2 {
		t.Fatalf("update attempts = %d, want 2 (conflict then success)", got)
	}
	raw, err := client.GetSecretData(context.Background(), SecretDataKeyMounts)
	if err != nil {
		t.Fatal(err)
	}
	if raw != "new" {
		t.Fatalf("persisted data = %q, want new", raw)
	}
}

func TestPhase3UpdateSecretDataGivesUpAfterRepeatedConflict(t *testing.T) {
	client, clientset := newPhase3K8sClient()
	if err := client.CreateOrUpdateSecret(context.Background(), map[string]string{
		SecretDataKeyMounts: "old",
	}); err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	clientset.PrependReactor("update", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		attempts.Add(1)
		return true, nil, apierrors.NewConflict(
			schema.GroupResource{Group: "", Resource: "secrets"},
			client.secretName,
			errors.New("resource version changed"),
		)
	})

	if err := client.UpdateSecretData(context.Background(), SecretDataKeyMounts, "new"); err == nil {
		t.Fatal("UpdateSecretData succeeded despite persistent conflicts")
	}
	if attempts.Load() < 2 {
		t.Fatalf("update attempts = %d, want retries before giving up", attempts.Load())
	}

	// Ensure no stale secret mutation leaked in after the failed update.
	secret, err := client.GetSecret(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if string(secret.Data[SecretDataKeyMounts]) != "old" {
		t.Fatalf("secret data changed after failed update: %q", secret.Data[SecretDataKeyMounts])
	}
}
