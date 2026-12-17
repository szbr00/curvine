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
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog"
)

// K8sClient wraps Kubernetes client for Secret operations
type K8sClient struct {
	clientset  kubernetes.Interface
	namespace  string
	nodeName   string
	secretName string
}

// NewK8sClient creates a new Kubernetes client
func NewK8sClient(namespace, nodeName string) (*K8sClient, error) {
	var config *rest.Config
	var err error

	// Try in-cluster config first
	config, err = rest.InClusterConfig()
	if err != nil {
		// Fallback to kubeconfig file
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			kubeconfig = filepath.Join(os.Getenv("HOME"), ".kube", "config")
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create k8s config: %v", err)
		}
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s clientset: %v", err)
	}

	secretName := fmt.Sprintf("curvine-csi-mount-%s", nodeName)

	client := &K8sClient{
		clientset:  clientset,
		namespace:  namespace,
		nodeName:   nodeName,
		secretName: secretName,
	}

	klog.Infof("Initialized K8s client: namespace=%s, nodeName=%s, secretName=%s", namespace, nodeName, secretName)
	return client, nil
}

// GetSecret retrieves the mount state Secret
func (c *K8sClient) GetSecret(ctx context.Context) (*corev1.Secret, error) {
	secret, err := c.clientset.CoreV1().Secrets(c.namespace).Get(ctx, c.secretName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return secret, nil
}

// CreateOrUpdateSecret creates or updates the mount state Secret
func (c *K8sClient) CreateOrUpdateSecret(ctx context.Context, data map[string]string) error {
	secretData := make(map[string][]byte)
	for k, v := range data {
		secretData[k] = []byte(v)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      c.secretName,
			Namespace: c.namespace,
			Labels: map[string]string{
				"app":                  "curvine-csi",
				"component":            "node",
				"curvine.io/node-name": c.nodeName,
			},
		},
		Data: secretData,
	}

	// Try to get existing secret
	_, err := c.clientset.CoreV1().Secrets(c.namespace).Get(ctx, c.secretName, metav1.GetOptions{})
	if err != nil {
		// Secret doesn't exist, create it
		_, err = c.clientset.CoreV1().Secrets(c.namespace).Create(ctx, secret, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("failed to create secret: %v", err)
		}
		klog.V(5).Infof("Created Secret: %s/%s", c.namespace, c.secretName)
	} else {
		// Secret exists, update it
		_, err = c.clientset.CoreV1().Secrets(c.namespace).Update(ctx, secret, metav1.UpdateOptions{})
		if err != nil {
			return fmt.Errorf("failed to update secret: %v", err)
		}
		klog.V(5).Infof("Updated Secret: %s/%s", c.namespace, c.secretName)
	}

	return nil
}

// DeleteSecret deletes the mount state Secret
func (c *K8sClient) DeleteSecret(ctx context.Context) error {
	err := c.clientset.CoreV1().Secrets(c.namespace).Delete(ctx, c.secretName, metav1.DeleteOptions{})
	if err != nil {
		return fmt.Errorf("failed to delete secret: %v", err)
	}
	klog.V(5).Infof("Deleted Secret: %s/%s", c.namespace, c.secretName)
	return nil
}

// GetSecretData retrieves data from Secret
func (c *K8sClient) GetSecretData(ctx context.Context, key string) (string, error) {
	secret, err := c.GetSecret(ctx)
	if err != nil {
		return "", err
	}

	if data, ok := secret.Data[key]; ok {
		return string(data), nil
	}

	return "", fmt.Errorf("key %s not found in secret", key)
}

// UpdateSecretData updates a specific key in Secret. A resource-version
// conflict means another writer changed the Secret between our read and write;
// re-read and retry a bounded number of times before failing.
func (c *K8sClient) UpdateSecretData(ctx context.Context, key, value string) error {
	const maxAttempts = 5
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		klog.Infof("Getting Secret %s/%s (attempt %d/%d)", c.namespace, c.secretName, attempt, maxAttempts)
		secret, err := c.GetSecret(ctx)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to get secret %s/%s: %w", c.namespace, c.secretName, err)
			}
			// Secret doesn't exist, create it with this data.
			klog.Infof("Secret %s/%s not found, creating it", c.namespace, c.secretName)
			if err := c.CreateOrUpdateSecret(ctx, map[string]string{key: value}); err != nil {
				return err
			}
			return nil
		}

		if secret.Data == nil {
			secret.Data = make(map[string][]byte)
		}
		secret.Data[key] = []byte(value)

		klog.Infof("Updating Secret %s/%s (attempt %d/%d)", c.namespace, c.secretName, attempt, maxAttempts)
		_, err = c.clientset.CoreV1().Secrets(c.namespace).Update(ctx, secret, metav1.UpdateOptions{})
		if err == nil {
			klog.Infof("Secret %s/%s updated successfully", c.namespace, c.secretName)
			return nil
		}
		if apierrors.IsConflict(err) && attempt < maxAttempts {
			klog.Warningf("Secret %s/%s update conflict, retrying: %v", c.namespace, c.secretName, err)
			lastErr = err
			continue
		}
		klog.Errorf("Failed to update secret data: %v", err)
		return fmt.Errorf("failed to update secret data after %d attempt(s): %w", attempt, err)
	}
	return fmt.Errorf("failed to update secret data after %d attempt(s): %w", maxAttempts, lastErr)
}

// DecodeBase64Data decodes base64 encoded data from Secret
func DecodeBase64Data(encoded string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(encoded)
}

// EncodeBase64Data encodes data to base64 for Secret storage
func EncodeBase64Data(data []byte) string {
	return base64.StdEncoding.EncodeToString(data)
}

// PVClient wraps Kubernetes client for PersistentVolume operations
type PVClient struct {
	clientset kubernetes.Interface
}

// NewPVClient creates a new PV client
func NewPVClient() (*PVClient, error) {
	var config *rest.Config
	var err error

	// Try in-cluster config first
	config, err = rest.InClusterConfig()
	if err != nil {
		// Fallback to kubeconfig file
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			kubeconfig = filepath.Join(os.Getenv("HOME"), ".kube", "config")
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create k8s config: %v", err)
		}
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s clientset: %v", err)
	}

	client := &PVClient{
		clientset: clientset,
	}

	klog.V(5).Infof("Initialized PV client")
	return client, nil
}

// GetPVByVolumeHandle queries PV by volumeHandle
func (c *PVClient) GetPVByVolumeHandle(ctx context.Context, volumeHandle string) (*corev1.PersistentVolume, error) {
	pvList, err := c.clientset.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list PVs: %v", err)
	}

	for i := range pvList.Items {
		pv := &pvList.Items[i]
		if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == DriverName && pv.Spec.CSI.VolumeHandle == volumeHandle {
			klog.V(5).Infof("Found PV %s with volumeHandle: %s", pv.Name, volumeHandle)
			return pv, nil
		}
	}

	return nil, fmt.Errorf("PV with volumeHandle %s not found", volumeHandle)
}
