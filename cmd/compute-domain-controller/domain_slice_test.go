/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/flags"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

// addGenerateNameReactor emulates apiserver GenerateName assignment for
// client-go fake clientsets, which otherwise leave Name empty on Create.
func addGenerateNameReactor(client *fake.Clientset) {
	var seq atomic.Int64
	client.PrependReactor("create", "resourceslices", func(action k8stesting.Action) (bool, runtime.Object, error) {
		createAction, ok := action.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		metaObj, ok := createAction.GetObject().(metav1.Object)
		if !ok {
			return false, nil, nil
		}
		if metaObj.GetName() == "" && metaObj.GetGenerateName() != "" {
			metaObj.SetName(fmt.Sprintf("%s%04d", metaObj.GetGenerateName(), seq.Add(1)))
		}
		return false, nil, nil
	})
}

func TestDomainPoolName(t *testing.T) {
	tests := map[string]struct {
		clique    string
		wantExact string
	}{
		"standard NVML uuid.clique kept verbatim": {
			clique:    "9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766",
			wantExact: "nvlink-domain-9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766",
		},
		"uppercase and underscore sanitized with hash": {
			clique: "Cluster_A.Clique_1",
		},
		"empty or punctuation-only falls back safely": {
			clique: "___",
		},
		"overlong value truncated under 253 chars": {
			clique: strings.Repeat("a", 260),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got := domainPoolName(tc.clique)
			require.True(t, strings.HasPrefix(got, imex.DomainPoolPrefix))
			require.Empty(t, validation.IsDNS1123Subdomain(got), "pool name %q must be a valid DNS-1123 subdomain", got)
			if tc.wantExact != "" {
				require.Equal(t, tc.wantExact, got)
			}
		})
	}

	// Distinct non-DNS inputs that normalize to identical characters must not
	// collide because of the deterministic hash suffix.
	a := domainPoolName("Rack_A")
	b := domainPoolName("rack-a")
	c := domainPoolName("Rack-A")
	require.NotEqual(t, a, b)
	require.NotEqual(t, a, c)
	require.NotEqual(t, b, c)
	require.Equal(t, a, domainPoolName("Rack_A"))
}

func TestDomainSliceManagerPreSeededRestartNoDelete(t *testing.T) {
	const clique = "9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766"
	poolName := domainPoolName(clique)

	existingNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-1",
			Labels: map[string]string{gpuCliqueNodeLabelKey: clique},
		},
	}

	client := fake.NewClientset(existingNode)
	addGenerateNameReactor(client)

	ctx := t.Context()
	syncDelay := time.Millisecond

	// First controller instance creates the cluster-scoped ResourceSlice.
	mgr1 := NewDomainSliceManager(&ManagerConfig{
		driverName: DriverName,
		clientsets: flags.ClientSets{Core: client},
	})
	mgr1.syncDelay = &syncDelay
	require.NoError(t, mgr1.Start(ctx))
	require.Eventually(t, func() bool {
		list, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		return err == nil && len(list.Items) == 1
	}, 2*time.Second, 10*time.Millisecond)
	beforeSlices, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	originalName := beforeSlices.Items[0].Name
	require.NoError(t, mgr1.Stop())

	// Simulate controller restart: track any delete or create on ResourceSlices.
	var deleteCount, createCount atomic.Int32
	client.PrependReactor("delete", "resourceslices", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		deleteCount.Add(1)
		return false, nil, nil
	})
	client.PrependReactor("create", "resourceslices", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		createCount.Add(1)
		return false, nil, nil
	})

	mgr2 := NewDomainSliceManager(&ManagerConfig{
		driverName: DriverName,
		clientsets: flags.ClientSets{Core: client},
	})
	mgr2.syncDelay = &syncDelay
	require.NoError(t, mgr2.Start(ctx))
	defer func() {
		require.NoError(t, mgr2.Stop())
	}()

	// Wait well past SyncDelay=1ms to verify pre-seeded Options.Resources
	// prevents deleting or recreating the existing slice on startup.
	require.Never(t, func() bool {
		return deleteCount.Load() > 0 || createCount.Load() > 0
	}, 100*time.Millisecond, 5*time.Millisecond, "existing ResourceSlice must not be deleted or recreated on controller restart")

	afterSlices, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, afterSlices.Items, 1)
	require.Equal(t, originalName, afterSlices.Items[0].Name)
	require.Equal(t, poolName, afterSlices.Items[0].Spec.Pool.Name)
	require.Nil(t, afterSlices.Items[0].Spec.NodeName)
}

func TestDomainSliceManagerLifecycleAndStability(t *testing.T) {
	const (
		cliqueA = "cluster-a.100"
		cliqueB = "Cluster_B.200"
	)

	nodeA1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-a1",
			Labels: map[string]string{gpuCliqueNodeLabelKey: cliqueA},
		},
	}

	client := fake.NewClientset(nodeA1)
	addGenerateNameReactor(client)
	var updateCount atomic.Int32
	client.PrependReactor("update", "resourceslices", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		updateCount.Add(1)
		return false, nil, nil
	})

	mgr := NewDomainSliceManager(&ManagerConfig{
		driverName: DriverName,
		clientsets: flags.ClientSets{Core: client},
	})
	syncDelay := 5 * time.Millisecond
	mgr.syncDelay = &syncDelay

	ctx := t.Context()
	require.NoError(t, mgr.Start(ctx))
	defer func() {
		require.NoError(t, mgr.Stop())
	}()

	// Verify initial slice for cliqueA is created with expected device schema.
	require.Eventually(t, func() bool {
		list, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		return err == nil && len(list.Items) == 1
	}, 2*time.Second, 10*time.Millisecond)

	list, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	sliceA := list.Items[0]
	require.Equal(t, DriverName, sliceA.Spec.Driver)
	require.Nil(t, sliceA.Spec.NodeName)
	require.Equal(t, domainPoolName(cliqueA), sliceA.Spec.Pool.Name)
	require.NotNil(t, sliceA.Spec.NodeSelector)
	require.Len(t, sliceA.Spec.Devices, 1)
	dev := sliceA.Spec.Devices[0]
	require.Equal(t, imex.DomainDeviceName, dev.Name)
	require.Equal(t, ptr.To(true), dev.AllowMultipleAllocations)
	require.Empty(t, dev.Capacity)
	require.Empty(t, dev.BindingConditions)
	require.Empty(t, dev.BindingFailureConditions)
	require.Equal(t, imex.DomainDeviceType, *dev.Attributes["type"].StringValue)
	require.Equal(t, cliqueA, *dev.Attributes[imex.ChannelCliqueAttribute].StringValue)
	_, hasNodeCount := dev.Attributes["nodeCount"]
	require.False(t, hasNodeCount)

	// Unrelated node update (same clique label) must be short-circuited in
	// UpdateFunc before syncPools or sliceController.Update is called.
	syncsBefore := mgr.syncCalls.Load()
	updatesBefore := mgr.updateCalls.Load()
	apiUpdatesBefore := updateCount.Load()
	nodeA1Updated := nodeA1.DeepCopy()
	nodeA1Updated.Annotations = map[string]string{"heartbeat": "1"}
	_, err = client.CoreV1().Nodes().Update(ctx, nodeA1Updated, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		obj, exists, getErr := mgr.nodeInformer.GetStore().GetByKey(nodeA1.Name)
		if getErr != nil || !exists {
			return false
		}
		n, ok := obj.(*corev1.Node)
		return ok && n.Annotations["heartbeat"] == "1"
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, syncsBefore, mgr.syncCalls.Load(), "unrelated node update must short-circuit before syncPools")
	require.Equal(t, updatesBefore, mgr.updateCalls.Load(), "unrelated node update must not invoke sliceController.Update")
	require.Equal(t, apiUpdatesBefore, updateCount.Load(), "unrelated node update must not update ResourceSlice")

	// Adding a second node in cliqueA runs syncPools but maps.Equal suppresses
	// sliceController.Update because the clique set is unchanged.
	nodeA2 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-a2",
			Labels: map[string]string{gpuCliqueNodeLabelKey: cliqueA},
		},
	}
	_, err = client.CoreV1().Nodes().Create(ctx, nodeA2, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, exists, getErr := mgr.nodeInformer.GetStore().GetByKey(nodeA2.Name)
		return getErr == nil && exists && mgr.syncCalls.Load() > syncsBefore
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, syncsBefore+1, mgr.syncCalls.Load(), "only nodeA2 AddFunc must increment syncCalls")
	require.Equal(t, updatesBefore, mgr.updateCalls.Load(), "unchanged clique set must suppress sliceController.Update")
	list, err = client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 1)

	// Moving nodeA2 into cliqueB creates a second sanitized pool preserving raw cliqueB.
	nodeA2Moved := nodeA2.DeepCopy()
	nodeA2Moved.Labels[gpuCliqueNodeLabelKey] = cliqueB
	_, err = client.CoreV1().Nodes().Update(ctx, nodeA2Moved, metav1.UpdateOptions{})
	require.NoError(t, err)

	poolB := domainPoolName(cliqueB)
	require.Eventually(t, func() bool {
		list, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		if err != nil || len(list.Items) != 2 {
			return false
		}
		for _, s := range list.Items {
			if s.Spec.Pool.Name == poolB {
				return *s.Spec.Devices[0].Attributes[imex.ChannelCliqueAttribute].StringValue == cliqueB &&
					s.Spec.NodeSelector.NodeSelectorTerms[0].MatchExpressions[0].Values[0] == cliqueB
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)

	// Deleting nodeA2 removes cliqueB's ResourceSlice while keeping cliqueA.
	require.NoError(t, client.CoreV1().Nodes().Delete(ctx, nodeA2.Name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		list, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		return err == nil && len(list.Items) == 1 && list.Items[0].Spec.Pool.Name == domainPoolName(cliqueA)
	}, 2*time.Second, 10*time.Millisecond)
}
