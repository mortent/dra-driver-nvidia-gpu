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
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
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

func countSliceWrites(client *fake.Clientset) *atomic.Int32 {
	var writes atomic.Int32
	client.PrependReactor("*", "resourceslices", func(action k8stesting.Action) (bool, runtime.Object, error) {
		switch action.GetVerb() {
		case "create", "update", "delete":
			writes.Add(1)
		}
		return false, nil, nil
	})
	return &writes
}

func newCliqueNode(name, clique string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{gpuCliqueNodeLabelKey: clique},
		},
	}
}

func newTestDomainSliceManager(client *fake.Clientset, syncDelay time.Duration) *DomainSliceManager {
	mgr := NewDomainSliceManager(&ManagerConfig{
		driverName: DriverName,
		clientsets: flags.ClientSets{Core: client},
	})
	mgr.syncDelay = &syncDelay
	return mgr
}

func waitForPools(t *testing.T, ctx context.Context, client *fake.Clientset, wantPools map[string]string) map[string]*resourceapi.ResourceSlice {
	t.Helper()
	var got map[string]*resourceapi.ResourceSlice
	require.Eventually(t, func() bool {
		list, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		if err != nil || len(list.Items) != len(wantPools) {
			return false
		}
		byPool := make(map[string]*resourceapi.ResourceSlice, len(list.Items))
		for i := range list.Items {
			slice := &list.Items[i]
			if _, ok := wantPools[slice.Spec.Pool.Name]; !ok {
				return false
			}
			byPool[slice.Spec.Pool.Name] = slice
		}
		if len(byPool) != len(wantPools) {
			return false
		}
		got = byPool
		return true
	}, 2*time.Second, 10*time.Millisecond)
	return got
}

func assertDomainSlice(t *testing.T, slice *resourceapi.ResourceSlice, wantPool, wantClique string) {
	t.Helper()
	require.Equal(t, DriverName, slice.Spec.Driver)
	require.Nil(t, slice.Spec.NodeName)
	require.Equal(t, wantPool, slice.Spec.Pool.Name)
	require.Equal(t, &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{
				MatchExpressions: []corev1.NodeSelectorRequirement{
					{
						Key:      gpuCliqueNodeLabelKey,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{wantClique},
					},
				},
			},
		},
	}, slice.Spec.NodeSelector)
	require.Len(t, slice.Spec.Devices, 1)
	dev := slice.Spec.Devices[0]
	require.Equal(t, imex.DomainDeviceName, dev.Name)
	require.Equal(t, ptr.To(true), dev.AllowMultipleAllocations)
	require.Empty(t, dev.Capacity)
	require.Empty(t, dev.BindingConditions)
	require.Empty(t, dev.BindingFailureConditions)
	require.Equal(t, map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
		"type":                      {StringValue: ptr.To(domainDeviceType)},
		imex.ChannelCliqueAttribute: {StringValue: ptr.To(wantClique)},
	}, dev.Attributes)
}

func TestDomainPoolName(t *testing.T) {
	tests := map[string]struct {
		clique string
		want   string
	}{
		"standard NVML uuid.clique kept verbatim": {
			clique: "9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766",
			want:   "nvlink-domain-9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766",
		},
		"uppercase and underscore hashed": {
			clique: "Cluster_A.Clique_1",
			want:   "nvlink-domain-3b4b785f0f8de338",
		},
		"overlong value hashed under 253 chars": {
			clique: strings.Repeat("a", 260),
			want:   "nvlink-domain-861aee7b9328a1d8",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got := domainPoolName(tc.clique)
			require.Equal(t, tc.want, got)
			require.Empty(t, validation.IsDNS1123Subdomain(got), "pool name %q must be a valid DNS-1123 subdomain", got)
		})
	}
}

func TestDomainSliceManager(t *testing.T) {
	const (
		cliqueA = "9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766"
		cliqueB = "Cluster_B.200"
	)

	tests := []struct {
		name         string
		initialNodes []*corev1.Node
		initialPools map[string]string
		mutate       func(t *testing.T, ctx context.Context, client *fake.Clientset, mgr *DomainSliceManager)
		wantPools    map[string]string
		wantNoWrites bool
	}{
		{
			name:         "unrelated node annotation update causes no slice writes",
			initialNodes: []*corev1.Node{newCliqueNode("node-a1", cliqueA)},
			initialPools: map[string]string{domainPoolName(cliqueA): cliqueA},
			mutate: func(t *testing.T, ctx context.Context, client *fake.Clientset, mgr *DomainSliceManager) {
				updated := newCliqueNode("node-a1", cliqueA)
				updated.Annotations = map[string]string{"heartbeat": "1"}
				_, err := client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.Eventually(t, func() bool {
					obj, exists, err := mgr.nodeInformer.GetStore().GetByKey("node-a1")
					n, ok := obj.(*corev1.Node)
					return err == nil && exists && ok && n.Annotations["heartbeat"] == "1"
				}, 2*time.Second, 5*time.Millisecond)
			},
			wantPools:    map[string]string{domainPoolName(cliqueA): cliqueA},
			wantNoWrites: true,
		},
		{
			name:         "adding second node in same clique causes no slice writes",
			initialNodes: []*corev1.Node{newCliqueNode("node-a1", cliqueA)},
			initialPools: map[string]string{domainPoolName(cliqueA): cliqueA},
			mutate: func(t *testing.T, ctx context.Context, client *fake.Clientset, mgr *DomainSliceManager) {
				_, err := client.CoreV1().Nodes().Create(ctx, newCliqueNode("node-a2", cliqueA), metav1.CreateOptions{})
				require.NoError(t, err)
				require.Eventually(t, func() bool {
					_, exists, err := mgr.nodeInformer.GetStore().GetByKey("node-a2")
					return err == nil && exists
				}, 2*time.Second, 5*time.Millisecond)
			},
			wantPools:    map[string]string{domainPoolName(cliqueA): cliqueA},
			wantNoWrites: true,
		},
		{
			name:         "moving node to non-DNS clique creates hashed pool preserving raw clique",
			initialNodes: []*corev1.Node{newCliqueNode("node-a1", cliqueA), newCliqueNode("node-a2", cliqueA)},
			initialPools: map[string]string{domainPoolName(cliqueA): cliqueA},
			mutate: func(t *testing.T, ctx context.Context, client *fake.Clientset, _ *DomainSliceManager) {
				_, err := client.CoreV1().Nodes().Update(ctx, newCliqueNode("node-a2", cliqueB), metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantPools: map[string]string{
				domainPoolName(cliqueA): cliqueA,
				domainPoolName(cliqueB): cliqueB,
			},
		},
		{
			name:         "removing clique label from last node deletes pool",
			initialNodes: []*corev1.Node{newCliqueNode("node-a1", cliqueA), newCliqueNode("node-b1", cliqueB)},
			initialPools: map[string]string{
				domainPoolName(cliqueA): cliqueA,
				domainPoolName(cliqueB): cliqueB,
			},
			mutate: func(t *testing.T, ctx context.Context, client *fake.Clientset, _ *DomainSliceManager) {
				unlabeled := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b1"}}
				_, err := client.CoreV1().Nodes().Update(ctx, unlabeled, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantPools: map[string]string{domainPoolName(cliqueA): cliqueA},
		},
		{
			name:         "deleting last node in clique deletes pool",
			initialNodes: []*corev1.Node{newCliqueNode("node-a1", cliqueA), newCliqueNode("node-b1", cliqueB)},
			initialPools: map[string]string{
				domainPoolName(cliqueA): cliqueA,
				domainPoolName(cliqueB): cliqueB,
			},
			mutate: func(t *testing.T, ctx context.Context, client *fake.Clientset, _ *DomainSliceManager) {
				require.NoError(t, client.CoreV1().Nodes().Delete(ctx, "node-b1", metav1.DeleteOptions{}))
			},
			wantPools: map[string]string{domainPoolName(cliqueA): cliqueA},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			objs := make([]runtime.Object, len(tc.initialNodes))
			for i, n := range tc.initialNodes {
				objs[i] = n
			}
			client := fake.NewClientset(objs...)
			addGenerateNameReactor(client)
			writes := countSliceWrites(client)

			ctx := t.Context()
			mgr := newTestDomainSliceManager(client, 5*time.Millisecond)
			require.NoError(t, mgr.Start(ctx))
			defer func() {
				require.NoError(t, mgr.Stop())
			}()

			before := waitForPools(t, ctx, client, tc.initialPools)
			writesBefore := writes.Load()

			tc.mutate(t, ctx, client, mgr)

			if tc.wantNoWrites {
				require.Never(t, func() bool {
					return writes.Load() > writesBefore
				}, 50*time.Millisecond, 5*time.Millisecond, "unchanged clique set must not write ResourceSlices")
			}

			after := waitForPools(t, ctx, client, tc.wantPools)
			for pool, clique := range tc.wantPools {
				assertDomainSlice(t, after[pool], pool, clique)
				if tc.wantNoWrites {
					require.Equal(t, before[pool].Name, after[pool].Name)
					require.Equal(t, before[pool].Spec.Pool.Generation, after[pool].Spec.Pool.Generation)
				}
			}
		})
	}
}

func TestDomainSliceManagerRestart(t *testing.T) {
	const cliqueA = "9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766"
	poolA := domainPoolName(cliqueA)
	wantPools := map[string]string{poolA: cliqueA}

	client := fake.NewClientset(newCliqueNode("node-1", cliqueA))
	addGenerateNameReactor(client)
	ctx := t.Context()

	mgr1 := newTestDomainSliceManager(client, time.Millisecond)
	require.NoError(t, mgr1.Start(ctx))
	before := waitForPools(t, ctx, client, wantPools)
	originalName := before[poolA].Name
	require.NoError(t, mgr1.Stop())

	writes := countSliceWrites(client)

	mgr2 := newTestDomainSliceManager(client, time.Millisecond)
	require.NoError(t, mgr2.Start(ctx))
	defer func() {
		require.NoError(t, mgr2.Stop())
	}()

	require.Never(t, func() bool {
		return writes.Load() > 0
	}, 100*time.Millisecond, 5*time.Millisecond, "pre-seeded restart must not create, update, or delete existing ResourceSlices")

	after := waitForPools(t, ctx, client, wantPools)
	require.Equal(t, originalName, after[poolA].Name)
	assertDomainSlice(t, after[poolA], poolA, cliqueA)
}
