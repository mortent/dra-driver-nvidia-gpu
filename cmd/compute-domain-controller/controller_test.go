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
	"testing"

	"github.com/stretchr/testify/require"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"

	nvapi "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/featuregates"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/flags"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
	nvfake "sigs.k8s.io/dra-driver-nvidia-gpu/pkg/nvidia.com/clientset/versioned/fake"
)

func restoreControllerTestGates(t *testing.T) {
	t.Helper()
	snapshot := featuregates.ToMap()
	t.Cleanup(func() {
		require.NoError(t, featuregates.FeatureGates().SetFromMap(snapshot))
	})
}

func TestCheckClaimModeAPIResources(t *testing.T) {
	tests := map[string]struct {
		resources []metav1.APIResource
		wantErr   string
	}{
		"both resourceclaims and resourceslices served": {
			resources: []metav1.APIResource{
				{Name: "resourceclaims"},
				{Name: "resourceslices"},
			},
		},
		"missing resourceslices fails fast": {
			resources: []metav1.APIResource{
				{Name: "resourceclaims"},
			},
			wantErr: "resourceslices",
		},
		"missing resourceclaims fails fast": {
			resources: []metav1.APIResource{
				{Name: "resourceslices"},
			},
			wantErr: "resourceclaims",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			restoreControllerTestGates(t)
			require.NoError(t, featuregates.FeatureGates().SetFromMap(map[string]bool{
				string(featuregates.ComputeDomainChannelReservations): true,
			}))

			client := fake.NewClientset()
			disc, ok := client.Discovery().(*fakediscovery.FakeDiscovery)
			require.True(t, ok)
			disc.Resources = []*metav1.APIResourceList{
				{
					GroupVersion: resourceapi.SchemeGroupVersion.String(),
					APIResources: tc.resources,
				},
			}

			err := checkClaimModeAPIResources(client)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestStartupLeftoverWarningsDoNotError(t *testing.T) {
	ctx := t.Context()

	nvClient := nvfake.NewSimpleClientset(&nvapi.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "legacy-cd"},
	})
	coreClient := fake.NewClientset(&resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "0-compute-domain.nvidia.com-leftover"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver: DriverName,
			Pool:   resourceapi.ResourcePool{Name: imex.DomainPoolPrefix + "cluster-a.1"},
		},
	})

	cfg := &ManagerConfig{
		driverName: DriverName,
		clientsets: flags.ClientSets{
			Core:   coreClient,
			Nvidia: nvClient,
		},
	}

	// Both warning helpers must execute cleanly without mutating objects.
	warnLeftoverComputeDomains(ctx, cfg)
	warnLeftoverDomainSlices(ctx, cfg)

	cds, err := nvClient.ResourceV1beta1().ComputeDomains(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, cds.Items, 1)

	slices, err := coreClient.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, slices.Items, 1)
}
