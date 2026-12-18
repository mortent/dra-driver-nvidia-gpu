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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestCheckClaimModeAPIResources(t *testing.T) {
	tests := map[string]struct {
		resources []string
		wantErr   string
	}{
		"both resourceclaims and resourceslices served": {
			resources: []string{"resourceclaims", "resourceslices"},
		},
		"missing resourceslices fails fast": {
			resources: []string{"resourceclaims"},
			wantErr:   "resourceslices",
		},
		"missing resourceclaims fails fast": {
			resources: []string{"resourceslices"},
			wantErr:   "resourceclaims",
		},
		"v1 group not served fails fast": {
			wantErr: "resourceclaims",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			client := fake.NewClientset()
			if tc.resources != nil {
				apiResources := make([]metav1.APIResource, 0, len(tc.resources))
				for _, r := range tc.resources {
					apiResources = append(apiResources, metav1.APIResource{Name: r})
				}
				client.Resources = []*metav1.APIResourceList{
					{
						GroupVersion: resourceapi.SchemeGroupVersion.String(),
						APIResources: apiResources,
					},
				}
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

type stubComponent struct {
	name     string
	startErr error
	stopErr  error
	events   *[]string
}

func (s *stubComponent) Start(_ context.Context) error {
	*s.events = append(*s.events, "start:"+s.name)
	return s.startErr
}

func (s *stubComponent) Stop() error {
	*s.events = append(*s.events, "stop:"+s.name)
	return s.stopErr
}

func TestStartComponents(t *testing.T) {
	errStartB := errors.New("start b failed")
	errStopA := errors.New("stop a failed")
	errStopC := errors.New("stop c failed")

	tests := map[string]struct {
		components      []stubComponent
		wantStartErrs   []error
		wantStopErrs    []error
		wantStartEvents []string
		wantStopEvents  []string
	}{
		"starts in order and stop runs in reverse": {
			components: []stubComponent{
				{name: "a"},
				{name: "b"},
				{name: "c"},
			},
			wantStartEvents: []string{"start:a", "start:b", "start:c"},
			wantStopEvents:  []string{"stop:c", "stop:b", "stop:a"},
		},
		"start error unwinds only started components": {
			components: []stubComponent{
				{name: "a"},
				{name: "b", startErr: errStartB},
				{name: "c"},
			},
			wantStartErrs:   []error{errStartB},
			wantStartEvents: []string{"start:a", "start:b", "stop:a"},
		},
		"stop errors are joined without skipping remaining stops": {
			components: []stubComponent{
				{name: "a", stopErr: errStopA},
				{name: "b"},
				{name: "c", stopErr: errStopC},
			},
			wantStopErrs:    []error{errStopC, errStopA},
			wantStartEvents: []string{"start:a", "start:b", "start:c"},
			wantStopEvents:  []string{"stop:c", "stop:b", "stop:a"},
		},
		"start and rollback stop errors are both preserved": {
			components: []stubComponent{
				{name: "a", stopErr: errStopA},
				{name: "b", startErr: errStartB},
				{name: "c"},
			},
			wantStartErrs:   []error{errStartB, errStopA},
			wantStartEvents: []string{"start:a", "start:b", "stop:a"},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var events []string
			components := make([]controllerComponent, 0, len(tc.components))
			for _, stub := range tc.components {
				stub.events = &events
				components = append(components, controllerComponent{
					name: stub.name,
					mgr:  &stub,
				})
			}

			stop, err := startComponents(t.Context(), components)
			require.Equal(t, tc.wantStartEvents, events)

			if len(tc.wantStartErrs) > 0 {
				require.Nil(t, stop)
				for _, wantErr := range tc.wantStartErrs {
					require.ErrorIs(t, err, wantErr)
				}
				return
			}
			require.NoError(t, err)
			require.NotNil(t, stop)

			events = nil
			err = stop()
			require.Equal(t, tc.wantStopEvents, events)
			if len(tc.wantStopErrs) == 0 {
				require.NoError(t, err)
				return
			}
			for _, wantErr := range tc.wantStopErrs {
				require.ErrorIs(t, err, wantErr)
			}
		})
	}
}
