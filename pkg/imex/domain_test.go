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

package imex

import (
	"testing"

	"github.com/stretchr/testify/require"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestDecodeDomainChannelAllocation(t *testing.T) {
	tests := map[string]struct {
		data    *runtime.RawExtension
		want    *ChannelAllocation
		wantErr string
	}{
		"nil data": {
			data: nil,
			want: nil,
		},
		"empty raw data": {
			data: &runtime.RawExtension{},
			want: nil,
		},
		"valid allocation": {
			data: &runtime.RawExtension{Raw: []byte(`{"channel":5,"imexDomain":"cluster-a.100"}`)},
			want: &ChannelAllocation{Channel: 5, IMEXDomain: "cluster-a.100"},
		},
		"upper bound channel": {
			data: &runtime.RawExtension{Raw: []byte(`{"channel":2047,"imexDomain":"cluster-a.100"}`)},
			want: &ChannelAllocation{Channel: 2047, IMEXDomain: "cluster-a.100"},
		},
		"missing channel field rejected": {
			data:    &runtime.RawExtension{Raw: []byte(`{"imexDomain":"cluster-a.100"}`)},
			wantErr: "out of range [1, 2048)",
		},
		"channel zero rejected": {
			data:    &runtime.RawExtension{Raw: []byte(`{"channel":0,"imexDomain":"cluster-a.100"}`)},
			wantErr: "out of range [1, 2048)",
		},
		"negative channel rejected": {
			data:    &runtime.RawExtension{Raw: []byte(`{"channel":-1,"imexDomain":"cluster-a.100"}`)},
			wantErr: "out of range [0, 2048)",
		},
		"channel at max rejected": {
			data:    &runtime.RawExtension{Raw: []byte(`{"channel":2048,"imexDomain":"cluster-a.100"}`)},
			wantErr: "out of range [0, 2048)",
		},
		"missing imexDomain rejected": {
			data:    &runtime.RawExtension{Raw: []byte(`{"channel":3}`)},
			wantErr: "missing required imexDomain",
		},
		"invalid json rejected": {
			data:    &runtime.RawExtension{Raw: []byte(`{not-json`)},
			wantErr: "error decoding channel allocation",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := DecodeDomainChannelAllocation(tc.data)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestValidateDomainClaimAllocation(t *testing.T) {
	const driver = "compute-domain.nvidia.com"
	domainRes := func(req string) resourceapi.DeviceRequestAllocationResult {
		return resourceapi.DeviceRequestAllocationResult{
			Request: req,
			Driver:  driver,
			Pool:    "nvlink-domain-clique-a",
			Device:  DomainDeviceName,
		}
	}

	tests := map[string]struct {
		alloc   *resourceapi.AllocationResult
		wantReq string
		wantErr string
	}{
		"valid single domain request": {
			alloc: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{domainRes("domain")},
				},
			},
			wantReq: "domain",
		},
		"valid multi-driver claim ignores other driver results and configs": {
			alloc: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-1", Device: "gpu-0"},
						domainRes("domain"),
					},
					Config: []resourceapi.DeviceAllocationConfiguration{
						{
							Source: resourceapi.AllocationConfigSourceClaim,
							DeviceConfiguration: resourceapi.DeviceConfiguration{
								Opaque: &resourceapi.OpaqueDeviceConfiguration{Driver: "gpu.nvidia.com"},
							},
						},
					},
				},
			},
			wantReq: "domain",
		},
		"nil allocation rejected": {
			alloc:   nil,
			wantErr: "claim has no allocation",
		},
		"opaque config targeting driver rejected": {
			alloc: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{domainRes("domain")},
					Config: []resourceapi.DeviceAllocationConfiguration{
						{
							Source: resourceapi.AllocationConfigSourceClaim,
							DeviceConfiguration: resourceapi.DeviceConfiguration{
								Opaque: &resourceapi.OpaqueDeviceConfiguration{Driver: driver},
							},
						},
					},
				},
			},
			wantErr: `opaque device configurations are not supported for "domain" claims`,
		},
		"mixed domain and non-domain devices of same driver rejected": {
			alloc: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						domainRes("domain"),
						{Request: "daemon", Driver: driver, Pool: "node-1", Device: "daemon-0"},
					},
				},
			},
			wantErr: `cannot combine "domain" with "daemon-0"`,
		},
		"zero domain requests rejected": {
			alloc: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-1", Device: "gpu-0"},
					},
				},
			},
			wantErr: `expected exactly 1 "domain" device request per ResourceClaim, got 0`,
		},
		"multiple domain requests rejected": {
			alloc: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						domainRes("domain-1"),
						domainRes("domain-2"),
					},
				},
			},
			wantErr: `expected exactly 1 "domain" device request per ResourceClaim, got 2`,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := ValidateDomainClaimAllocation(driver, tc.alloc)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Equal(t, tc.wantReq, got.Request)
		})
	}
}
