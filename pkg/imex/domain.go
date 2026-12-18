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
	"fmt"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// DomainDeviceName is the single device published in each cluster-scoped
	// per-clique ResourceSlice in compute-domain claim mode.
	DomainDeviceName = "domain"
)

// ValidateDomainClaimAllocation checks that a ResourceClaim allocation for a
// cluster-scoped "domain" device satisfies the claim-mode contract enforced by
// both the controller and the kubelet plugin:
//   - no opaque device configurations targeting driverName,
//   - no non-"domain" devices of driverName mixed into the same claim, and
//   - exactly one "domain" device allocation result for driverName.
//
// Results and configs belonging to other drivers (multi-driver claims) are
// ignored. On success it returns the single matching allocation result.
func ValidateDomainClaimAllocation(driverName string, alloc *resourceapi.AllocationResult) (*resourceapi.DeviceRequestAllocationResult, error) {
	if alloc == nil {
		return nil, fmt.Errorf("claim has no allocation")
	}

	for _, c := range alloc.Devices.Config {
		if c.Opaque != nil && c.Opaque.Driver == driverName {
			return nil, fmt.Errorf("opaque device configurations are not supported for %q claims", DomainDeviceName)
		}
	}

	var matched *resourceapi.DeviceRequestAllocationResult
	var domainCount int
	for i := range alloc.Devices.Results {
		r := &alloc.Devices.Results[i]
		if r.Driver != driverName {
			continue
		}
		if r.Device != DomainDeviceName {
			return nil, fmt.Errorf("cannot combine %q with %q in the same ResourceClaim", DomainDeviceName, r.Device)
		}
		domainCount++
		if matched == nil {
			matched = r
		}
	}
	if domainCount != 1 {
		return nil, fmt.Errorf("expected exactly 1 %q device request per ResourceClaim, got %d", DomainDeviceName, domainCount)
	}
	return matched, nil
}

// DecodeDomainChannelAllocation strictly decodes a domain claim's channel
// allocation from device status data. Unlike DecodeChannelAllocation, it
// requires a channel in [1, MaxChannels) (forbidding legacy shared channel 0
// and omitted channel fields) and a non-empty IMEXDomain.
func DecodeDomainChannelAllocation(data *runtime.RawExtension) (*ChannelAllocation, error) {
	a, err := DecodeChannelAllocation(data)
	if err != nil || a == nil {
		return nil, err
	}
	if a.Channel < 1 {
		return nil, fmt.Errorf("domain channel %d out of range [1, %d)", a.Channel, MaxChannels)
	}
	if a.IMEXDomain == "" {
		return nil, fmt.Errorf("domain channel allocation is missing required imexDomain field")
	}
	return a, nil
}
