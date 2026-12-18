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

	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// DomainDeviceName is the single device published in each cluster-scoped
	// per-clique ResourceSlice in compute-domain claim mode.
	DomainDeviceName = "domain"
)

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
