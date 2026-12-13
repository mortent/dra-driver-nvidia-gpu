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
	resourcev1 "k8s.io/api/resource/v1"

	"sigs.k8s.io/dra-driver-nvidia-gpu/internal/resourceclaimutils"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

const (
	ComputeDomainChannelType = "channel"
	ComputeDomainDaemonType  = "daemon"
	UnknownDeviceType        = "unknown"
)

func ResourceClaimToString(rc *resourcev1.ResourceClaim) string {
	return resourceclaimutils.ToString(rc)
}

// deviceRequestKey returns the overlap-detection key for a non-admin device
// allocation result. Shared multi-allocatable devices ("domain" and "channel")
// include ShareID when present so distinct shares of the same device do not
// collide across concurrent claims on a node.
func deviceRequestKey(r resourcev1.DeviceRequestAllocationResult) string {
	if (r.Device == imex.DomainDeviceName || r.Device == imex.ChannelDeviceName) && r.ShareID != nil && *r.ShareID != "" {
		return r.Device + "/" + string(*r.ShareID)
	}
	return r.Device
}
