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

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	configapi "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

// publishClaimModeResources publishes only the node-local daemon-0 device once
// in compute-domain claim mode, bypassing devicePublisher and per-node channel
// devices.
func (d *driver) publishClaimModeResources(ctx context.Context, config *Config) error {
	resources := claimModeDriverResources(config, d.state.allocatable)
	if err := d.pluginhelper.PublishResources(ctx, resources); err != nil {
		return fmt.Errorf("error publishing claim-mode node resources: %w", err)
	}
	return nil
}

func claimModeDriverResources(config *Config, allocatable AllocatableDevices) resourceslice.DriverResources {
	return resourceslice.DriverResources{
		Pools: map[string]resourceslice.Pool{
			config.flags.nodeName: {
				Slices: computeDomainPublishedSlices(allocatable, config, channelDeviceState{}),
			},
		},
	}
}

func hasDomainDevice(cs *resourceapi.ResourceClaimStatus) bool {
	if cs == nil || cs.Allocation == nil {
		return false
	}
	for _, r := range cs.Allocation.Devices.Results {
		if r.Driver == DriverName && r.Device == imex.DomainDeviceName {
			return true
		}
	}
	return false
}

func domainAllocationResults(cs *resourceapi.ResourceClaimStatus) []*resourceapi.DeviceRequestAllocationResult {
	if cs == nil || cs.Allocation == nil {
		return nil
	}
	var results []*resourceapi.DeviceRequestAllocationResult
	for i := range cs.Allocation.Devices.Results {
		r := &cs.Allocation.Devices.Results[i]
		if r.Driver == DriverName && r.Device == imex.DomainDeviceName {
			results = append(results, r)
		}
	}
	return results
}

func (s *DeviceState) validateDomainClaimPreflight(claim *resourceapi.ResourceClaim) ([]*resourceapi.DeviceRequestAllocationResult, error) {
	if !s.config.imexConfig.ClaimMode() {
		return nil, permanentError{fmt.Errorf("device %q requires compute-domain mode %q", imex.DomainDeviceName, imex.ComputeDomainModeClaim)}
	}
	if claim.Status.Allocation == nil {
		return nil, permanentError{fmt.Errorf("claim %s has no allocation", ResourceClaimToString(claim))}
	}

	// Reject any opaque configs targeting this driver on a domain claim,
	// because domain claims carry zero opaque device configuration.
	configs, err := GetOpaqueDeviceConfigs(configapi.StrictDecoder, DriverName, claim.Status.Allocation.Devices.Config)
	if err != nil {
		return nil, permanentError{fmt.Errorf("error decoding opaque device configs for domain claim: %w", err)}
	}
	if len(configs) > 0 {
		return nil, permanentError{fmt.Errorf("opaque device configurations are not supported for %q claims", imex.DomainDeviceName)}
	}

	// Do not mix domain and non-domain devices of this driver in one claim.
	for _, r := range claim.Status.Allocation.Devices.Results {
		if r.Driver == DriverName && r.Device != imex.DomainDeviceName {
			return nil, permanentError{fmt.Errorf("claim %s cannot combine %q with %q", ResourceClaimToString(claim), imex.DomainDeviceName, r.Device)}
		}
	}

	results := domainAllocationResults(&claim.Status)
	if len(results) != 1 {
		return nil, permanentError{fmt.Errorf("expected exactly 1 %q device request per ResourceClaim, got %d", imex.DomainDeviceName, len(results))}
	}
	return results, nil
}

func (s *DeviceState) prepareDomainClaim(ctx context.Context, checkpoint *Checkpoint, claim *resourceapi.ResourceClaim) ([]kubeletplugin.Device, error) {
	claimUID := string(claim.UID)

	results, err := s.validateDomainClaimPreflight(claim)
	if err != nil {
		return nil, fmt.Errorf("prepare preflight failed: %w", err)
	}

	if err := s.validateNoOverlappingPreparedDevices(checkpoint, claim); err != nil {
		return nil, fmt.Errorf("unable to prepare claim %v: %w", claimUID, err)
	}

	err = s.updateCheckpoint(func(cp *Checkpoint) {
		cp.V2.PreparedClaims[claimUID] = PreparedClaim{
			CheckpointState: ClaimCheckpointStatePrepareStarted,
			Status:          claim.Status,
			Name:            claim.Name,
			Namespace:       claim.Namespace,
		}
	})
	if err != nil {
		return nil, fmt.Errorf("unable to update checkpoint: %w", err)
	}

	preparedDevices, err := s.applyDomainClaim(ctx, claim, results[0])
	if err != nil {
		return nil, fmt.Errorf("prepare domain claim failed: %w", err)
	}

	if err := s.cdi.CreateClaimSpecFile(claimUID, preparedDevices); err != nil {
		return nil, fmt.Errorf("unable to create CDI spec file for claim: %w", err)
	}

	err = s.updateCheckpoint(func(cp *Checkpoint) {
		cp.V2.PreparedClaims[claimUID] = PreparedClaim{
			CheckpointState: ClaimCheckpointStatePrepareCompleted,
			Status:          claim.Status,
			PreparedDevices: preparedDevices,
			Name:            claim.Name,
			Namespace:       claim.Namespace,
		}
	})
	if err != nil {
		return nil, fmt.Errorf("unable to update checkpoint: %w", err)
	}

	return preparedDevices.GetDevices(), nil
}

func (s *DeviceState) applyDomainClaim(ctx context.Context, claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) (PreparedDevices, error) {
	allocation, err := s.assignedDomainChannel(ctx, claim, result)
	if err != nil {
		return nil, err
	}

	cliqueID := s.computeDomainManager.CliqueID()
	if cliqueID == "" {
		return nil, permanentError{fmt.Errorf("node %s has no NVLink clique ID for domain claim %s/%s", s.config.flags.nodeName, claim.Namespace, claim.Name)}
	}
	if allocation.IMEXDomain != cliqueID {
		return nil, permanentError{fmt.Errorf("domain claim %s/%s channel %d was assigned for clique %q, but node %s is in clique %q",
			claim.Namespace, claim.Name, allocation.Channel, allocation.IMEXDomain, s.config.flags.nodeName, cliqueID)}
	}

	if allocation.Channel >= len(s.nvdevlib.nvCapImexChanDevInfos) {
		return nil, permanentError{fmt.Errorf("channel %d out of range (node has %d IMEX channels)", allocation.Channel, len(s.nvdevlib.nvCapImexChanDevInfos))}
	}

	if err := s.assertImexChannelNotAllocated(allocation.Channel); err != nil {
		return nil, fmt.Errorf("allocation failed: %w", err)
	}

	if err := s.computeDomainManager.AssertStaticIMEXDaemonReady(ctx); err != nil {
		return nil, err
	}

	edits := s.computeDomainManager.GetComputeDomainChannelContainerEdits(s.cdi.devRoot, s.nvdevlib.nvCapImexChanDevInfos[allocation.Channel])
	configState := DeviceConfigState{
		Type:           ComputeDomainChannelType,
		ComputeDomain:  string(claim.UID),
		channelID:      allocation.Channel,
		containerEdits: edits,
	}

	var cdiDevices []string
	if d := s.cdi.GetClaimDevice(string(claim.UID), result.Device, configState.containerEdits); d != "" {
		cdiDevices = append(cdiDevices, d)
	}

	device := &CheckpointedDevice{
		Requests:     []string{result.Request},
		PoolName:     result.Pool,
		DeviceName:   result.Device,
		CDIDeviceIDs: cdiDevices,
		ShareID:      result.ShareID,
	}

	group := &PreparedDeviceGroup{
		ConfigState: configState,
		Devices: PreparedDeviceList{
			{
				Channel: &PreparedComputeDomainChannel{
					Info:   &ComputeDomainChannelInfo{ID: allocation.Channel},
					Device: device,
				},
			},
		},
	}

	return PreparedDevices{group}, nil
}

// assignedDomainChannel returns the controller-assigned IMEX channel for a
// domain claim. Pods bind without binding conditions in static IMEX mode, so
// Prepare fetches the latest claim from the API server when status is not yet
// populated and retries until the controller sets ChannelAdmitted or
// ChannelRejected.
func (s *DeviceState) assignedDomainChannel(ctx context.Context, claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) (*imex.ChannelAllocation, error) {
	allocation, decided, err := decodeAdmittedDomainChannel(claim, result)
	if err != nil {
		return nil, permanentError{err}
	}
	if decided {
		return allocation, nil
	}

	if s.config.clientsets.Resource != nil {
		latest, err := s.config.clientsets.Resource.ResourceClaims(claim.Namespace).Get(ctx, claim.Name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("error getting ResourceClaim: %w", err)
		}
		if latest.UID != claim.UID {
			return nil, permanentError{fmt.Errorf("ResourceClaim was replaced")}
		}
		allocation, decided, err = decodeAdmittedDomainChannel(latest, result)
		if err != nil {
			return nil, permanentError{err}
		}
		if decided {
			return allocation, nil
		}
	}

	return nil, fmt.Errorf("waiting for the controller to assign a domain channel")
}

func decodeAdmittedDomainChannel(claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) (*imex.ChannelAllocation, bool, error) {
	status := domainClaimDeviceStatus(claim, result)
	if status == nil {
		return nil, false, nil
	}
	if rejected := meta.FindStatusCondition(status.Conditions, imex.ChannelRejectedCondition); rejected != nil && rejected.Status == metav1.ConditionTrue {
		return nil, true, fmt.Errorf("the controller rejected the domain channel: %s: %s", rejected.Reason, rejected.Message)
	}
	if !meta.IsStatusConditionTrue(status.Conditions, imex.ChannelAdmittedCondition) {
		return nil, false, nil
	}
	allocation, err := imex.DecodeDomainChannelAllocation(status.Data)
	if err != nil {
		return nil, true, err
	}
	if allocation == nil {
		return nil, true, fmt.Errorf("the controller set %s without channel allocation data", imex.ChannelAdmittedCondition)
	}
	return allocation, true, nil
}

func domainClaimDeviceStatus(claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) *resourceapi.AllocatedDeviceStatus {
	for i := range claim.Status.Devices {
		status := &claim.Status.Devices[i]
		if status.Driver == result.Driver &&
			status.Pool == result.Pool &&
			status.Device == result.Device &&
			ptr.Deref(status.ShareID, "") == string(ptr.Deref(result.ShareID, "")) {
			return status
		}
	}
	return nil
}

// unprepareDomainClaim cleans up node-local state for a domain claim. Static
// IMEX daemons own node lifecycle, so no node label or daemon directory is
// removed; Unprepare removes the transient CDI spec and checkpoint entry.
func (s *DeviceState) unprepareDomainClaim(_ context.Context, claimUID string, _ *resourceapi.ResourceClaimStatus, _ *Checkpoint) error {
	klog.V(4).Infof("Unprepare domain claim %s: no node-level daemon state to tear down in static IMEX mode", claimUID)
	return nil
}
