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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	draclient "k8s.io/dynamic-resource-allocation/client"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/kubernetes/pkg/kubelet/checkpointmanager"
	"k8s.io/utils/ptr"
	cdiapi "tags.cncf.io/container-device-interface/pkg/cdi"

	configapi "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	pkgflags "sigs.k8s.io/dra-driver-nvidia-gpu/pkg/flags"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
	nvfake "sigs.k8s.io/dra-driver-nvidia-gpu/pkg/nvidia.com/clientset/versioned/fake"
	nvinformers "sigs.k8s.io/dra-driver-nvidia-gpu/pkg/nvidia.com/informers/externalversions"
)

func claimModeTestState(t *testing.T, cdds *configapi.ComputeDomainDaemonSet, kubeObjects []runtime.Object, nvObjects ...runtime.Object) (*DeviceState, *cdiapi.Cache) {
	t.Helper()

	kubeClient := kubefake.NewClientset(kubeObjects...)
	config := &Config{
		flags: &Flags{
			nodeName:                    "node-1",
			namespace:                   "driver",
			kubeletPluginsDirectoryPath: t.TempDir(),
		},
		clientsets: pkgflags.ClientSets{
			Core:     kubeClient,
			Resource: draclient.New(kubeClient),
			Nvidia:   nvfake.NewSimpleClientset(nvObjects...),
		},
		imexConfig: imex.Config{
			ComputeDomainMode: imex.ComputeDomainModeClaim,
			DaemonLifecycle:   imex.DaemonLifecycleStatic,
		},
	}

	cddsInformer := nvinformers.NewSharedInformerFactory(nvfake.NewSimpleClientset(), 0).Resource().V1beta1().ComputeDomainDaemonSets().Informer()
	if cdds != nil {
		require.NoError(t, cddsInformer.GetStore().Add(cdds))
	}

	cdiDir := t.TempDir()
	cache, err := cdiapi.NewCache(cdiapi.WithSpecDirs(cdiDir), cdiapi.WithAutoRefresh(false))
	require.NoError(t, err)

	cpm, err := checkpointmanager.NewCheckpointManager(t.TempDir())
	require.NoError(t, err)

	allocatable, infos := testChannels(4)
	allocatable["daemon-0"] = &AllocatableDevice{Daemon: &ComputeDomainDaemonInfo{ID: 0}}

	state := &DeviceState{
		config:            config,
		checkpointManager: cpm,
		computeDomainManager: &ComputeDomainManager{
			config:          config,
			cddsInformer:    cddsInformer,
			cliqueID:        "clique-a",
			configFilesRoot: t.TempDir(),
		},
		cdi: &CDIHandler{
			cache:      cache,
			devRoot:    t.TempDir(),
			vendor:     cdiVendor,
			claimClass: cdiClaimClass,
		},
		nvdevlib:    &deviceLib{devRoot: t.TempDir(), nvCapImexChanDevInfos: infos},
		allocatable: allocatable,
	}
	require.NoError(t, state.createCheckpoint(&Checkpoint{V2: &CheckpointV2{NodeBootID: "boot-1"}}))
	return state, cache
}

func domainClaim(uid, name, pool, shareID string) *resourceapi.ResourceClaim {
	result := resourceapi.DeviceRequestAllocationResult{
		Request: "domain-req",
		Driver:  DriverName,
		Pool:    pool,
		Device:  imex.DomainDeviceName,
	}
	if shareID != "" {
		result.ShareID = ptr.To(types.UID(shareID))
	}
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      name,
			UID:       types.UID(uid),
		},
		Status: claimStatus([]resourceapi.DeviceRequestAllocationResult{result}),
	}
}

func setAdmittedDomainStatus(t *testing.T, claim *resourceapi.ResourceClaim, channel int, imexDomain string) {
	t.Helper()
	result := claim.Status.Allocation.Devices.Results[0]
	data, err := imex.ChannelAllocation{Channel: channel, IMEXDomain: imexDomain}.Encode()
	require.NoError(t, err)
	claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{
		{
			Driver:  result.Driver,
			Pool:    result.Pool,
			Device:  result.Device,
			ShareID: ptr.To(string(ptr.Deref(result.ShareID, ""))),
			Conditions: []metav1.Condition{
				{
					Type:   imex.ChannelAdmittedCondition,
					Status: metav1.ConditionTrue,
					Reason: "Admitted",
				},
			},
			Data: data,
		},
	}
}

func setRawDomainStatus(claim *resourceapi.ResourceClaim, cond metav1.Condition, rawJSON string) {
	result := claim.Status.Allocation.Devices.Results[0]
	var data *runtime.RawExtension
	if rawJSON != "" {
		data = &runtime.RawExtension{Raw: []byte(rawJSON)}
	}
	claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{
		{
			Driver:     result.Driver,
			Pool:       result.Pool,
			Device:     result.Device,
			ShareID:    ptr.To(string(ptr.Deref(result.ShareID, ""))),
			Conditions: []metav1.Condition{cond},
			Data:       data,
		},
	}
}

func TestComputeDomainPublishedDevicesClaimMode(t *testing.T) {
	setChannelReservationsGate(t, true)
	allocatable, _ := testChannels(3)
	allocatable["daemon-0"] = &AllocatableDevice{Daemon: &ComputeDomainDaemonInfo{ID: 0}}
	config := &Config{
		flags: &Flags{nodeName: "node-1"},
		imexConfig: imex.Config{
			ComputeDomainMode: imex.ComputeDomainModeClaim,
			DaemonLifecycle:   imex.DaemonLifecycleStatic,
		},
	}

	devices := computeDomainPublishedDevices(allocatable, config, channelDeviceState{owner: "ignored", cliqueID: "clique-a"})
	require.Equal(t, []string{"daemon-0"}, deviceNames(devices), "claim mode must publish only daemon-0 on the node")

	resources := claimModeDriverResources(config, allocatable)
	require.Contains(t, resources.Pools, "node-1")
	require.Len(t, resources.Pools["node-1"].Slices, 1)
	assert.Equal(t, []string{"daemon-0"}, deviceNames(resources.Pools["node-1"].Slices[0].Devices))
}

func TestNewComputeDomainManagerClaimModeSkipsComputeDomainInformer(t *testing.T) {
	kubeClient := kubefake.NewClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}})
	cddsObj := testCDDS()
	nvClient := nvfake.NewSimpleClientset(cddsObj)
	// Generated nvfake only exposes NewSimpleClientset, which lacks WatchList
	// initial-events-end bookmark support. Emit the object + bookmark so Start's
	// cache sync completes immediately.
	nvClient.PrependWatchReactor("computedomaindaemonsets", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		fw := watch.NewFakeWithChanSize(2, false)
		fw.Add(cddsObj)
		fw.Action(watch.Bookmark, &configapi.ComputeDomainDaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				ResourceVersion: "1",
				Annotations: map[string]string{
					metav1.InitialEventsAnnotationKey: "true",
				},
			},
		})
		return true, fw, nil
	})
	config := &Config{
		flags: &Flags{
			nodeName:                    "node-1",
			namespace:                   "driver",
			kubeletPluginsDirectoryPath: t.TempDir(),
		},
		clientsets: pkgflags.ClientSets{
			Core:   kubeClient,
			Nvidia: nvClient,
		},
		imexConfig: imex.Config{
			ComputeDomainMode: imex.ComputeDomainModeClaim,
			DaemonLifecycle:   imex.DaemonLifecycleStatic,
		},
	}

	mgr, err := NewComputeDomainManager(config, func() (string, error) { return "clique-a", nil })
	require.NoError(t, err)
	assert.Nil(t, mgr.informer, "claim mode must not create a ComputeDomain CR informer")
	assert.NotNil(t, mgr.cddsInformer, "claim mode requires the ComputeDomainDaemonSet informer")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, mgr.Start(ctx))
	defer func() {
		require.NoError(t, mgr.Stop())
	}()

	cd, err := mgr.GetComputeDomain(ctx, "any-uid")
	require.NoError(t, err)
	assert.Nil(t, cd)

	cdds, err := mgr.GetComputeDomainDaemonSet()
	require.NoError(t, err)
	require.NotNil(t, cdds)
	assert.Equal(t, types.UID(testCDDSUID), cdds.UID)

	// Verify periodic cleanup with m.informer == nil preserves domains/<cdds.UID>
	// while removing stale directories.
	cddsDir := filepath.Join(mgr.configFilesRoot, testCDDSUID)
	staleDir := filepath.Join(mgr.configFilesRoot, "stale-cd-uid")
	require.NoError(t, os.MkdirAll(cddsDir, 0755))
	require.NoError(t, os.MkdirAll(staleDir, 0755))

	mgr.cleanupStaleConfigDirs(ctx)

	_, err = os.Stat(cddsDir)
	require.NoError(t, err, "ComputeDomainDaemonSet directory must be preserved in claim mode")
	_, err = os.Stat(staleDir)
	require.True(t, os.IsNotExist(err), "stale directory must be removed in claim mode")
}

func TestPrepareAndUnprepareDomainClaimLifecycle(t *testing.T) {
	claim := domainClaim("claim-1", "pg-claim", "nvlink-domain-clique-a", "share-1")
	state, cache := claimModeTestState(t, testCDDS(), []runtime.Object{claim}, testStaticClique(configapi.ComputeDomainStatusReady))

	// Before controller admission, Prepare returns a retryable error.
	_, err := state.Prepare(t.Context(), claim)
	require.Error(t, err)
	assert.False(t, isPermanentError(err), "waiting for controller admission must be retryable")
	assert.Contains(t, err.Error(), "waiting for the controller to assign a domain channel")

	// Controller updates status on the API server; kubelet retries with the stale claim snapshot.
	updated := claim.DeepCopy()
	setAdmittedDomainStatus(t, updated, 2, "clique-a")
	_, err = state.config.clientsets.Resource.ResourceClaims("default").UpdateStatus(t.Context(), updated, metav1.UpdateOptions{})
	require.NoError(t, err)

	devices, err := state.Prepare(t.Context(), claim)
	require.NoError(t, err)
	expectedCDI := "k8s.compute-domain.nvidia.com/claim=claim-1-domain"
	require.Equal(t, []kubeletplugin.Device{
		{
			Requests:     []string{"domain-req"},
			PoolName:     "nvlink-domain-clique-a",
			DeviceName:   imex.DomainDeviceName,
			CDIDeviceIDs: []string{expectedCDI},
			ShareID:      ptr.To(types.UID("share-1")),
		},
	}, devices)

	// Verify transient CDI spec resolves and injects /dev/nvidia-caps-imex-channels/channel2.
	require.NoError(t, cache.Refresh())
	cdiDev := cache.GetDevice(expectedCDI)
	require.NotNil(t, cdiDev, "CDI device %s must resolve", expectedCDI)
	require.Len(t, cdiDev.ContainerEdits.DeviceNodes, 1)
	assert.Equal(t, "/dev/nvidia-caps-imex-channels/channel2", cdiDev.ContainerEdits.DeviceNodes[0].Path)

	// Verify real CheckpointV2 round-trip checksum passes with ShareID populated.
	cp, err := state.getCheckpoint()
	require.NoError(t, err)
	pc, ok := cp.V2.PreparedClaims["claim-1"]
	require.True(t, ok)
	assert.Equal(t, ClaimCheckpointStatePrepareCompleted, pc.CheckpointState)
	require.Len(t, pc.PreparedDevices, 1)
	require.Len(t, pc.PreparedDevices[0].Devices, 1)
	assert.Equal(t, 2, pc.PreparedDevices[0].Devices[0].Channel.Info.ID)
	assert.Equal(t, ptr.To(types.UID("share-1")), pc.PreparedDevices[0].Devices[0].Channel.Device.ShareID)

	// Idempotent Prepare for another pod on the same node sharing the same claim.
	again, err := state.Prepare(t.Context(), updated)
	require.NoError(t, err)
	assert.Equal(t, devices, again)

	// Unprepare clears checkpoint and deletes CDI spec file.
	claimRef := kubeletplugin.NamespacedObject{
		NamespacedName: types.NamespacedName{Namespace: "default", Name: "pg-claim"},
		UID:            types.UID("claim-1"),
	}
	require.NoError(t, state.Unprepare(t.Context(), claimRef))

	cp, err = state.getCheckpoint()
	require.NoError(t, err)
	assert.NotContains(t, cp.V2.PreparedClaims, "claim-1")

	require.NoError(t, cache.Refresh())
	assert.Nil(t, cache.GetDevice(expectedCDI))
}

func TestPrepareDomainClaimConcurrentSubNodeSharing(t *testing.T) {
	state, cache := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))

	claimA := domainClaim("uid-a", "claim-a", "nvlink-domain-clique-a", "share-a")
	setAdmittedDomainStatus(t, claimA, 1, "clique-a")

	claimB := domainClaim("uid-b", "claim-b", "nvlink-domain-clique-a", "share-b")
	setAdmittedDomainStatus(t, claimB, 2, "clique-a")

	claimConflictChannel := domainClaim("uid-c", "claim-c", "nvlink-domain-clique-a", "share-c")
	setAdmittedDomainStatus(t, claimConflictChannel, 1, "clique-a")

	claimConflictShare := domainClaim("uid-d", "claim-d", "nvlink-domain-clique-a", "share-a")
	setAdmittedDomainStatus(t, claimConflictShare, 3, "clique-a")

	// Two claims with distinct ShareIDs and distinct channels succeed concurrently.
	devsA, err := state.Prepare(t.Context(), claimA)
	require.NoError(t, err)
	require.Len(t, devsA, 1)

	devsB, err := state.Prepare(t.Context(), claimB)
	require.NoError(t, err)
	require.Len(t, devsB, 1)

	require.NoError(t, cache.Refresh())
	assert.NotNil(t, cache.GetDevice(devsA[0].CDIDeviceIDs[0]))
	assert.NotNil(t, cache.GetDevice(devsB[0].CDIDeviceIDs[0]))

	// Reusing channel 1 while claimA is prepared fails with a retryable error.
	_, err = state.Prepare(t.Context(), claimConflictChannel)
	require.Error(t, err)
	assert.False(t, isPermanentError(err))
	assert.Contains(t, err.Error(), "channel 1 already allocated by claim uid-a")

	// Reusing an identical ShareID across distinct claims fails overlap detection.
	_, err = state.Prepare(t.Context(), claimConflictShare)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already allocated to different claim uid-a")

	// Unpreparing claimA frees channel 1 for claimConflictChannel.
	require.NoError(t, state.Unprepare(t.Context(), kubeletplugin.NamespacedObject{
		NamespacedName: types.NamespacedName{Namespace: "default", Name: "claim-a"},
		UID:            types.UID("uid-a"),
	}))

	devsC, err := state.Prepare(t.Context(), claimConflictChannel)
	require.NoError(t, err)
	require.Len(t, devsC, 1)
}

func TestPrepareDomainClaimFailureModes(t *testing.T) {
	tests := []struct {
		name      string
		setup     func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim)
		wantErr   string
		permanent bool
		noCP      bool
	}{
		{
			name: "controller rejected channel",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-rej", "claim-rej", "nvlink-domain-clique-a", "share-rej")
				setRawDomainStatus(claim, metav1.Condition{
					Type:    imex.ChannelRejectedCondition,
					Status:  metav1.ConditionTrue,
					Reason:  "NoFreeChannel",
					Message: "all channels exhausted",
				}, "")
				return state, claim
			},
			wantErr:   "NoFreeChannel: all channels exhausted",
			permanent: true,
		},
		{
			name: "admitted without data",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-nodata", "claim-nodata", "nvlink-domain-clique-a", "share-nodata")
				setRawDomainStatus(claim, metav1.Condition{
					Type:   imex.ChannelAdmittedCondition,
					Status: metav1.ConditionTrue,
					Reason: "Admitted",
				}, "")
				return state, claim
			},
			wantErr:   "without channel allocation data",
			permanent: true,
		},
		{
			name: "admitted with channel 0",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-ch0", "claim-ch0", "nvlink-domain-clique-a", "share-ch0")
				setRawDomainStatus(claim, metav1.Condition{
					Type:   imex.ChannelAdmittedCondition,
					Status: metav1.ConditionTrue,
					Reason: "Admitted",
				}, `{"channel":0,"imexDomain":"clique-a"}`)
				return state, claim
			},
			wantErr:   "out of range [1, 2048)",
			permanent: true,
		},
		{
			name: "admitted with missing imexDomain",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-nodom", "claim-nodom", "nvlink-domain-clique-a", "share-nodom")
				setRawDomainStatus(claim, metav1.Condition{
					Type:   imex.ChannelAdmittedCondition,
					Status: metav1.ConditionTrue,
					Reason: "Admitted",
				}, `{"channel":1}`)
				return state, claim
			},
			wantErr:   "missing required imexDomain",
			permanent: true,
		},
		{
			name: "imexDomain mismatches node clique",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-wrong-clique", "claim-wrong", "nvlink-domain-clique-b", "share-wrong")
				setAdmittedDomainStatus(t, claim, 1, "clique-b")
				return state, claim
			},
			wantErr:   `assigned for clique "clique-b", but node node-1 is in clique "clique-a"`,
			permanent: true,
		},
		{
			name: "node has no clique ID",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				state.computeDomainManager.setCliqueID("")
				claim := domainClaim("uid-noclique", "claim-noclique", "nvlink-domain-clique-a", "share-noclique")
				setAdmittedDomainStatus(t, claim, 1, "clique-a")
				return state, claim
			},
			wantErr:   "has no NVLink clique ID",
			permanent: true,
		},
		{
			name: "channel exceeds node channel count",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-oor", "claim-oor", "nvlink-domain-clique-a", "share-oor")
				setAdmittedDomainStatus(t, claim, 10, "clique-a")
				return state, claim
			},
			wantErr:   "channel 10 out of range (node has 4 IMEX channels)",
			permanent: true,
		},
		{
			name: "claim mode disabled",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				state.config.imexConfig.ComputeDomainMode = imex.ComputeDomainModeCRD
				claim := domainClaim("uid-crd", "claim-crd", "nvlink-domain-clique-a", "share-crd")
				setAdmittedDomainStatus(t, claim, 1, "clique-a")
				return state, claim
			},
			wantErr:   `requires compute-domain mode "claim"`,
			permanent: true,
			noCP:      true,
		},
		{
			name: "opaque config rejected on domain claim",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-cfg", "claim-cfg", "nvlink-domain-clique-a", "share-cfg")
				claim.Status.Allocation.Devices.Config = []resourceapi.DeviceAllocationConfiguration{
					opaqueConfig(t, resourceapi.AllocationConfigSourceClaim, DriverName, []string{"domain-req"}, channelConfig("cd-1")),
				}
				return state, claim
			},
			wantErr:   `opaque device configurations are not supported for "domain" claims`,
			permanent: true,
			noCP:      true,
		},
		{
			name: "mixed domain and daemon devices rejected",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-mix", "claim-mix", "nvlink-domain-clique-a", "share-mix")
				claim.Status.Allocation.Devices.Results = append(claim.Status.Allocation.Devices.Results,
					allocationResult("daemon-req", DriverName, "daemon-0", nil),
				)
				return state, claim
			},
			wantErr:   `cannot combine "domain" with "daemon-0"`,
			permanent: true,
			noCP:      true,
		},
		{
			name: "multiple domain devices in one claim rejected",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
				claim := domainClaim("uid-two", "claim-two", "nvlink-domain-clique-a", "share-1")
				second := claim.Status.Allocation.Devices.Results[0]
				second.Request = "domain-req-2"
				second.ShareID = ptr.To(types.UID("share-2"))
				claim.Status.Allocation.Devices.Results = append(claim.Status.Allocation.Devices.Results, second)
				return state, claim
			},
			wantErr:   `expected exactly 1 "domain" device request per ResourceClaim, got 2`,
			permanent: true,
			noCP:      true,
		},
		{
			name: "replaced claim UID on API server",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				claim := domainClaim("uid-old", "claim-recreated", "nvlink-domain-clique-a", "share-1")
				replaced := domainClaim("uid-new", "claim-recreated", "nvlink-domain-clique-a", "share-2")
				state, _ := claimModeTestState(t, testCDDS(), []runtime.Object{replaced}, testStaticClique(configapi.ComputeDomainStatusReady))
				return state, claim
			},
			wantErr:   "ResourceClaim was replaced",
			permanent: true,
		},
		{
			name: "static daemon not ready is retryable",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusNotReady))
				claim := domainClaim("uid-notready", "claim-notready", "nvlink-domain-clique-a", "share-nr")
				setAdmittedDomainStatus(t, claim, 1, "clique-a")
				return state, claim
			},
			wantErr:   "static IMEX daemon not ready",
			permanent: false,
		},
		{
			name: "missing ComputeDomainDaemonSet is retryable",
			setup: func(t *testing.T) (*DeviceState, *resourceapi.ResourceClaim) {
				state, _ := claimModeTestState(t, nil, nil)
				claim := domainClaim("uid-nocdds", "claim-nocdds", "nvlink-domain-clique-a", "share-nc")
				setAdmittedDomainStatus(t, claim, 1, "clique-a")
				return state, claim
			},
			wantErr:   "create it before running ComputeDomain workloads",
			permanent: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state, claim := tc.setup(t)
			_, err := state.Prepare(t.Context(), claim)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
			assert.Equal(t, tc.permanent, isPermanentError(err), "unexpected permanentError status for: %v", err)
			if tc.noCP {
				cp, cpErr := state.getCheckpoint()
				require.NoError(t, cpErr)
				assert.Empty(t, cp.V2.PreparedClaims, "preflight rejection must leave no checkpoint entry")
			}
		})
	}
}

func TestPrepareDomainClaimPrepareAbortedSurvivesControllerStatusWrite(t *testing.T) {
	claim := domainClaim("uid-abort", "claim-abort", "nvlink-domain-clique-a", "share-abort")
	state, _ := claimModeTestState(t, testCDDS(), []runtime.Object{claim}, testStaticClique(configapi.ComputeDomainStatusReady))

	// First Prepare fails retryably while waiting for controller admission,
	// leaving the claim in PrepareStarted with empty Status.Devices.
	_, err := state.Prepare(t.Context(), claim)
	require.Error(t, err)
	assert.False(t, isPermanentError(err))

	// Unprepare marks the claim PrepareAborted.
	require.NoError(t, state.Unprepare(t.Context(), kubeletplugin.NamespacedObject{
		NamespacedName: types.NamespacedName{Namespace: "default", Name: "claim-abort"},
		UID:            types.UID("uid-abort"),
	}))

	// Controller writes ChannelAdmitted afterwards; a stale Prepare retry must
	// still be rejected because driverAllocationMatches ignores Status.Devices.
	updated := claim.DeepCopy()
	setAdmittedDomainStatus(t, updated, 2, "clique-a")
	_, err = state.Prepare(t.Context(), updated)
	require.Error(t, err)
	assert.True(t, isPermanentError(err))
	assert.Contains(t, err.Error(), "claim prepare was already aborted")
}

func TestPrepareStaticDaemonClaimStillWorksInClaimMode(t *testing.T) {
	state, _ := claimModeTestState(t, testCDDS(), nil, testStaticClique(configapi.ComputeDomainStatusReady))
	result := allocationResult("daemon-req", DriverName, "daemon-0", nil)
	claim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "driver",
			Name:      "static-daemon-claim",
			UID:       types.UID("daemon-claim-uid"),
		},
		Status: claimStatus(
			[]resourceapi.DeviceRequestAllocationResult{result},
			opaqueConfig(t, resourceapi.AllocationConfigSourceClaim, DriverName, []string{"daemon-req"}, daemonConfig(testCDDSUID)),
		),
	}

	assert.False(t, hasDomainDevice(&claim.Status))
	plan, err := state.buildPreparePlan(claim)
	require.NoError(t, err)
	require.Len(t, plan.validatedConfigs, 1)
}
