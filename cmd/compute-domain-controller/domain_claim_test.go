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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/flags"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

func newDomainSlice(clique string) *resourceapi.ResourceSlice {
	pool := domainPoolName(clique)
	return &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: pool + "-slice"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver: DriverName,
			Pool:   resourceapi.ResourcePool{Name: pool, Generation: 1, ResourceSliceCount: 1},
			Devices: []resourceapi.Device{
				{
					Name:                     imex.DomainDeviceName,
					AllowMultipleAllocations: ptr.To(true),
					Attributes: map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
						imex.ChannelCliqueAttribute: {StringValue: ptr.To(clique)},
					},
				},
			},
		},
	}
}

func newDomainClaim(ns, name, uid, clique, shareID string) *resourceapi.ResourceClaim {
	var share *types.UID
	if shareID != "" {
		s := types.UID(shareID)
		share = &s
	}
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				NodeSelector: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{
						{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: gpuCliqueNodeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{clique}}}},
					},
				},
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "domain", Driver: DriverName, Pool: domainPoolName(clique), Device: imex.DomainDeviceName, ShareID: share},
					},
				},
			},
		},
	}
}

func newAdmittedDomainClaim(t *testing.T, ns, name, uid, clique, shareID string, channel int, msg string) *resourceapi.ResourceClaim {
	t.Helper()
	claim := newDomainClaim(ns, name, uid, clique, shareID)
	encoded, err := imex.ChannelAllocation{Channel: channel, IMEXDomain: clique}.Encode()
	require.NoError(t, err)
	claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{
		{
			Driver:     DriverName,
			Pool:       domainPoolName(clique),
			Device:     imex.DomainDeviceName,
			ShareID:    ptr.To(shareID),
			Data:       encoded,
			Conditions: []metav1.Condition{{Type: imex.ChannelAdmittedCondition, Status: metav1.ConditionTrue, Reason: "Admitted", Message: msg}},
		},
	}
	return claim
}

func newRejectedDomainClaim(ns, name, uid, clique, shareID, reason string) *resourceapi.ResourceClaim {
	claim := newDomainClaim(ns, name, uid, clique, shareID)
	claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{
		{
			Driver:     DriverName,
			Pool:       domainPoolName(clique),
			Device:     imex.DomainDeviceName,
			ShareID:    ptr.To(shareID),
			Conditions: []metav1.Condition{{Type: imex.ChannelRejectedCondition, Status: metav1.ConditionTrue, Reason: reason}},
		},
	}
	return claim
}

func newDaemonClaim(ns, name, uid, nodeName string) *resourceapi.ResourceClaim {
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "daemon", Driver: DriverName, Pool: nodeName, Device: "daemon-0"},
					},
				},
			},
		},
	}
}

func startDomainClaimTest(t *testing.T, maxChannels int, client *fake.Clientset) *DomainClaimManager {
	t.Helper()
	mgr := NewDomainClaimManager(&ManagerConfig{
		driverName:      DriverName,
		imexMaxChannels: maxChannels,
		clientsets:      flags.ClientSets{Core: client},
	})
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, mgr.Start(ctx))
	t.Cleanup(func() {
		cancel()
		require.NoError(t, mgr.Stop())
	})
	return mgr
}

func newUnstartedDomainClaimManager(
	t *testing.T,
	maxChannels int,
	client *fake.Clientset,
	slices []*resourceapi.ResourceSlice,
	nodes []*corev1.Node,
	claims []*resourceapi.ResourceClaim,
) *DomainClaimManager {
	t.Helper()
	mgr := NewDomainClaimManager(&ManagerConfig{
		driverName:      DriverName,
		imexMaxChannels: maxChannels,
		clientsets:      flags.ClientSets{Core: client},
	})
	require.NoError(t, mgr.sliceInformer.AddIndexers(cache.Indexers{slicePoolIndex: indexSliceByPool}))
	for _, s := range slices {
		require.NoError(t, mgr.sliceInformer.GetIndexer().Add(s))
	}
	for _, n := range nodes {
		require.NoError(t, mgr.nodeInformer.GetStore().Add(n))
	}
	for _, c := range claims {
		require.NoError(t, mgr.claimInformer.GetStore().Add(c))
	}
	return mgr
}

func waitForAdmittedChannel(t *testing.T, client *fake.Clientset, ns, name string) *imex.ChannelAllocation {
	t.Helper()
	var alloc *imex.ChannelAllocation
	require.Eventually(t, func() bool {
		c, err := client.ResourceV1().ResourceClaims(ns).Get(t.Context(), name, metav1.GetOptions{})
		if err != nil || len(c.Status.Devices) != 1 || !meta.IsStatusConditionTrue(c.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition) {
			return false
		}
		alloc, err = imex.DecodeDomainChannelAllocation(c.Status.Devices[0].Data)
		return err == nil && alloc != nil
	}, 2*time.Second, 10*time.Millisecond)
	return alloc
}

// probeFreeChannel tries assigning a temporary channel in clique, immediately
// releasing it if one was available.
func probeFreeChannel(mgr *DomainClaimManager, clique string) (int, error) {
	ch, err := mgr.assigner.Assign(channelKey{imexDomain: clique, computeDomain: "uid-probe", template: "probe"}, "uid-probe")
	if err == nil {
		mgr.assigner.Forget("uid-probe")
	}
	return ch, err
}

func TestDomainClaimManagerAdmitsAndExcludesDaemonClaims(t *testing.T) {
	const clique = "cluster-a.100"
	client := fake.NewClientset(
		newCliqueNode("node-1", clique),
		newDomainSlice(clique),
		newDaemonClaim("driver-ns", "static-daemon-claim", "uid-daemon", "node-1"),
		newDomainClaim("ns-a", "pg-claim-1", "uid-1", clique, "share-1"),
		newDomainClaim("ns-b", "pg-claim-2", "uid-2", clique, "share-2"),
	)
	mgr := startDomainClaimTest(t, 3, client)
	ctx := t.Context()

	got1 := waitForAdmittedChannel(t, client, "ns-a", "pg-claim-1")
	got2 := waitForAdmittedChannel(t, client, "ns-b", "pg-claim-2")
	require.Equal(t, clique, got1.IMEXDomain)
	require.Equal(t, clique, got2.IMEXDomain)
	require.NotEqual(t, got1.Channel, got2.Channel)
	require.Contains(t, []int{1, 2}, got1.Channel)
	require.Contains(t, []int{1, 2}, got2.Channel)

	// Static daemon-0 claim must never get status written or hold a channel.
	dc, err := client.ResourceV1().ResourceClaims("driver-ns").Get(ctx, "static-daemon-claim", metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, dc.Status.Devices, "daemon-0 claim must be ignored by DomainClaimManager")

	// Third claim exhausts [1, 3) and must be rejected with NoFreeChannel and no Data.
	_, err = client.ResourceV1().ResourceClaims("ns-c").Create(ctx, newDomainClaim("ns-c", "pg-claim-3", "uid-3", clique, "share-3"), metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		c3, getErr := client.ResourceV1().ResourceClaims("ns-c").Get(ctx, "pg-claim-3", metav1.GetOptions{})
		if getErr != nil || len(c3.Status.Devices) != 1 {
			return false
		}
		cond := meta.FindStatusCondition(c3.Status.Devices[0].Conditions, imex.ChannelRejectedCondition)
		return cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason == "NoFreeChannel" && c3.Status.Devices[0].Data == nil
	}, 2*time.Second, 10*time.Millisecond)

	// Deleting claim1 and claim2 leaves only daemon-0 + rejected claim3, so
	// activeNodes() must become empty (no daemon-0 DeletionBlocked deadlock).
	require.NoError(t, client.ResourceV1().ResourceClaims("ns-a").Delete(ctx, "pg-claim-1", metav1.DeleteOptions{}))
	require.NoError(t, client.ResourceV1().ResourceClaims("ns-b").Delete(ctx, "pg-claim-2", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return len(mgr.activeNodes()) == 0 }, 2*time.Second, 10*time.Millisecond)

	// After deletion, channels are freed and a new claim is admitted.
	_, err = client.ResourceV1().ResourceClaims("ns-d").Create(ctx, newDomainClaim("ns-d", "pg-claim-4", "uid-4", clique, "share-4"), metav1.CreateOptions{})
	require.NoError(t, err)
	got4 := waitForAdmittedChannel(t, client, "ns-d", "pg-claim-4")
	require.Equal(t, clique, got4.IMEXDomain)
	require.Contains(t, []int{1, 2}, got4.Channel)
}

func TestDomainClaimManagerRestoreOnStartupAndFailoverUpdate(t *testing.T) {
	const clique = "cluster-r.42"
	admitted := newAdmittedDomainClaim(t, "ns", "existing", "uid-existing", clique, "share-existing", 1, "already-admitted")
	fresh := newDomainClaim("ns", "fresh", "uid-fresh", clique, "share-fresh")
	client := fake.NewClientset(newDomainSlice(clique), admitted, fresh)

	// maxChannels=3 yields only channels {1, 2}.
	mgr := startDomainClaimTest(t, 3, client)
	ctx := t.Context()

	// Fresh claim must receive channel 2 because channel 1 was restored on startup.
	got := waitForAdmittedChannel(t, client, "ns", "fresh")
	require.Equal(t, 2, got.Channel)

	// Free channel 1 so a late-arriving failover Update can restore it.
	require.NoError(t, client.ResourceV1().ResourceClaims("ns").Delete(ctx, "existing", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		ch, err := probeFreeChannel(mgr, clique)
		return err == nil && ch == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Create an unallocated claim, then update its status as if a previous leader
	// had admitted it on channel 1. UpdateFunc must restore channel 1 without
	// overwriting the existing status entry.
	_, err := client.ResourceV1().ResourceClaims("ns").Create(ctx, &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "later", UID: "uid-later"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, exists, getErr := mgr.claimInformer.GetStore().GetByKey("ns/later")
		return getErr == nil && exists
	}, 2*time.Second, 5*time.Millisecond)

	laterAdmitted := newAdmittedDomainClaim(t, "ns", "later", "uid-later", clique, "share-later", 1, "from-previous-leader")
	_, err = client.ResourceV1().ResourceClaims("ns").UpdateStatus(ctx, laterAdmitted, metav1.UpdateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, assignErr := probeFreeChannel(mgr, clique)
		return assignErr != nil
	}, 2*time.Second, 10*time.Millisecond, "UpdateFunc must restore channel 1 from late-arriving admitted claim")

	gotLater, err := client.ResourceV1().ResourceClaims("ns").Get(ctx, "later", metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, gotLater.Status.Devices, 1, "already-admitted claim must not be re-reconciled")
	require.Len(t, gotLater.Status.Devices[0].Conditions, 1)
	require.Equal(t, "from-previous-leader", gotLater.Status.Devices[0].Conditions[0].Message)
}

func TestDomainClaimManagerConflictRefetchesUpdatedVersion(t *testing.T) {
	const clique = "cluster-c.7"
	claim := newDomainClaim("ns", "conflict-claim", "uid-c", clique, "share-c")
	claim.ResourceVersion = "1"
	client := fake.NewClientset(newDomainSlice(clique), claim)

	var conflictAttempts atomic.Int32
	var succeededRV atomic.Value
	conflictHit := make(chan struct{}, 1)
	client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		upd, ok := action.(k8stesting.UpdateAction)
		if !ok {
			return false, nil, nil
		}
		sent, ok := upd.GetObject().(*resourceapi.ResourceClaim)
		if !ok {
			return false, nil, nil
		}
		if conflictAttempts.Add(1) == 1 {
			select {
			case conflictHit <- struct{}{}:
			default:
			}
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "resource.k8s.io", Resource: "resourceclaims"}, "conflict-claim", nil)
		}
		if sent.ResourceVersion != "2" {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "resource.k8s.io", Resource: "resourceclaims"}, "conflict-claim", nil)
		}
		succeededRV.Store(sent.ResourceVersion)
		return false, nil, nil
	})

	startDomainClaimTest(t, 4, client)
	ctx := t.Context()

	select {
	case <-conflictHit:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial UpdateStatus conflict")
	}
	bumped := claim.DeepCopy()
	bumped.ResourceVersion = "2"
	bumped.Annotations = map[string]string{"updated": "yes"}
	_, err := client.ResourceV1().ResourceClaims("ns").Update(ctx, bumped, metav1.UpdateOptions{})
	require.NoError(t, err)

	waitForAdmittedChannel(t, client, "ns", "conflict-claim")
	require.GreaterOrEqual(t, conflictAttempts.Load(), int32(2))
	require.Equal(t, "2", succeededRV.Load(), "retry must re-fetch and submit the updated ResourceVersion")
}

func TestDomainClaimManagerReconcileForgetsStaleChannelOnError(t *testing.T) {
	const clique = "cluster-err.1"
	gr := schema.GroupResource{Group: "resource.k8s.io", Resource: "resourceclaims"}

	tests := map[string]struct {
		updateErr   error
		mutateStore func(t *testing.T, mgr *DomainClaimManager, oldClaim *resourceapi.ResourceClaim)
	}{
		"404 NotFound": {
			updateErr: apierrors.NewNotFound(gr, "target"),
		},
		"409 Conflict after cache delete": {
			updateErr: apierrors.NewConflict(gr, "target", nil),
			mutateStore: func(t *testing.T, mgr *DomainClaimManager, oldClaim *resourceapi.ResourceClaim) {
				require.NoError(t, mgr.claimInformer.GetStore().Delete(oldClaim))
			},
		},
		"409 Conflict after cache recreate with new UID": {
			updateErr: apierrors.NewConflict(gr, "target", nil),
			mutateStore: func(t *testing.T, mgr *DomainClaimManager, _ *resourceapi.ResourceClaim) {
				recreated := newDomainClaim("ns", "target", "uid-new", clique, "share-new")
				require.NoError(t, mgr.claimInformer.GetStore().Update(recreated))
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			oldClaim := newDomainClaim("ns", "target", "uid-old", clique, "share-old")
			client := fake.NewClientset(oldClaim)
			// maxChannels=2 leaves only channel 1 so any leak blocks the probe below.
			mgr := newUnstartedDomainClaimManager(t, 2, client, []*resourceapi.ResourceSlice{newDomainSlice(clique)}, nil, []*resourceapi.ResourceClaim{oldClaim})

			client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "status" {
					return false, nil, nil
				}
				if tc.mutateStore != nil {
					tc.mutateStore(t, mgr, oldClaim)
				}
				return true, nil, tc.updateErr
			})

			require.NoError(t, mgr.reconcileKey(t.Context(), "ns/target"))
			ch, err := probeFreeChannel(mgr, clique)
			require.NoError(t, err, "stale channel must be forgotten")
			require.Equal(t, 1, ch)
		})
	}
}

func TestDomainClaimManagerChannelReleaseHandlers(t *testing.T) {
	const clique = "cluster-rel.3"

	tests := map[string]struct {
		invoke     func(mgr *DomainClaimManager, oldClaim *resourceapi.ResourceClaim)
		wantQueued int
	}{
		"DeletedFinalStateUnknown tombstone": {
			invoke: func(mgr *DomainClaimManager, oldClaim *resourceapi.ResourceClaim) {
				mgr.handleClaimDelete(cache.DeletedFinalStateUnknown{Key: "ns/reused", Obj: oldClaim})
			},
		},
		"deallocation clears status.allocation": {
			invoke: func(mgr *DomainClaimManager, oldClaim *resourceapi.ResourceClaim) {
				deallocated := oldClaim.DeepCopy()
				deallocated.Status.Allocation = nil
				mgr.handleClaimAddOrUpdate(deallocated)
			},
		},
		"watch-relist Update with replaced UID frees old channel and enqueues new claim": {
			invoke: func(mgr *DomainClaimManager, oldClaim *resourceapi.ResourceClaim) {
				newClaim := newDomainClaim("ns", "reused", "uid-new", clique, "share-new")
				mgr.handleClaimUpdate(oldClaim, newClaim)
			},
			wantQueued: 1,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			oldClaim := newAdmittedDomainClaim(t, "ns", "reused", "uid-old", clique, "share-old", 1, "admitted")
			// maxChannels=2 leaves only channel 1 so any leak fails the probe below.
			mgr := newUnstartedDomainClaimManager(t, 2, fake.NewClientset(), nil, nil, nil)

			mgr.restoreClaimChannels(oldClaim)
			_, err := probeFreeChannel(mgr, clique)
			require.Error(t, err, "channel 1 must be occupied before handler runs")

			tc.invoke(mgr, oldClaim)

			ch, err := probeFreeChannel(mgr, clique)
			require.NoError(t, err, "channel 1 must be freed by handler")
			require.Equal(t, 1, ch)
			require.Equal(t, tc.wantQueued, mgr.queue.Len())
		})
	}
}

func TestDomainClaimManagerResolveClique(t *testing.T) {
	const (
		stdClique    = "cluster-a.1"
		hashedClique = "Cluster_Fallback.9"
	)

	nodeScopedSlice := newDomainSlice(stdClique)
	nodeScopedSlice.Name = "node-scoped-slice"
	nodeScopedSlice.Spec.NodeName = ptr.To("node-a1")
	nodeScopedSlice.Spec.Devices[0].Attributes[imex.ChannelCliqueAttribute] = resourceapi.DeviceAttribute{StringValue: ptr.To("wrong-node-clique")}

	otherDriverSlice := newDomainSlice(stdClique)
	otherDriverSlice.Name = "other-driver-slice"
	otherDriverSlice.Spec.Driver = "other.driver.example"
	otherDriverSlice.Spec.Devices[0].Attributes[imex.ChannelCliqueAttribute] = resourceapi.DeviceAttribute{StringValue: ptr.To("wrong-driver-clique")}

	conflictingSlice := newDomainSlice(stdClique)
	conflictingSlice.Name = "conflicting-slice"
	conflictingSlice.Spec.Devices[0].Attributes[imex.ChannelCliqueAttribute] = resourceapi.DeviceAttribute{StringValue: ptr.To("cluster-b.2")}

	tests := map[string]struct {
		cachedSlices []*resourceapi.ResourceSlice
		apiSlices    []runtime.Object
		pool         string
		wantClique   string
		wantAPILists int32
	}{
		"cached standard pool": {
			cachedSlices: []*resourceapi.ResourceSlice{newDomainSlice(stdClique)},
			pool:         domainPoolName(stdClique),
			wantClique:   stdClique,
			wantAPILists: 0,
		},
		"cached hashed non-DNS-1123 pool": {
			cachedSlices: []*resourceapi.ResourceSlice{newDomainSlice(hashedClique)},
			pool:         domainPoolName(hashedClique),
			wantClique:   hashedClique,
			wantAPILists: 0,
		},
		"ignores node-scoped and other-driver slices": {
			cachedSlices: []*resourceapi.ResourceSlice{nodeScopedSlice, otherDriverSlice, newDomainSlice(stdClique)},
			pool:         domainPoolName(stdClique),
			wantClique:   stdClique,
			wantAPILists: 0,
		},
		"cache miss falls back to live API List and filters by pool": {
			apiSlices:    []runtime.Object{newDomainSlice("other-clique.9"), newDomainSlice(stdClique)},
			pool:         domainPoolName(stdClique),
			wantClique:   stdClique,
			wantAPILists: 1,
		},
		"missing slice returns empty": {
			pool:         domainPoolName("missing.0"),
			wantClique:   "",
			wantAPILists: 1,
		},
		"conflicting cliqueIDs return empty": {
			cachedSlices: []*resourceapi.ResourceSlice{newDomainSlice(stdClique), conflictingSlice},
			apiSlices:    []runtime.Object{newDomainSlice(stdClique), conflictingSlice},
			pool:         domainPoolName(stdClique),
			wantClique:   "",
			wantAPILists: 1,
		},
		"empty pool skips API List": {
			pool:         "",
			wantClique:   "",
			wantAPILists: 0,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			client := fake.NewClientset(tc.apiSlices...)
			var listCalls atomic.Int32
			client.PrependReactor("list", "resourceslices", func(_ k8stesting.Action) (bool, runtime.Object, error) {
				listCalls.Add(1)
				return false, nil, nil
			})

			mgr := newUnstartedDomainClaimManager(t, 4, client, tc.cachedSlices, nil, nil)
			got, err := mgr.resolveClique(t.Context(), &resourceapi.DeviceRequestAllocationResult{
				Driver: DriverName,
				Pool:   tc.pool,
				Device: imex.DomainDeviceName,
			})
			require.NoError(t, err)
			require.Equal(t, tc.wantClique, got)
			require.Equal(t, tc.wantAPILists, listCalls.Load())
		})
	}
}

func TestDomainClaimManagerTransientSliceListErrorRetries(t *testing.T) {
	const clique = "cluster-lag.7"
	claim := newDomainClaim("ns", "err-claim", "uid-err", clique, "share-err")
	client := fake.NewClientset(newDomainSlice(clique), claim)
	var listAttempts atomic.Int32
	client.PrependReactor("list", "resourceslices", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		if listAttempts.Add(1) == 1 {
			return true, nil, errors.New("temporary apiserver error")
		}
		return false, nil, nil
	})

	mgr := newUnstartedDomainClaimManager(t, 4, client, nil, nil, []*resourceapi.ResourceClaim{claim})

	require.Error(t, mgr.reconcileKey(t.Context(), "ns/err-claim"))
	mid, err := client.ResourceV1().ResourceClaims("ns").Get(t.Context(), "err-claim", metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, mid.Status.Devices, "transient list error must not write ChannelRejected")

	require.NoError(t, mgr.reconcileKey(t.Context(), "ns/err-claim"))
	got, err := client.ResourceV1().ResourceClaims("ns").Get(t.Context(), "err-claim", metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got.Status.Devices, 1)
	require.True(t, meta.IsStatusConditionTrue(got.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition))
}

func TestDomainClaimManagerUnknownCliqueRejected(t *testing.T) {
	claim := newDomainClaim("ns", "unknown-claim", "uid-unk", "no-such-clique.0", "share-unk")
	client := fake.NewClientset(claim)
	mgr := newUnstartedDomainClaimManager(t, 4, client, nil, nil, []*resourceapi.ResourceClaim{claim})

	require.NoError(t, mgr.reconcileKey(t.Context(), "ns/unknown-claim"))
	got, err := client.ResourceV1().ResourceClaims("ns").Get(t.Context(), "unknown-claim", metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got.Status.Devices, 1)
	cond := meta.FindStatusCondition(got.Status.Devices[0].Conditions, imex.ChannelRejectedCondition)
	require.NotNil(t, cond)
	require.Equal(t, metav1.ConditionTrue, cond.Status)
	require.Equal(t, "UnknownClique", cond.Reason)
	require.Nil(t, got.Status.Devices[0].Data)
}

func TestDomainClaimManagerInvalidClaimRejectedWithoutChannel(t *testing.T) {
	const clique = "cluster-inv.1"

	tests := map[string]struct {
		mutate      func(c *resourceapi.ResourceClaim)
		wantDevices int
	}{
		"multiple domain requests": {
			mutate: func(c *resourceapi.ResourceClaim) {
				second := c.Status.Allocation.Devices.Results[0]
				second.Request = "domain-2"
				second.ShareID = ptr.To(types.UID("share-2"))
				c.Status.Allocation.Devices.Results = append(c.Status.Allocation.Devices.Results, second)
			},
			wantDevices: 2,
		},
		"mixed domain and daemon-0 devices": {
			mutate: func(c *resourceapi.ResourceClaim) {
				c.Status.Allocation.Devices.Results = append(c.Status.Allocation.Devices.Results,
					resourceapi.DeviceRequestAllocationResult{
						Request: "daemon",
						Driver:  DriverName,
						Pool:    "node-1",
						Device:  "daemon-0",
					},
				)
			},
			wantDevices: 1,
		},
		"opaque config targeting driver": {
			mutate: func(c *resourceapi.ResourceClaim) {
				c.Status.Allocation.Devices.Config = []resourceapi.DeviceAllocationConfiguration{
					{
						Source: resourceapi.AllocationConfigSourceClaim,
						DeviceConfiguration: resourceapi.DeviceConfiguration{
							Opaque: &resourceapi.OpaqueDeviceConfiguration{Driver: DriverName},
						},
					},
				}
			},
			wantDevices: 1,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			claim := newDomainClaim("ns", "invalid-claim", "uid-inv", clique, "share-1")
			tc.mutate(claim)
			client := fake.NewClientset(newDomainSlice(clique), claim)
			// maxChannels=2 leaves only channel 1 so any leak fails probeFreeChannel below.
			mgr := newUnstartedDomainClaimManager(t, 2, client, []*resourceapi.ResourceSlice{newDomainSlice(clique)}, []*corev1.Node{newCliqueNode("node-1", clique)}, []*resourceapi.ResourceClaim{claim})

			require.NoError(t, mgr.reconcileKey(t.Context(), "ns/invalid-claim"))

			got, err := client.ResourceV1().ResourceClaims("ns").Get(t.Context(), "invalid-claim", metav1.GetOptions{})
			require.NoError(t, err)
			require.Len(t, got.Status.Devices, tc.wantDevices)
			for _, dev := range got.Status.Devices {
				cond := meta.FindStatusCondition(dev.Conditions, imex.ChannelRejectedCondition)
				require.NotNil(t, cond)
				require.Equal(t, metav1.ConditionTrue, cond.Status)
				require.Equal(t, "InvalidClaim", cond.Reason)
				require.Nil(t, dev.Data)
			}

			ch, err := probeFreeChannel(mgr, clique)
			require.NoError(t, err, "invalid claim must not consume an IMEX channel")
			require.Equal(t, 1, ch)

			// Once cached, the rejected claim must not mark any node active.
			require.NoError(t, mgr.claimInformer.GetStore().Update(got))
			require.Empty(t, mgr.activeNodes())
		})
	}
}

func TestDomainClaimManagerActiveNodes(t *testing.T) {
	const (
		cliqueA = "cluster-a.1"
		cliqueB = "cluster-b.2"
	)
	nodeA1 := newCliqueNode("node-a1", cliqueA)
	nodeA2 := newCliqueNode("node-a2", cliqueA)
	nodeB1 := newCliqueNode("node-b1", cliqueB)

	nilSelClaim := newDomainClaim("ns", "c-nil", "uid-nil", cliqueA, "s-nil")
	nilSelClaim.Status.Allocation.NodeSelector = nil

	unsupportedFieldClaim := newDomainClaim("ns", "c-weird", "uid-weird", cliqueA, "s-weird")
	unsupportedFieldClaim.Status.Allocation.NodeSelector = &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{MatchFields: []corev1.NodeSelectorRequirement{{Key: "spec.unschedulable", Operator: corev1.NodeSelectorOpIn, Values: []string{"false"}}}},
		},
	}

	singleNodeClaim := newDomainClaim("ns", "c-single", "uid-single", cliqueA, "s-single")
	singleNodeClaim.Status.Allocation.NodeSelector = &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{MatchFields: []corev1.NodeSelectorRequirement{{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a1"}}}},
		},
	}

	tests := map[string]struct {
		nodes      []*corev1.Node
		claims     []*resourceapi.ResourceClaim
		wantActive map[string]bool
	}{
		"expands clique nodeSelector and ignores daemon-0": {
			nodes: []*corev1.Node{nodeA1, nodeA2, nodeB1},
			claims: []*resourceapi.ResourceClaim{
				newDomainClaim("ns", "c-a", "uid-a", cliqueA, "s-a"),
				newDaemonClaim("driver-ns", "daemon-b", "uid-db", "node-b1"),
			},
			wantActive: map[string]bool{"node-a1": true, "node-a2": true},
		},
		"excludes rejected domain claims": {
			nodes:      []*corev1.Node{nodeA1},
			claims:     []*resourceapi.ResourceClaim{newRejectedDomainClaim("ns", "c-rej", "uid-rej", cliqueA, "s-rej", "NoFreeChannel")},
			wantActive: map[string]bool{},
		},
		"metadata.name scopes to single node": {
			nodes:      []*corev1.Node{nodeA1, nodeB1},
			claims:     []*resourceapi.ResourceClaim{singleNodeClaim},
			wantActive: map[string]bool{"node-a1": true},
		},
		"nil nodeSelector fails closed to all cached clique nodes": {
			nodes:      []*corev1.Node{nodeA1, nodeB1},
			claims:     []*resourceapi.ResourceClaim{nilSelClaim},
			wantActive: map[string]bool{"node-a1": true, "node-b1": true},
		},
		"nil nodeSelector with zero cached nodes emits sentinel": {
			claims:     []*resourceapi.ResourceClaim{nilSelClaim},
			wantActive: map[string]bool{activeDomainClaimSentinel: true},
		},
		"unsupported MatchFields fails closed to all cached clique nodes": {
			nodes:      []*corev1.Node{nodeA1, nodeB1},
			claims:     []*resourceapi.ResourceClaim{unsupportedFieldClaim},
			wantActive: map[string]bool{"node-a1": true, "node-b1": true},
		},
		"zero matched nodes emits sentinel": {
			nodes:      []*corev1.Node{nodeA1},
			claims:     []*resourceapi.ResourceClaim{newDomainClaim("ns", "c-orphan", "uid-orphan", "missing-clique.99", "s-orphan")},
			wantActive: map[string]bool{activeDomainClaimSentinel: true},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			mgr := newUnstartedDomainClaimManager(t, 16, fake.NewClientset(), nil, tc.nodes, tc.claims)
			require.Equal(t, tc.wantActive, mgr.activeNodes())
		})
	}
}

func TestActiveDomainClaimSentinelIgnoredByNodesLosingDaemons(t *testing.T) {
	nodeA1 := newCliqueNode("node-a1", "cluster-a.1")
	orphanClaim := newDomainClaim("ns", "c-orphan", "uid-orphan", "missing-clique.99", "s-orphan")
	mgr := newUnstartedDomainClaimManager(t, 16, fake.NewClientset(), nil, []*corev1.Node{nodeA1}, []*resourceapi.ResourceClaim{orphanClaim})

	cddsMgr := &ComputeDomainDaemonSetManager{channelClaimNodes: mgr.activeNodes}
	pods := []*corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "daemon-a1"}, Spec: corev1.PodSpec{NodeName: "node-a1"}}}
	spec := &corev1.PodSpec{NodeSelector: map[string]string{"other": "value"}}
	require.Empty(t, cddsMgr.nodesLosingDaemons(spec, pods, []*corev1.Node{nodeA1}))
}

func TestMatchDomainNodeSelector(t *testing.T) {
	nodes := []*corev1.Node{newCliqueNode("n1", "c1"), newCliqueNode("n2", "c2")}

	tests := map[string]struct {
		sel     *corev1.NodeSelector
		want    []string
		wantErr bool
	}{
		"nil selector": {
			wantErr: true,
		},
		"empty selector terms": {
			sel:     &corev1.NodeSelector{},
			wantErr: true,
		},
		"unsupported MatchFields key": {
			sel: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{MatchFields: []corev1.NodeSelectorRequirement{{Key: "spec.unschedulable", Operator: corev1.NodeSelectorOpIn, Values: []string{"false"}}}},
			}},
			wantErr: true,
		},
		"invalid operator": {
			sel: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: gpuCliqueNodeLabelKey, Operator: "Bogus", Values: []string{"c1"}}}},
			}},
			wantErr: true,
		},
		"label In matches clique node": {
			sel: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: gpuCliqueNodeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"c1"}}}},
			}},
			want: []string{"n1"},
		},
		"metadata.name matches specific node": {
			sel: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{MatchFields: []corev1.NodeSelectorRequirement{{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"n2"}}}},
			}},
			want: []string{"n2"},
		},
		"valid selector matching zero nodes": {
			sel: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: gpuCliqueNodeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"c99"}}}},
			}},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := matchDomainNodeSelector(tc.sel, nodes)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestDomainClaimManagerProcessNextItemSkipsCanceledContext(t *testing.T) {
	const clique = "cluster-stop.1"

	tests := map[string]struct {
		cancelBefore      bool
		wantStatusUpdates int32
	}{
		"canceled before reconcile": {cancelBefore: true, wantStatusUpdates: 0},
		"canceled mid-UpdateStatus": {cancelBefore: false, wantStatusUpdates: 1},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			claim := newDomainClaim("ns", "target", "uid-target", clique, "share-target")
			client := fake.NewClientset(newDomainSlice(clique), claim)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var statusUpdates atomic.Int32
			client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "status" {
					return false, nil, nil
				}
				statusUpdates.Add(1)
				cancel()
				return true, nil, context.Canceled
			})

			mgr := newUnstartedDomainClaimManager(t, 4, client, []*resourceapi.ResourceSlice{newDomainSlice(clique)}, nil, []*resourceapi.ResourceClaim{claim})
			mgr.queue.Add("ns/target")
			if tc.cancelBefore {
				cancel()
			}

			require.True(t, mgr.processNextItem(ctx))
			require.Equal(t, tc.wantStatusUpdates, statusUpdates.Load())
			require.Zero(t, mgr.queue.NumRequeues("ns/target"), "canceled context must not requeue with backoff")
		})
	}
}
