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

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/flags"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/workqueue"
)

func newDomainClaim(ns, name, uid, clique, shareID string) *resourceapi.ResourceClaim {
	var sel *corev1.NodeSelector
	if clique != "" {
		sel = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{
							Key:      gpuCliqueNodeLabelKey,
							Operator: corev1.NodeSelectorOpIn,
							Values:   []string{clique},
						},
					},
				},
			},
		}
	}
	var share *types.UID
	if shareID != "" {
		s := types.UID(shareID)
		share = &s
	}
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      name,
			UID:       types.UID(uid),
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				NodeSelector: sel,
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{
							Request: "domain",
							Driver:  DriverName,
							Pool:    domainPoolName(clique),
							Device:  imex.DomainDeviceName,
							ShareID: share,
						},
					},
				},
			},
		},
	}
}

func newDaemonClaim(ns, name, uid, nodeName string) *resourceapi.ResourceClaim {
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      name,
			UID:       types.UID(uid),
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{
							Request: "daemon",
							Driver:  DriverName,
							Pool:    nodeName,
							Device:  "daemon-0",
						},
					},
				},
			},
		},
	}
}

func startDomainClaimTest(t *testing.T, maxChannels int, objs ...runtime.Object) (*DomainClaimManager, *fake.Clientset, context.CancelFunc) {
	t.Helper()
	client := fake.NewClientset(objs...)
	wq := workqueue.New(workqueue.DefaultControllerRateLimiter())
	mgr := NewDomainClaimManager(&ManagerConfig{
		driverName:      DriverName,
		imexMaxChannels: maxChannels,
		clientsets:      flags.ClientSets{Core: client},
		workQueue:       wq,
	})
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, mgr.Start(ctx))
	go wq.Run(ctx)
	t.Cleanup(func() {
		cancel()
		require.NoError(t, mgr.Stop())
	})
	return mgr, client, cancel
}

func TestDomainClaimManagerAdmitsAndExcludesDaemonClaims(t *testing.T) {
	const clique = "cluster-a.100"
	node1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-1",
			Labels: map[string]string{gpuCliqueNodeLabelKey: clique},
		},
	}
	daemonClaim := newDaemonClaim("driver-ns", "static-daemon-claim", "uid-daemon", "node-1")
	claim1 := newDomainClaim("ns-a", "pg-claim-1", "uid-1", clique, "share-1")
	claim2 := newDomainClaim("ns-b", "pg-claim-2", "uid-2", clique, "share-2")

	mgr, client, _ := startDomainClaimTest(t, 3, node1, daemonClaim, claim1, claim2)
	ctx := t.Context()

	// Wait for both domain claims to be admitted with distinct channels in [1, 3).
	var got1, got2 *imex.ChannelAllocation
	require.Eventually(t, func() bool {
		c1, err := client.ResourceV1().ResourceClaims("ns-a").Get(ctx, "pg-claim-1", metav1.GetOptions{})
		if err != nil || len(c1.Status.Devices) != 1 {
			return false
		}
		c2, err := client.ResourceV1().ResourceClaims("ns-b").Get(ctx, "pg-claim-2", metav1.GetOptions{})
		if err != nil || len(c2.Status.Devices) != 1 {
			return false
		}
		if !meta.IsStatusConditionTrue(c1.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition) ||
			!meta.IsStatusConditionTrue(c2.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition) {
			return false
		}
		var decErr error
		got1, decErr = imex.DecodeDomainChannelAllocation(c1.Status.Devices[0].Data)
		if decErr != nil || got1 == nil {
			return false
		}
		got2, decErr = imex.DecodeDomainChannelAllocation(c2.Status.Devices[0].Data)
		return decErr == nil && got2 != nil
	}, 2*time.Second, 10*time.Millisecond)

	require.Equal(t, clique, got1.IMEXDomain)
	require.Equal(t, clique, got2.IMEXDomain)
	require.NotEqual(t, got1.Channel, got2.Channel)
	require.Contains(t, []int{1, 2}, got1.Channel)
	require.Contains(t, []int{1, 2}, got2.Channel)

	// Static daemon-0 claim must NEVER get status written or hold a channel.
	dc, err := client.ResourceV1().ResourceClaims("driver-ns").Get(ctx, "static-daemon-claim", metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, dc.Status.Devices, "daemon-0 claim must be ignored by DomainClaimManager")

	// Third claim exhausts [1, 3) and must be rejected with ChannelRejected.
	claim3 := newDomainClaim("ns-c", "pg-claim-3", "uid-3", clique, "share-3")
	_, err = client.ResourceV1().ResourceClaims("ns-c").Create(ctx, claim3, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		c3, err := client.ResourceV1().ResourceClaims("ns-c").Get(ctx, "pg-claim-3", metav1.GetOptions{})
		return err == nil && len(c3.Status.Devices) == 1 &&
			meta.IsStatusConditionTrue(c3.Status.Devices[0].Conditions, imex.ChannelRejectedCondition)
	}, 2*time.Second, 10*time.Millisecond)

	// Deleting claim1 and claim2 leaves only daemon-0 + rejected claim3, so
	// activeNodes() must become empty (no daemon-0 DeletionBlocked deadlock).
	require.NoError(t, client.ResourceV1().ResourceClaims("ns-a").Delete(ctx, "pg-claim-1", metav1.DeleteOptions{}))
	require.NoError(t, client.ResourceV1().ResourceClaims("ns-b").Delete(ctx, "pg-claim-2", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		return len(mgr.activeNodes()) == 0
	}, 2*time.Second, 10*time.Millisecond)

	// After deletion, channels are freed and a new claim is admitted.
	claim4 := newDomainClaim("ns-d", "pg-claim-4", "uid-4", clique, "share-4")
	_, err = client.ResourceV1().ResourceClaims("ns-d").Create(ctx, claim4, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		c4, err := client.ResourceV1().ResourceClaims("ns-d").Get(ctx, "pg-claim-4", metav1.GetOptions{})
		return err == nil && len(c4.Status.Devices) == 1 &&
			meta.IsStatusConditionTrue(c4.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition)
	}, 2*time.Second, 10*time.Millisecond)
}

func TestDomainClaimManagerRestoreAndTombstone(t *testing.T) {
	const clique = "cluster-r.42"
	admitted := newDomainClaim("ns", "existing", "uid-existing", clique, "share-existing")
	encoded, err := imex.ChannelAllocation{Channel: 1, IMEXDomain: clique}.Encode()
	require.NoError(t, err)
	share := "share-existing"
	admitted.Status.Devices = []resourceapi.AllocatedDeviceStatus{
		{
			Driver:  DriverName,
			Pool:    domainPoolName(clique),
			Device:  imex.DomainDeviceName,
			ShareID: &share,
			Data:    encoded,
			Conditions: []metav1.Condition{
				{
					Type:   imex.ChannelAdmittedCondition,
					Status: metav1.ConditionTrue,
					Reason: "Admitted",
				},
			},
		},
	}

	fresh := newDomainClaim("ns", "fresh", "uid-fresh", clique, "share-fresh")
	// maxChannels=3 yields only valid channels {1, 2}, so channel 1 is the sole
	// channel freed when the tombstone is unwrapped.
	mgr, client, _ := startDomainClaimTest(t, 3, admitted, fresh)
	ctx := t.Context()

	// Fresh claim must receive channel 2 (not 1, which was restored on startup).
	var got *imex.ChannelAllocation
	require.Eventually(t, func() bool {
		c, err := client.ResourceV1().ResourceClaims("ns").Get(ctx, "fresh", metav1.GetOptions{})
		if err != nil || len(c.Status.Devices) != 1 || !meta.IsStatusConditionTrue(c.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition) {
			return false
		}
		got, err = imex.DecodeDomainChannelAllocation(c.Status.Devices[0].Data)
		return err == nil && got != nil
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, 2, got.Channel)

	// Channels {1, 2} are both occupied before tombstone deletion.
	_, err = mgr.assigner.Assign(channelKey{imexDomain: clique, computeDomain: "uid-probe", template: "probe"}, "uid-probe")
	require.Error(t, err, "all channels in [1, 3) must be occupied before tombstone unwrapping")

	// Unwrapping DeletedFinalStateUnknown in handleClaimDelete must free channel 1.
	mgr.handleClaimDelete(cache.DeletedFinalStateUnknown{
		Key: "ns/existing",
		Obj: admitted,
	})
	ch, err := mgr.assigner.Assign(channelKey{imexDomain: clique, computeDomain: "uid-probe", template: "probe"}, "uid-probe")
	require.NoError(t, err)
	require.Equal(t, 1, ch, "tombstone unwrapping must specifically free channel 1")

	// Verify UpdateFunc restores newly observed admitted claims (e.g. an
	// in-flight status write from a previous leader during failover) without
	// re-reconciling or overwriting the existing status entry.
	mgr.assigner.Forget("uid-probe")
	unallocatedLater := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns",
			Name:      "later",
			UID:       "uid-later",
		},
	}
	_, err = client.ResourceV1().ResourceClaims("ns").Create(ctx, unallocatedLater, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, exists, getErr := mgr.claimInformer.GetStore().GetByKey("ns/later")
		return getErr == nil && exists
	}, 2*time.Second, 5*time.Millisecond)

	laterAdmitted := newDomainClaim("ns", "later", "uid-later", clique, "share-later")
	laterShare := "share-later"
	laterEncoded, err := imex.ChannelAllocation{Channel: 1, IMEXDomain: clique}.Encode()
	require.NoError(t, err)
	laterAdmitted.Status.Devices = []resourceapi.AllocatedDeviceStatus{
		{
			Driver:  DriverName,
			Pool:    domainPoolName(clique),
			Device:  imex.DomainDeviceName,
			ShareID: &laterShare,
			Data:    laterEncoded,
			Conditions: []metav1.Condition{
				{
					Type:    imex.ChannelAdmittedCondition,
					Status:  metav1.ConditionTrue,
					Reason:  "Admitted",
					Message: "from-previous-leader",
				},
			},
		},
	}
	_, err = client.ResourceV1().ResourceClaims("ns").UpdateStatus(ctx, laterAdmitted, metav1.UpdateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, assignErr := mgr.assigner.Assign(channelKey{imexDomain: clique, computeDomain: "uid-check", template: "check"}, "uid-check")
		if assignErr == nil {
			mgr.assigner.Forget("uid-check")
			return false
		}
		return true
	}, 2*time.Second, 10*time.Millisecond, "UpdateFunc must restore channel 1 from late-arriving admitted claim")

	gotLater, err := client.ResourceV1().ResourceClaims("ns").Get(ctx, "later", metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, gotLater.Status.Devices, 1, "already-admitted claim must not be re-reconciled")
	require.Equal(t, "from-previous-leader", gotLater.Status.Devices[0].Conditions[0].Message)
}

func TestDomainClaimManagerConflictRefetchAndNoLeakOnNotFound(t *testing.T) {
	t.Run("409 conflict refetches updated ResourceVersion from informer", func(t *testing.T) {
		const clique = "cluster-c.7"
		claim := newDomainClaim("ns", "conflict-claim", "uid-c", clique, "share-c")
		claim.ResourceVersion = "1"
		client := fake.NewClientset(claim)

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

		wq := workqueue.New(workqueue.DefaultControllerRateLimiter())
		mgr := NewDomainClaimManager(&ManagerConfig{
			driverName:      DriverName,
			imexMaxChannels: 4,
			clientsets:      flags.ClientSets{Core: client},
			workQueue:       wq,
		})
		ctx, cancel := context.WithCancel(t.Context())
		require.NoError(t, mgr.Start(ctx))
		go wq.Run(ctx)
		defer func() {
			cancel()
			require.NoError(t, mgr.Stop())
		}()

		// Wait for the first UpdateStatus attempt to hit 409, then apply the
		// concurrent server-side ResourceVersion bump outside the reactor.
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

		require.Eventually(t, func() bool {
			c, err := client.ResourceV1().ResourceClaims("ns").Get(ctx, "conflict-claim", metav1.GetOptions{})
			return err == nil && len(c.Status.Devices) == 1 &&
				meta.IsStatusConditionTrue(c.Status.Devices[0].Conditions, imex.ChannelAdmittedCondition)
		}, 2*time.Second, 10*time.Millisecond)
		require.GreaterOrEqual(t, conflictAttempts.Load(), int32(2))
		require.Equal(t, "2", succeededRV.Load(), "retry must re-fetch and submit the updated ResourceVersion")
	})

	t.Run("404 NotFound on UpdateStatus forgets channel without leaking", func(t *testing.T) {
		const clique = "cluster-nf.1"
		claim := newDomainClaim("ns", "gone-claim", "uid-gone", clique, "share-gone")
		client := fake.NewClientset(claim)

		var sawNotFound atomic.Bool
		client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() != "status" {
				return false, nil, nil
			}
			sawNotFound.Store(true)
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "resource.k8s.io", Resource: "resourceclaims"}, "gone-claim")
		})

		wq := workqueue.New(workqueue.DefaultControllerRateLimiter())
		mgr := NewDomainClaimManager(&ManagerConfig{
			driverName:      DriverName,
			imexMaxChannels: 2, // Only channel 1 exists.
			clientsets:      flags.ClientSets{Core: client},
			workQueue:       wq,
		})
		ctx, cancel := context.WithCancel(t.Context())
		require.NoError(t, mgr.Start(ctx))
		go wq.Run(ctx)
		defer func() {
			cancel()
			require.NoError(t, mgr.Stop())
		}()

		require.Eventually(t, sawNotFound.Load, 2*time.Second, 10*time.Millisecond)
		// Channel 1 must be free after NotFound triggered Forget().
		require.Eventually(t, func() bool {
			ch, err := mgr.assigner.Assign(channelKey{imexDomain: clique, computeDomain: "uid-probe", template: "probe"}, "uid-probe")
			if err != nil {
				return false
			}
			mgr.assigner.Forget("uid-probe")
			return ch == 1
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("non-NotFound error after concurrent delete or recreate forgets stale UID", func(t *testing.T) {
		const clique = "cluster-race.1"
		oldClaim := newDomainClaim("ns", "reused-name", "uid-old", clique, "share-old")
		client := fake.NewClientset(oldClaim)

		wq := workqueue.New(workqueue.DefaultControllerRateLimiter())
		mgr := NewDomainClaimManager(&ManagerConfig{
			driverName:      DriverName,
			imexMaxChannels: 2, // Only channel 1 exists.
			clientsets:      flags.ClientSets{Core: client},
			workQueue:       wq,
		})
		// Populate store directly without starting workers so we can deterministically
		// simulate the delete-and-recreate window during UpdateStatus.
		require.NoError(t, mgr.claimInformer.GetStore().Add(oldClaim))

		client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() != "status" {
				return false, nil, nil
			}
			// Replace cached entry with a recreated claim carrying a new UID before
			// returning 409 Conflict.
			recreated := newDomainClaim("ns", "reused-name", "uid-new", clique, "share-new")
			_ = mgr.claimInformer.GetStore().Update(recreated)
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "resource.k8s.io", Resource: "resourceclaims"}, "reused-name", nil)
		})

		require.NoError(t, mgr.reconcileKey(t.Context(), "ns/reused-name"))
		ch, err := mgr.assigner.Assign(channelKey{imexDomain: clique, computeDomain: "uid-probe", template: "probe"}, "uid-probe")
		require.NoError(t, err, "stale UID channel must be forgotten when cache shows recreated UID")
		require.Equal(t, 1, ch)
	})
}

func TestDomainClaimManagerActiveNodesAndSentinel(t *testing.T) {
	const (
		cliqueA = "cluster-a.1"
		cliqueB = "cluster-b.2"
	)
	nodeA1 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a1", Labels: map[string]string{gpuCliqueNodeLabelKey: cliqueA}}}
	nodeA2 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a2", Labels: map[string]string{gpuCliqueNodeLabelKey: cliqueA}}}
	nodeB1 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b1", Labels: map[string]string{gpuCliqueNodeLabelKey: cliqueB}}}

	t.Run("expands clique nodeSelector to matching nodes only", func(t *testing.T) {
		claimA := newDomainClaim("ns", "c-a", "uid-a", cliqueA, "s-a")
		daemonB := newDaemonClaim("driver-ns", "daemon-b", "uid-db", "node-b1")
		mgr, _, _ := startDomainClaimTest(t, 16, nodeA1, nodeA2, nodeB1, claimA, daemonB)

		active := mgr.activeNodes()
		require.Equal(t, map[string]bool{"node-a1": true, "node-a2": true}, active)
	})

	t.Run("nil nodeSelector fails closed to all cached clique nodes", func(t *testing.T) {
		nilSelClaim := newDomainClaim("ns", "c-nil", "uid-nil", cliqueA, "s-nil")
		nilSelClaim.Status.Allocation.NodeSelector = nil
		mgr, _, _ := startDomainClaimTest(t, 16, nodeA1, nodeB1, nilSelClaim)

		active := mgr.activeNodes()
		require.Equal(t, map[string]bool{"node-a1": true, "node-b1": true}, active)
	})

	t.Run("zero matched nodes emits sentinel ignored by nodesLosingDaemons", func(t *testing.T) {
		orphanClaim := newDomainClaim("ns", "c-orphan", "uid-orphan", "missing-clique.99", "s-orphan")
		mgr, _, _ := startDomainClaimTest(t, 16, nodeA1, orphanClaim)

		active := mgr.activeNodes()
		require.True(t, active[activeDomainClaimSentinel], "sentinel must keep DeletionBlocked true")
		require.False(t, active["node-a1"])

		// Verify ComputeDomainDaemonSetManager.nodesLosingDaemons ignores the sentinel.
		cddsMgr := &ComputeDomainDaemonSetManager{
			channelClaimNodes: mgr.activeNodes,
		}
		pods := []*corev1.Pod{
			{ObjectMeta: metav1.ObjectMeta{Name: "daemon-a1"}, Spec: corev1.PodSpec{NodeName: "node-a1"}},
		}
		spec := &corev1.PodSpec{
			NodeSelector: map[string]string{"other": "value"},
		}
		require.Empty(t, cddsMgr.nodesLosingDaemons(spec, pods, []*corev1.Node{nodeA1}))
	})

	t.Run("unsupported MatchFields fails closed to all cached clique nodes", func(t *testing.T) {
		weirdClaim := newDomainClaim("ns", "c-weird", "uid-weird", cliqueA, "s-weird")
		weirdClaim.Status.Allocation.NodeSelector = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: "spec.unschedulable", Operator: corev1.NodeSelectorOpIn, Values: []string{"false"}},
					},
				},
			},
		}
		mgr, _, _ := startDomainClaimTest(t, 16, nodeA1, nodeB1, weirdClaim)

		active := mgr.activeNodes()
		require.Equal(t, map[string]bool{"node-a1": true, "node-b1": true}, active)
	})

	t.Run("metadata.name single-node claim resolves clique from cached node", func(t *testing.T) {
		multiDriver := newDomainClaim("ns", "c-multi", "uid-multi", cliqueA, "s-multi")
		multiDriver.Status.Allocation.NodeSelector = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a1"}},
					},
				},
			},
		}
		mgr, _, _ := startDomainClaimTest(t, 16, nodeA1, nodeB1, multiDriver)
		gotClique, err := mgr.resolveClique(t.Context(), multiDriver, &multiDriver.Status.Allocation.Devices.Results[0])
		require.NoError(t, err)
		require.Equal(t, cliqueA, gotClique)
		require.Equal(t, map[string]bool{"node-a1": true}, mgr.activeNodes())
	})

	t.Run("metadata.name falls back to live Node Get on cache miss and rejects conflicting cliques", func(t *testing.T) {
		nodeUncached := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-live", Labels: map[string]string{gpuCliqueNodeLabelKey: cliqueA}}}
		client := fake.NewClientset(nodeUncached, nodeB1)
		mgr := NewDomainClaimManager(&ManagerConfig{
			driverName:      DriverName,
			imexMaxChannels: 16,
			clientsets:      flags.ClientSets{Core: client},
			workQueue:       workqueue.New(workqueue.DefaultControllerRateLimiter()),
		})
		// Store is intentionally empty so resolveClique must fall back to live Nodes().Get.
		claim := newDomainClaim("ns", "c-live", "uid-live", cliqueA, "s-live")
		claim.Status.Allocation.NodeSelector = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-live"}},
					},
				},
			},
		}
		gotClique, err := mgr.resolveClique(t.Context(), claim, &claim.Status.Allocation.Devices.Results[0])
		require.NoError(t, err)
		require.Equal(t, cliqueA, gotClique)

		// Conflicting MatchFields across terms must return empty clique (UnknownClique).
		conflict := newDomainClaim("ns", "c-conflict", "uid-conf", cliqueA, "s-conf")
		conflict.Status.Allocation.NodeSelector = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-live"}},
					},
				},
				{
					MatchFields: []corev1.NodeSelectorRequirement{
						{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-b1"}},
					},
				},
			},
		}
		gotClique, err = mgr.resolveClique(t.Context(), conflict, &conflict.Status.Allocation.Devices.Results[0])
		require.NoError(t, err)
		require.Empty(t, gotClique)

		// Transient API error on live Get must propagate so reconcileKey retries instead of permanently rejecting.
		client.PrependReactor("get", "nodes", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(context.DeadlineExceeded)
		})
		_, err = mgr.resolveClique(t.Context(), claim, &claim.Status.Allocation.Devices.Results[0])
		require.Error(t, err)
	})

	t.Run("pool-name fallback and UnknownClique rejection", func(t *testing.T) {
		const rawClique = "Cluster_Fallback.9"
		nodeFallback := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-fb", Labels: map[string]string{gpuCliqueNodeLabelKey: rawClique}}}
		poolClaim := newDomainClaim("ns", "c-pool", "uid-pool", rawClique, "s-pool")
		poolClaim.Status.Allocation.NodeSelector = nil

		unknownClaim := newDomainClaim("ns", "c-unknown", "uid-unk", "no-such-clique.0", "s-unk")
		unknownClaim.Status.Allocation.NodeSelector = nil

		mgr, client, _ := startDomainClaimTest(t, 16, nodeFallback, poolClaim, unknownClaim)
		ctx := t.Context()

		gotClique, err := mgr.resolveClique(ctx, poolClaim, &poolClaim.Status.Allocation.Devices.Results[0])
		require.NoError(t, err)
		require.Equal(t, rawClique, gotClique)

		// UnknownClique claim must be rejected with ChannelRejected(Reason=UnknownClique).
		require.Eventually(t, func() bool {
			c, getErr := client.ResourceV1().ResourceClaims("ns").Get(ctx, "c-unknown", metav1.GetOptions{})
			if getErr != nil || len(c.Status.Devices) != 1 {
				return false
			}
			cond := meta.FindStatusCondition(c.Status.Devices[0].Conditions, imex.ChannelRejectedCondition)
			return cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason == "UnknownClique"
		}, 2*time.Second, 10*time.Millisecond)
	})
}

func TestMatchDomainNodeSelectorEmptySliceFailsClosed(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{gpuCliqueNodeLabelKey: "c1"}}}
	_, unsupported := matchDomainNodeSelector(&corev1.NodeSelector{}, []*corev1.Node{node})
	require.True(t, unsupported)

	matched, unsupported := matchDomainNodeSelector(&corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{
				MatchExpressions: []corev1.NodeSelectorRequirement{
					{Key: gpuCliqueNodeLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"c1"}},
				},
			},
		},
	}, []*corev1.Node{node})
	require.False(t, unsupported)
	require.Equal(t, []string{"n1"}, matched)
}
