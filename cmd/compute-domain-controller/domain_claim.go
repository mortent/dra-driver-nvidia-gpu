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
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

const (
	// slicePoolIndex indexes cluster-scoped ResourceSlices by spec.pool.name.
	slicePoolIndex = "pool"

	// activeDomainClaimSentinel is inserted into activeNodes() when an active
	// domain claim matches zero cached clique Nodes (for example if its clique's
	// nodes were deleted or during informer lag). ComputeDomainDaemonSetManager
	// uses the same channelClaimNodes() map for both DeletionBlocked
	// (len(map) > 0) and UpdateBlocked/nodesLosingDaemons (map[pod.NodeName]),
	// so the sentinel keeps DeletionBlocked true without affecting unrelated
	// nodes. Underscores are invalid in DNS-1123 Kubernetes Node names, so this
	// value can never collide with a real Node.
	activeDomainClaimSentinel = "__active-domain-claim__"
)

// DomainClaimManager assigns unique IMEX channels in [1, imexMaxChannels) to
// ResourceClaims allocated a cluster-scoped "domain" device in mode: claim and
// reports active clique nodes to ComputeDomainDaemonSetManager.
type DomainClaimManager struct {
	// config holds controller configuration, driver name, and clientsets.
	config *ManagerConfig

	// cancelContext cancels the informer and worker context created by Start
	// when Stop is called.
	cancelContext context.CancelFunc
	// waitGroup tracks the worker goroutine started by Start so Stop waits for
	// it to drain cleanly.
	waitGroup sync.WaitGroup

	// claimFactory and claimInformer watch all ResourceClaims across the
	// cluster to admit domain claims, restore channels on startup, and compute
	// activeNodes.
	claimFactory  informers.SharedInformerFactory
	claimInformer cache.SharedIndexInformer

	// nodeFactory and nodeInformer watch Nodes carrying the
	// nvidia.com/gpu.clique label for activeNodes evaluation.
	nodeFactory  informers.SharedInformerFactory
	nodeInformer cache.SharedIndexInformer

	// sliceFactory and sliceInformer watch cluster-scoped ResourceSlices for
	// this driver, indexed by spec.pool.name, so resolveClique reads the raw
	// cliqueID directly from the allocated device's attributes.
	sliceFactory  informers.SharedInformerFactory
	sliceInformer cache.SharedIndexInformer

	// queue holds <namespace>/<name> keys of ResourceClaims awaiting domain
	// channel admission.
	queue workqueue.TypedRateLimitingInterface[string]

	// assigner tracks per-clique IMEX channel reservations in memory, rebuilt
	// from admitted ResourceClaim statuses on startup.
	assigner *channelAssigner
}

// NewDomainClaimManager constructs a DomainClaimManager watching
// ResourceClaims, cluster-scoped ResourceSlices, and clique-labeled Nodes.
func NewDomainClaimManager(config *ManagerConfig) *DomainClaimManager {
	claimFactory := informers.NewSharedInformerFactory(config.clientsets.Core, informerResyncPeriod)
	nodeFactory := informers.NewSharedInformerFactoryWithOptions(
		config.clientsets.Core,
		informerResyncPeriod,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = gpuCliqueNodeLabelKey
		}),
	)
	sliceFactory := informers.NewSharedInformerFactoryWithOptions(
		config.clientsets.Core,
		informerResyncPeriod,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.FieldSelector = fmt.Sprintf("%s=%s,%s=",
				resourceapi.ResourceSliceSelectorDriver, config.driverName,
				resourceapi.ResourceSliceSelectorNodeName)
		}),
	)

	return &DomainClaimManager{
		config:        config,
		claimFactory:  claimFactory,
		claimInformer: claimFactory.Resource().V1().ResourceClaims().Informer(),
		nodeFactory:   nodeFactory,
		nodeInformer:  nodeFactory.Core().V1().Nodes().Informer(),
		sliceFactory:  sliceFactory,
		sliceInformer: sliceFactory.Resource().V1().ResourceSlices().Informer(),
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](5*time.Millisecond, 30*time.Second),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "compute-domain-claim"},
		),
		assigner: newChannelAssigner(config.imexMaxChannels),
	}
}

// Start registers the ResourceSlice pool indexer and ResourceClaim event
// handlers, syncs the Node, ResourceSlice, and ResourceClaim informer caches
// (restoring existing channel assignments before workers run), and starts the
// admission worker.
func (m *DomainClaimManager) Start(ctx context.Context) (rerr error) {
	ctx, cancel := context.WithCancel(ctx)
	m.cancelContext = cancel

	defer func() {
		if rerr != nil {
			if err := m.Stop(); err != nil {
				klog.Errorf("error stopping DomainClaimManager: %v", err)
			}
		}
	}()

	if err := m.sliceInformer.AddIndexers(cache.Indexers{
		slicePoolIndex: indexSliceByPool,
	}); err != nil {
		return fmt.Errorf("error adding ResourceSlice pool indexer: %w", err)
	}

	// Register event handlers before starting informers so every initial and
	// concurrent admitted claim is restored into m.assigner before the worker
	// starts draining m.queue, and no delete during sync can leak a channel.
	registration, err := m.claimInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			m.restoreClaimChannels(obj)
			m.handleClaimAddOrUpdate(obj)
		},
		UpdateFunc: func(oldObj, newObj any) {
			m.handleClaimUpdate(oldObj, newObj)
		},
		DeleteFunc: func(obj any) {
			m.handleClaimDelete(obj)
		},
	})
	if err != nil {
		return fmt.Errorf("error adding ResourceClaim event handler: %w", err)
	}

	m.nodeFactory.Start(ctx.Done())
	m.sliceFactory.Start(ctx.Done())
	m.claimFactory.Start(ctx.Done())

	if !cache.WaitForCacheSync(ctx.Done(), m.nodeInformer.HasSynced, m.sliceInformer.HasSynced, m.claimInformer.HasSynced, registration.HasSynced) {
		return fmt.Errorf("informer cache sync for DomainClaimManager failed")
	}

	m.waitGroup.Go(func() {
		for m.processNextItem(ctx) {
		}
	})

	return nil
}

// Stop shuts down the worker goroutine and informers started by
// DomainClaimManager.
func (m *DomainClaimManager) Stop() error {
	m.queue.ShutDown()
	if m.cancelContext != nil {
		m.cancelContext()
	}
	m.waitGroup.Wait()
	m.claimFactory.Shutdown()
	m.sliceFactory.Shutdown()
	m.nodeFactory.Shutdown()
	return nil
}

func (m *DomainClaimManager) processNextItem(ctx context.Context) bool {
	key, shutdown := m.queue.Get()
	if shutdown {
		return false
	}
	defer m.queue.Done(key)

	if ctx.Err() != nil {
		return true
	}
	if err := m.reconcileKey(ctx, key); err != nil {
		if ctx.Err() != nil {
			return true
		}
		klog.Errorf("Error reconciling domain ResourceClaim %s: %v", key, err)
		m.queue.AddRateLimited(key)
		return true
	}
	m.queue.Forget(key)
	return true
}

func (m *DomainClaimManager) handleClaimUpdate(oldObj, newObj any) {
	// If a claim was deleted and recreated with the same namespace/name during
	// an informer watch disconnect, client-go delivers an Update with a new UID
	// rather than Delete + Add. Forget the replaced UID before restoring or
	// handling newObj so its channel cannot leak.
	if oldClaim, ok := oldObj.(*resourceapi.ResourceClaim); ok {
		if newClaim, ok := newObj.(*resourceapi.ResourceClaim); ok && oldClaim.UID != newClaim.UID {
			m.assigner.Forget(oldClaim.UID)
		}
	}
	m.restoreClaimChannels(newObj)
	m.handleClaimAddOrUpdate(newObj)
}

func (m *DomainClaimManager) handleClaimAddOrUpdate(obj any) {
	claim, ok := obj.(*resourceapi.ResourceClaim)
	if !ok {
		return
	}
	if len(m.domainResults(claim)) == 0 {
		m.assigner.Forget(claim.UID)
		return
	}
	if len(m.pendingDomainResults(claim)) == 0 {
		return
	}
	key, err := cache.MetaNamespaceKeyFunc(claim)
	if err != nil {
		klog.Errorf("error computing key for ResourceClaim %s/%s: %v", claim.Namespace, claim.Name, err)
		return
	}
	m.queue.Add(key)
}

func (m *DomainClaimManager) handleClaimDelete(obj any) {
	claim, ok := obj.(*resourceapi.ResourceClaim)
	if !ok {
		tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return
		}
		claim, ok = tombstone.Obj.(*resourceapi.ResourceClaim)
		if !ok {
			return
		}
	}
	m.assigner.Forget(claim.UID)
}

func (m *DomainClaimManager) reconcileKey(ctx context.Context, key string) error {
	latest, exists, err := m.claimInformer.GetStore().GetByKey(key)
	if err != nil {
		return fmt.Errorf("error getting ResourceClaim %s from informer: %w", key, err)
	}
	if !exists {
		return nil
	}
	cached, ok := latest.(*resourceapi.ResourceClaim)
	if !ok {
		return fmt.Errorf("unexpected object %T in ResourceClaim informer", latest)
	}

	if len(m.domainResults(cached)) == 0 {
		m.assigner.Forget(cached.UID)
		return nil
	}

	claim := cached.DeepCopy()
	pending := m.pendingDomainResults(claim)
	if len(pending) == 0 {
		return nil
	}

	if _, err := imex.ValidateDomainClaimAllocation(m.config.driverName, claim.Status.Allocation); err != nil {
		// Reject invalid claims before assigning channels so claims that the
		// kubelet plugin will unconditionally reject (multiple domain requests,
		// mixed driver devices, or opaque configs) cannot hold IMEX channels.
		m.assigner.Forget(claim.UID)
		decision := rejectDecision("InvalidClaim", "%v", err)
		for i := range pending {
			klog.V(2).Infof("Domain %s/%s for ResourceClaim %s/%s: %s (%s)", pending[i].Pool, pending[i].Device, claim.Namespace, claim.Name, decision.reason, decision.message)
			setChannelAdmissionCondition(claim, &pending[i], decision)
		}
	} else {
		for i := range pending {
			decision, err := m.decide(ctx, claim, &pending[i])
			if err != nil {
				if m.forgetIfClaimReplaced(key, claim.UID) {
					return nil
				}
				return err
			}
			klog.V(2).Infof("Domain %s/%s for ResourceClaim %s/%s: %s (%s)", pending[i].Pool, pending[i].Device, claim.Namespace, claim.Name, decision.reason, decision.message)
			setChannelAdmissionCondition(claim, &pending[i], decision)
		}
	}

	if _, err := m.config.clientsets.Core.ResourceV1().ResourceClaims(claim.Namespace).UpdateStatus(ctx, claim, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			m.assigner.Forget(claim.UID)
			return nil
		}
		if m.forgetIfClaimReplaced(key, claim.UID) {
			return nil
		}
		return fmt.Errorf("error updating ResourceClaim %s/%s status: %w", claim.Namespace, claim.Name, err)
	}
	return nil
}

// forgetIfClaimReplaced checks whether key was deleted or recreated with a
// different UID in the informer cache while reconcileKey was running. If so,
// handleClaimDelete may have fired before m.assigner.Assign ran, so it forgets
// the stale UID now to prevent a channel leak on non-NotFound errors.
func (m *DomainClaimManager) forgetIfClaimReplaced(key string, claimUID types.UID) bool {
	latestObj, stillExists, err := m.claimInformer.GetStore().GetByKey(key)
	if err != nil {
		return false
	}
	if !stillExists {
		m.assigner.Forget(claimUID)
		return true
	}
	if latestClaim, ok := latestObj.(*resourceapi.ResourceClaim); ok && latestClaim.UID != claimUID {
		m.assigner.Forget(claimUID)
		return true
	}
	return false
}

func (m *DomainClaimManager) decide(ctx context.Context, claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) (admissionDecision, error) {
	clique, err := m.resolveClique(ctx, result)
	if err != nil {
		return admissionDecision{}, err
	}
	if clique == "" {
		return rejectDecision("UnknownClique", "cannot determine NVLink clique for domain pool %q", result.Pool), nil
	}
	key := domainChannelKey(clique, claim.UID, result)
	channel, err := m.assigner.Assign(key, claim.UID)
	if err != nil {
		return rejectDecision("NoFreeChannel", "%v", err), nil
	}
	return admitChannelDecision(imex.ChannelAllocation{
		Channel:    channel,
		IMEXDomain: clique,
	}), nil
}

func (m *DomainClaimManager) restoreClaimChannels(obj any) {
	claim, ok := obj.(*resourceapi.ResourceClaim)
	if !ok {
		return
	}
	for _, result := range m.domainResults(claim) {
		status := deviceStatus(claim, &result)
		if status == nil || !meta.IsStatusConditionTrue(status.Conditions, imex.ChannelAdmittedCondition) {
			continue
		}
		allocation, err := imex.DecodeDomainChannelAllocation(status.Data)
		if err != nil || allocation == nil {
			klog.Warningf("ResourceClaim %s/%s has invalid domain channel allocation for %s: %v", claim.Namespace, claim.Name, result.Device, err)
			continue
		}
		key := domainChannelKey(allocation.IMEXDomain, claim.UID, &result)
		m.assigner.Restore(key, allocation.Channel, claim.UID)
	}
}

// domainResults returns only allocations of the cluster-scoped "domain" device
// for this driver, strictly excluding node-local "daemon-0" claims so static
// daemon pods never trigger channel assignment or activeNodes() self-deadlocks.
func (m *DomainClaimManager) domainResults(claim *resourceapi.ResourceClaim) []resourceapi.DeviceRequestAllocationResult {
	if claim == nil || claim.Status.Allocation == nil {
		return nil
	}
	var results []resourceapi.DeviceRequestAllocationResult
	for _, r := range claim.Status.Allocation.Devices.Results {
		if r.Driver == m.config.driverName && r.Device == imex.DomainDeviceName {
			results = append(results, r)
		}
	}
	return results
}

func (m *DomainClaimManager) pendingDomainResults(claim *resourceapi.ResourceClaim) []resourceapi.DeviceRequestAllocationResult {
	var pending []resourceapi.DeviceRequestAllocationResult
	for _, result := range m.domainResults(claim) {
		status := deviceStatus(claim, &result)
		if status != nil && (meta.IsStatusConditionTrue(status.Conditions, imex.ChannelAdmittedCondition) ||
			meta.IsStatusConditionTrue(status.Conditions, imex.ChannelRejectedCondition)) {
			continue
		}
		pending = append(pending, result)
	}
	return pending
}

func domainChannelKey(clique string, claimUID types.UID, result *resourceapi.DeviceRequestAllocationResult) channelKey {
	share := string(ptr.Deref(result.ShareID, ""))
	if share == "" {
		share = result.Request
	}
	return channelKey{
		imexDomain:    clique,
		computeDomain: string(claimUID),
		template:      share,
	}
}

func indexSliceByPool(obj any) ([]string, error) {
	slice, ok := obj.(*resourceapi.ResourceSlice)
	if !ok || slice.Spec.Pool.Name == "" {
		return nil, nil
	}
	return []string{slice.Spec.Pool.Name}, nil
}

// resolveClique looks up the cluster-scoped ResourceSlice for result.Pool and
// returns the raw NVLink clique ID from the allocated device's cliqueID
// attribute. When the local informer cache misses, it falls back to a live API
// List so watch lag between claimInformer and sliceInformer does not
// permanently reject a valid claim as UnknownClique.
func (m *DomainClaimManager) resolveClique(ctx context.Context, result *resourceapi.DeviceRequestAllocationResult) (string, error) {
	if result.Pool == "" {
		return "", nil
	}
	objs, err := m.sliceInformer.GetIndexer().ByIndex(slicePoolIndex, result.Pool)
	if err != nil {
		klog.Errorf("Error looking up ResourceSlices for pool %s: %v", result.Pool, err)
	} else {
		var cached []*resourceapi.ResourceSlice
		for _, obj := range objs {
			if slice, ok := obj.(*resourceapi.ResourceSlice); ok {
				cached = append(cached, slice)
			}
		}
		if clique := m.cliqueFromSlices(cached, result); clique != "" {
			return clique, nil
		}
	}

	list, err := m.config.clientsets.Core.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{
		FieldSelector: fmt.Sprintf("%s=%s,%s=,%s=%s",
			resourceapi.ResourceSliceSelectorDriver, m.config.driverName,
			resourceapi.ResourceSliceSelectorNodeName,
			resourceapi.ResourceSliceSelectorPoolName, result.Pool),
	})
	if err != nil {
		return "", fmt.Errorf("error listing ResourceSlices for pool %s: %w", result.Pool, err)
	}
	live := make([]*resourceapi.ResourceSlice, len(list.Items))
	for i := range list.Items {
		live[i] = &list.Items[i]
	}
	return m.cliqueFromSlices(live, result), nil
}

func (m *DomainClaimManager) cliqueFromSlices(items []*resourceapi.ResourceSlice, result *resourceapi.DeviceRequestAllocationResult) string {
	var matched string
	for _, slice := range items {
		if slice.Spec.Driver != m.config.driverName || ptr.Deref(slice.Spec.NodeName, "") != "" || slice.Spec.Pool.Name != result.Pool {
			continue
		}
		for _, device := range slice.Spec.Devices {
			if device.Name != result.Device {
				continue
			}
			if clique := device.Attributes[imex.ChannelCliqueAttribute].StringValue; clique != nil && *clique != "" {
				if matched != "" && matched != *clique {
					return ""
				}
				matched = *clique
			}
		}
	}
	return matched
}

// activeNodes returns the set of cached clique-labeled Node names protected by
// active allocated domain claims for ComputeDomainDaemonSetManager's
// DeletionBlocked and UpdateBlocked checks.
//
// Fail-closed behavior:
//   - If an active claim has a nil NodeSelector or an unsupported selector term,
//     all cached clique Nodes are marked active (or activeDomainClaimSentinel if
//     no clique Nodes exist).
//   - If an active claim matches zero cached Nodes, activeDomainClaimSentinel is
//     included so DeletionBlocked remains true while nodesLosingDaemons() ignores
//     the sentinel.
func (m *DomainClaimManager) activeNodes() map[string]bool {
	var nodes []*corev1.Node
	for _, obj := range m.nodeInformer.GetStore().List() {
		if node, ok := obj.(*corev1.Node); ok {
			nodes = append(nodes, node)
		}
	}

	active := make(map[string]bool)
	markAllOrSentinel := func() {
		if len(nodes) == 0 {
			active[activeDomainClaimSentinel] = true
			return
		}
		for _, node := range nodes {
			active[node.Name] = true
		}
	}

	for _, obj := range m.claimInformer.GetStore().List() {
		claim, ok := obj.(*resourceapi.ResourceClaim)
		if !ok {
			continue
		}
		if !m.isDomainClaimActive(claim) {
			continue
		}

		sel := claim.Status.Allocation.NodeSelector
		if sel == nil {
			markAllOrSentinel()
			continue
		}

		matched, err := matchDomainNodeSelector(sel, nodes)
		if err != nil {
			klog.Warningf("ResourceClaim %s/%s has unsupported allocation nodeSelector (%v); marking all clique nodes active", claim.Namespace, claim.Name, err)
			markAllOrSentinel()
			continue
		}
		if len(matched) == 0 {
			active[activeDomainClaimSentinel] = true
			continue
		}
		for _, name := range matched {
			active[name] = true
		}
	}

	return active
}

func (m *DomainClaimManager) isDomainClaimActive(claim *resourceapi.ResourceClaim) bool {
	results := m.domainResults(claim)
	if len(results) == 0 {
		return false
	}
	for i := range results {
		status := deviceStatus(claim, &results[i])
		if status == nil || !meta.IsStatusConditionTrue(status.Conditions, imex.ChannelRejectedCondition) {
			return true
		}
	}
	return false
}

// matchDomainNodeSelector evaluates a corev1.NodeSelector against nodes using
// Kubernetes's nodeaffinity matcher. It returns an error when the selector is
// empty, invalid, or references a MatchFields key other than metadata.name
// (the only field populated by nodeaffinity) so callers can log and fail
// closed.
//
// TODO: podPlacedOn in computedomaindaemonset.go can also be simplified to use
// nodeaffinity.NewRequiredNodeAffinity now that k8s.io/component-helpers is
// vendored.
func matchDomainNodeSelector(sel *corev1.NodeSelector, nodes []*corev1.Node) ([]string, error) {
	if sel == nil || len(sel.NodeSelectorTerms) == 0 {
		return nil, fmt.Errorf("empty nodeSelector")
	}
	for _, term := range sel.NodeSelectorTerms {
		for _, field := range term.MatchFields {
			if field.Key != metav1.ObjectNameField {
				return nil, fmt.Errorf("unsupported matchFields key %q", field.Key)
			}
		}
	}
	ns, err := nodeaffinity.NewNodeSelector(sel)
	if err != nil {
		return nil, fmt.Errorf("invalid nodeSelector: %w", err)
	}
	var matched []string
	for _, node := range nodes {
		if ns.Match(node) {
			matched = append(matched, node.Name)
		}
	}
	return matched, nil
}
