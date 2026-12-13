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
	"slices"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

const (
	domainClaimQueuePrefix = "domainclaim/"

	// activeDomainClaimSentinel is inserted into activeNodes() when an active
	// domain claim matches zero cached Nodes, keeping ComputeDomainDaemonSet
	// DeletionBlocked without matching any real Node name in nodesLosingDaemons.
	activeDomainClaimSentinel = "__active-domain-claim__"
)

// DomainClaimManager assigns unique IMEX channels in [1, imexMaxChannels) to
// ResourceClaims allocated a cluster-scoped "domain" device in mode: claim and
// reports active clique nodes to ComputeDomainDaemonSetManager.
type DomainClaimManager struct {
	config *ManagerConfig

	cancelContext context.CancelFunc
	started       atomic.Bool

	claimFactory  informers.SharedInformerFactory
	claimInformer cache.SharedIndexInformer

	nodeFactory  informers.SharedInformerFactory
	nodeInformer cache.SharedIndexInformer

	assigner *channelAssigner
}

// NewDomainClaimManager constructs a DomainClaimManager watching ResourceClaims
// and clique-labeled Nodes.
func NewDomainClaimManager(config *ManagerConfig) *DomainClaimManager {
	claimFactory := informers.NewSharedInformerFactory(config.clientsets.Core, informerResyncPeriod)
	nodeFactory := informers.NewSharedInformerFactoryWithOptions(
		config.clientsets.Core,
		informerResyncPeriod,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = gpuCliqueNodeLabelKey
		}),
	)

	maxChannels := config.imexMaxChannels
	if maxChannels <= 0 {
		maxChannels = imex.DefaultMaxChannels
	}

	return &DomainClaimManager{
		config:        config,
		claimFactory:  claimFactory,
		claimInformer: claimFactory.Resource().V1().ResourceClaims().Informer(),
		nodeFactory:   nodeFactory,
		nodeInformer:  nodeFactory.Core().V1().Nodes().Informer(),
		assigner:      newChannelAssigner(maxChannels),
	}
}

// Start syncs the Node and ResourceClaim informer caches, restores existing
// channel assignments from admitted domain claims, registers event handlers,
// and enqueues any pending domain claims.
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

	// Register event handlers before starting informers so every initial and
	// concurrent admitted claim is restored into m.assigner and no delete
	// between cache sync and handler registration can leak a channel.
	registration, err := m.claimInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			m.restoreClaimChannels(obj)
			if m.started.Load() {
				m.handleClaimAddOrUpdate(obj)
			}
		},
		UpdateFunc: func(_, newObj any) {
			m.restoreClaimChannels(newObj)
			if m.started.Load() {
				m.handleClaimAddOrUpdate(newObj)
			}
		},
		DeleteFunc: func(obj any) {
			m.handleClaimDelete(obj)
		},
	})
	if err != nil {
		return fmt.Errorf("error adding ResourceClaim event handler: %w", err)
	}

	m.nodeFactory.Start(ctx.Done())
	m.claimFactory.Start(ctx.Done())

	if !cache.WaitForCacheSync(ctx.Done(), m.nodeInformer.HasSynced, m.claimInformer.HasSynced, registration.HasSynced) {
		return fmt.Errorf("informer cache sync for DomainClaimManager failed")
	}

	m.started.Store(true)

	// Enqueue any already-allocated claims that were pending before startup.
	for _, obj := range m.claimInformer.GetStore().List() {
		m.handleClaimAddOrUpdate(obj)
	}

	return nil
}

// Stop shuts down the informers started by DomainClaimManager.
func (m *DomainClaimManager) Stop() error {
	if m.cancelContext != nil {
		m.cancelContext()
	}
	m.claimFactory.Shutdown()
	m.nodeFactory.Shutdown()
	return nil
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
	m.config.workQueue.EnqueueRawWithKey(key, domainClaimQueuePrefix+key, m.reconcileKey)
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

func (m *DomainClaimManager) reconcileKey(ctx context.Context, obj any) error {
	key, ok := obj.(string)
	if !ok {
		return fmt.Errorf("unexpected workqueue item type %T, expected string key", obj)
	}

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

	for i := range pending {
		decision, decideErr := m.decide(ctx, claim, &pending[i])
		if decideErr != nil {
			return decideErr
		}
		klog.V(2).Infof("Domain %s/%s for ResourceClaim %s/%s: %s (%s)", pending[i].Pool, pending[i].Device, claim.Namespace, claim.Name, decision.reason, decision.message)
		setChannelAdmissionCondition(claim, &pending[i], decision)
	}

	if _, err := m.config.clientsets.Core.ResourceV1().ResourceClaims(claim.Namespace).UpdateStatus(ctx, claim, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			m.assigner.Forget(claim.UID)
			return nil
		}
		// If the claim was deleted or recreated while reconcileKey was running,
		// handleClaimDelete may have fired before m.assigner.Assign ran; forget
		// the stale UID now so its channel cannot leak on a non-NotFound error.
		latestObj, stillExists, cacheErr := m.claimInformer.GetStore().GetByKey(key)
		if cacheErr == nil {
			if !stillExists {
				m.assigner.Forget(claim.UID)
				return nil
			}
			if latestClaim, ok := latestObj.(*resourceapi.ResourceClaim); ok && latestClaim.UID != claim.UID {
				m.assigner.Forget(claim.UID)
				return nil
			}
		}
		return fmt.Errorf("error updating ResourceClaim %s/%s status: %w", claim.Namespace, claim.Name, err)
	}
	return nil
}

func (m *DomainClaimManager) decide(ctx context.Context, claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) (admissionDecision, error) {
	clique, err := m.resolveClique(ctx, claim, result)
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

func (m *DomainClaimManager) driverName() string {
	if m.config != nil && m.config.driverName != "" {
		return m.config.driverName
	}
	return DriverName
}

// domainResults returns only allocations of the cluster-scoped "domain" device
// for this driver, strictly excluding node-local "daemon-0" claims so static
// daemon pods never trigger channel assignment or activeNodes() self-deadlocks.
func (m *DomainClaimManager) domainResults(claim *resourceapi.ResourceClaim) []resourceapi.DeviceRequestAllocationResult {
	if claim == nil || claim.Status.Allocation == nil {
		return nil
	}
	driver := m.driverName()
	var results []resourceapi.DeviceRequestAllocationResult
	for _, r := range claim.Status.Allocation.Devices.Results {
		if r.Driver == driver && r.Device == imex.DomainDeviceName {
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

// resolveClique determines the NVLink clique for an allocated domain claim:
// first from Allocation.NodeSelector's nvidia.com/gpu.clique expression, then
// from single-node metadata.name field selectors (multi-driver claims, falling
// back to a live Node Get on informer cache miss so transient API lag retries
// instead of permanently rejecting), and finally by matching result.Pool
// against cached clique-labeled Nodes.
func (m *DomainClaimManager) resolveClique(ctx context.Context, claim *resourceapi.ResourceClaim, result *resourceapi.DeviceRequestAllocationResult) (string, error) {
	if claim.Status.Allocation != nil && claim.Status.Allocation.NodeSelector != nil {
		var cliques []string
		for _, term := range claim.Status.Allocation.NodeSelector.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == gpuCliqueNodeLabelKey && expr.Operator == corev1.NodeSelectorOpIn && len(expr.Values) == 1 && expr.Values[0] != "" {
					if !slices.Contains(cliques, expr.Values[0]) {
						cliques = append(cliques, expr.Values[0])
					}
				}
			}
		}
		if len(cliques) == 1 {
			return cliques[0], nil
		}
		if len(cliques) > 1 {
			return "", nil
		}

		// Fallback for multi-driver claims pinned to a node via metadata.name.
		// Check all terms so conflicting cliques across terms are rejected.
		var fieldCliques []string
		for _, term := range claim.Status.Allocation.NodeSelector.NodeSelectorTerms {
			for _, field := range term.MatchFields {
				if field.Key == metav1.ObjectNameField && field.Operator == corev1.NodeSelectorOpIn && len(field.Values) == 1 && field.Values[0] != "" {
					clique, err := m.nodeClique(ctx, field.Values[0])
					if err != nil {
						return "", err
					}
					if clique != "" && !slices.Contains(fieldCliques, clique) {
						fieldCliques = append(fieldCliques, clique)
					}
				}
			}
		}
		if len(fieldCliques) == 1 {
			return fieldCliques[0], nil
		}
		if len(fieldCliques) > 1 {
			return "", nil
		}
	}

	// Fallback by matching result.Pool against cliques present on cached Nodes.
	var matched string
	for _, obj := range m.nodeInformer.GetStore().List() {
		node, ok := obj.(*corev1.Node)
		if !ok {
			continue
		}
		clique := node.Labels[gpuCliqueNodeLabelKey]
		if clique == "" {
			continue
		}
		if domainPoolName(clique) == result.Pool {
			if matched != "" && matched != clique {
				return "", nil
			}
			matched = clique
		}
	}
	return matched, nil
}

func (m *DomainClaimManager) nodeClique(ctx context.Context, nodeName string) (string, error) {
	if obj, exists, err := m.nodeInformer.GetStore().GetByKey(nodeName); err == nil && exists {
		if node, ok := obj.(*corev1.Node); ok {
			return node.Labels[gpuCliqueNodeLabelKey], nil
		}
	}
	if m.config == nil || m.config.clientsets.Core == nil {
		return "", nil
	}
	node, err := m.config.clientsets.Core.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("error getting Node %s for domain claim clique lookup: %w", nodeName, err)
	}
	return node.Labels[gpuCliqueNodeLabelKey], nil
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

		matched, unsupported := matchDomainNodeSelector(sel, nodes)
		if unsupported {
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

// matchDomainNodeSelector evaluates a corev1.NodeSelector against nodes reusing
// nodeSelectorOperators from computedomaindaemonset.go. It returns
// unsupported=true when any term contains an unsupported operator or
// MatchFields key so callers can fail closed.
func matchDomainNodeSelector(sel *corev1.NodeSelector, nodes []*corev1.Node) ([]string, bool) {
	if sel == nil || len(sel.NodeSelectorTerms) == 0 {
		return nil, true
	}

	type compiledTerm struct {
		labelSelector labels.Selector
		allowedNames  map[string]bool
		deniedNames   map[string]bool
	}

	terms := make([]compiledTerm, 0, len(sel.NodeSelectorTerms))
	for _, term := range sel.NodeSelectorTerms {
		ls := labels.NewSelector()
		for _, expr := range term.MatchExpressions {
			op, ok := nodeSelectorOperators[expr.Operator]
			if !ok {
				return nil, true
			}
			req, err := labels.NewRequirement(expr.Key, op, expr.Values)
			if err != nil {
				return nil, true
			}
			ls = ls.Add(*req)
		}

		var allowed, denied map[string]bool
		for _, field := range term.MatchFields {
			if field.Key != metav1.ObjectNameField {
				return nil, true
			}
			switch field.Operator {
			case corev1.NodeSelectorOpIn:
				next := make(map[string]bool, len(field.Values))
				for _, v := range field.Values {
					next[v] = true
				}
				if allowed == nil {
					allowed = next
				} else {
					for k := range allowed {
						if !next[k] {
							delete(allowed, k)
						}
					}
				}
			case corev1.NodeSelectorOpNotIn:
				if denied == nil {
					denied = make(map[string]bool, len(field.Values))
				}
				for _, v := range field.Values {
					denied[v] = true
				}
			default:
				return nil, true
			}
		}

		terms = append(terms, compiledTerm{
			labelSelector: ls,
			allowedNames:  allowed,
			deniedNames:   denied,
		})
	}

	var matched []string
	for _, node := range nodes {
		nodeLabels := labels.Set(node.Labels)
		for _, term := range terms {
			if !term.labelSelector.Matches(nodeLabels) {
				continue
			}
			if term.allowedNames != nil && !term.allowedNames[node.Name] {
				continue
			}
			if term.deniedNames != nil && term.deniedNames[node.Name] {
				continue
			}
			matched = append(matched, node.Name)
			break
		}
	}
	return matched, false
}
