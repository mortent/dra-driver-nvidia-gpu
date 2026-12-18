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
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

const (
	// domainDeviceType is the type attribute of imex.DomainDeviceName.
	domainDeviceType = "domain"

	// domainPoolPrefix prefixes the ResourcePool name of each cluster-scoped
	// per-clique ResourceSlice.
	domainPoolPrefix = "nvlink-domain-"

	// domainSliceSyncKey is the single workqueue key used to coalesce Node
	// clique changes into a pool reconciliation.
	domainSliceSyncKey = "sync"
)

// DomainSliceManager publishes one cluster-scoped ResourceSlice per NVLink
// clique observed on Nodes labeled with nvidia.com/gpu.clique.
type DomainSliceManager struct {
	// config holds controller configuration, driver name, and Kubernetes clientsets.
	config *ManagerConfig

	// syncDelay overrides resourceslice.Options.SyncDelay in tests.
	syncDelay *time.Duration

	// waitGroup tracks the background sync worker goroutine so Stop can drain it.
	waitGroup sync.WaitGroup
	// cancelContext cancels the context passed to nodeFactory, sliceController,
	// and the sync worker when Stop is called.
	cancelContext context.CancelFunc

	// nodeFactory owns the label-filtered Node informer lifecycle.
	nodeFactory informers.SharedInformerFactory
	// nodeInformer caches Nodes carrying the nvidia.com/gpu.clique label.
	nodeInformer cache.SharedIndexInformer

	// queue coalesces Node clique events into a single key for the sync worker.
	queue workqueue.TypedInterface[string]

	// sliceController publishes and reconciles the cluster-scoped per-clique
	// ResourceSlices. Initialized in Start before launching the sync worker and
	// stopped in Stop after waitGroup.Wait returns.
	sliceController *resourceslice.Controller
	// lastCliques tracks the last set of clique IDs pushed to sliceController
	// to suppress no-op updates. Owned exclusively by the single sync worker
	// after Start initializes it.
	lastCliques map[string]struct{}
}

// NewDomainSliceManager constructs a DomainSliceManager watching Nodes carrying
// the nvidia.com/gpu.clique label.
func NewDomainSliceManager(config *ManagerConfig) *DomainSliceManager {
	nodeFactory := informers.NewSharedInformerFactoryWithOptions(
		config.clientsets.Core,
		informerResyncPeriod,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = gpuCliqueNodeLabelKey
		}),
	)

	return &DomainSliceManager{
		config:       config,
		nodeFactory:  nodeFactory,
		nodeInformer: nodeFactory.Core().V1().Nodes().Informer(),
		queue: workqueue.NewTypedWithConfig(workqueue.TypedQueueConfig[string]{
			Name: "compute-domain-slice",
		}),
	}
}

// Start syncs the Node informer cache, pre-seeds initial clique pools into the
// DRA resourceslice controller to prevent startup slice wipes, and starts the
// sync worker goroutine watching for clique membership changes.
func (m *DomainSliceManager) Start(ctx context.Context) (rerr error) {
	ctx, cancel := context.WithCancel(ctx)
	m.cancelContext = cancel

	defer func() {
		if rerr != nil {
			if err := m.Stop(); err != nil {
				klog.Errorf("error stopping DomainSliceManager: %v", err)
			}
		}
	}()

	_, err := m.nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			m.queue.Add(domainSliceSyncKey)
		},
		UpdateFunc: func(oldObj, newObj any) {
			oldNode, oldOK := oldObj.(*corev1.Node)
			newNode, newOK := newObj.(*corev1.Node)
			if oldOK && newOK && oldNode.Labels[gpuCliqueNodeLabelKey] == newNode.Labels[gpuCliqueNodeLabelKey] {
				return
			}
			m.queue.Add(domainSliceSyncKey)
		},
		DeleteFunc: func(obj any) {
			m.queue.Add(domainSliceSyncKey)
		},
	})
	if err != nil {
		return fmt.Errorf("error adding Node event handler: %w", err)
	}

	m.nodeFactory.Start(ctx.Done())

	if !cache.WaitForCacheSync(ctx.Done(), m.nodeInformer.HasSynced) {
		return fmt.Errorf("informer cache sync for Nodes failed")
	}

	// Compute initial pools from the synced Node cache before starting the
	// resourceslice controller so existing cluster slices are never wiped
	// during controller restarts.
	initialCliques := m.collectCliques()
	initialResources := buildDomainDriverResources(initialCliques)

	ctrl, err := resourceslice.StartController(ctx, resourceslice.Options{
		DriverName: m.config.driverName,
		KubeClient: m.config.clientsets.Core,
		// Owner is nil so the controller publishes cluster-scoped slices
		// (spec.nodeName="" with spec.nodeSelector), keeping them disjoint
		// from kubelet-plugin node-scoped slices. Without a cluster-scoped
		// OwnerReference, slices are not garbage-collected on uninstall or
		// mode switch.
		Owner:     nil,
		Resources: initialResources,
		SyncDelay: m.syncDelay,
		ErrorHandler: func(_ context.Context, err error, msg string) {
			var dropped *resourceslice.DroppedFieldsError
			if errors.As(err, &dropped) {
				klog.Errorf("DomainSliceManager ResourceSlice fields dropped (%s): %v", msg, dropped)
				return
			}
			klog.Errorf("DomainSliceManager ResourceSlice error (%s): %v", msg, err)
		},
	})
	if err != nil {
		return fmt.Errorf("error starting resourceslice controller: %w", err)
	}

	m.sliceController = ctrl
	m.lastCliques = initialCliques

	m.waitGroup.Go(func() {
		for m.processNextItem(ctx) {
		}
	})

	klog.Infof("DomainSliceManager started with %d NVLink clique pool(s)", len(initialCliques))
	return nil
}

// Stop shuts down the sync worker, resourceslice controller, and Node informer.
func (m *DomainSliceManager) Stop() error {
	m.queue.ShutDown()
	if m.cancelContext != nil {
		m.cancelContext()
	}

	m.waitGroup.Wait()

	if m.sliceController != nil {
		m.sliceController.Stop()
		m.sliceController = nil
	}

	m.nodeFactory.Shutdown()
	return nil
}

func (m *DomainSliceManager) processNextItem(ctx context.Context) bool {
	key, shutdown := m.queue.Get()
	if shutdown {
		return false
	}
	defer m.queue.Done(key)

	if ctx.Err() != nil {
		return true
	}
	m.syncPools()
	return true
}

func (m *DomainSliceManager) syncPools() {
	cliques := m.collectCliques()
	if maps.Equal(cliques, m.lastCliques) {
		return
	}
	m.lastCliques = cliques
	m.sliceController.Update(buildDomainDriverResources(cliques))
}

func (m *DomainSliceManager) collectCliques() map[string]struct{} {
	cliques := make(map[string]struct{})
	for _, obj := range m.nodeInformer.GetStore().List() {
		node, ok := obj.(*corev1.Node)
		if !ok {
			continue
		}
		if clique := node.Labels[gpuCliqueNodeLabelKey]; clique != "" {
			cliques[clique] = struct{}{}
		}
	}
	return cliques
}

func buildDomainDriverResources(cliques map[string]struct{}) *resourceslice.DriverResources {
	pools := make(map[string]resourceslice.Pool, len(cliques))
	for clique := range cliques {
		poolName := domainPoolName(clique)
		pools[poolName] = resourceslice.Pool{
			NodeSelector: &corev1.NodeSelector{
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
			},
			Slices: []resourceslice.Slice{
				{
					Devices: []resourceapi.Device{
						{
							Name:                     imex.DomainDeviceName,
							AllowMultipleAllocations: ptr.To(true),
							Attributes: map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
								"type": {
									StringValue: ptr.To(domainDeviceType),
								},
								imex.ChannelCliqueAttribute: {
									StringValue: ptr.To(clique),
								},
							},
						},
					},
				},
			},
		}
	}
	return &resourceslice.DriverResources{Pools: pools}
}

// domainPoolName builds a valid DNS-1123 subdomain ResourcePool name for an
// NVLink clique label value. If the raw value is already valid with the prefix
// (true for all NVML <uuid>.<id> cliques), it is used verbatim; otherwise it
// falls back to a deterministic SHA-256 hash.
func domainPoolName(clique string) string {
	raw := domainPoolPrefix + clique
	if len(validation.IsDNS1123Subdomain(raw)) == 0 {
		return raw
	}
	sum := sha256.Sum256([]byte(clique))
	return fmt.Sprintf("%s%x", domainPoolPrefix, sum[:8])
}
