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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
)

// DomainSliceManager publishes one cluster-scoped ResourceSlice per NVLink
// clique observed on Nodes labeled with nvidia.com/gpu.clique.
type DomainSliceManager struct {
	config *ManagerConfig

	// syncDelay overrides resourceslice.Options.SyncDelay in tests.
	syncDelay *time.Duration

	cancelContext context.CancelFunc

	nodeFactory  informers.SharedInformerFactory
	nodeInformer cache.SharedIndexInformer

	mu              sync.Mutex
	sliceController *resourceslice.Controller
	lastCliques     map[string]struct{}

	// Counters used by tests to assert UpdateFunc short-circuiting and
	// maps.Equal suppression independently of resourceslice.Controller.
	syncCalls   atomic.Int32
	updateCalls atomic.Int32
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
	}
}

// Start syncs the Node informer cache, pre-seeds initial clique pools into the
// DRA resourceslice controller to prevent startup slice wipes, and watches for
// clique membership changes.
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
			m.syncPools()
		},
		UpdateFunc: func(oldObj, newObj any) {
			oldNode, oldOK := oldObj.(*corev1.Node)
			newNode, newOK := newObj.(*corev1.Node)
			if oldOK && newOK && oldNode.Labels[gpuCliqueNodeLabelKey] == newNode.Labels[gpuCliqueNodeLabelKey] {
				return
			}
			m.syncPools()
		},
		DeleteFunc: func(obj any) {
			m.syncPools()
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
		Owner:      nil,
		Resources:  initialResources,
		SyncDelay:  m.syncDelay,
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

	m.mu.Lock()
	m.sliceController = ctrl
	m.lastCliques = initialCliques
	// Re-sync once under lock to pick up any Node event between initial
	// collection and controller registration.
	m.syncPoolsLocked()
	m.mu.Unlock()

	klog.Infof("DomainSliceManager started with %d NVLink clique pool(s)", len(initialCliques))
	return nil
}

// Stop shuts down the resourceslice controller and Node informer.
func (m *DomainSliceManager) Stop() error {
	if m.cancelContext != nil {
		m.cancelContext()
	}

	m.mu.Lock()
	ctrl := m.sliceController
	m.sliceController = nil
	m.mu.Unlock()

	if ctrl != nil {
		ctrl.Stop()
	}

	m.nodeFactory.Shutdown()
	return nil
}

func (m *DomainSliceManager) syncPools() {
	m.syncCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncPoolsLocked()
}

func (m *DomainSliceManager) syncPoolsLocked() {
	if m.sliceController == nil {
		return
	}
	cliques := m.collectCliques()
	if maps.Equal(cliques, m.lastCliques) {
		return
	}
	m.lastCliques = cliques
	m.updateCalls.Add(1)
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
									StringValue: ptr.To(imex.DomainDeviceType),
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
// NVLink clique label value. If the raw value is already valid with the prefix,
// it is used verbatim; otherwise it is normalized and suffixed with a short
// deterministic hash to prevent collisions across distinct raw values.
func domainPoolName(clique string) string {
	raw := imex.DomainPoolPrefix + clique
	if len(validation.IsDNS1123Subdomain(raw)) == 0 {
		return raw
	}

	sum := sha256.Sum256([]byte(clique))
	suffix := fmt.Sprintf("-%x", sum[:4])

	var labels []string
	for _, seg := range strings.Split(strings.ToLower(clique), ".") {
		var b strings.Builder
		prevDash := false
		for i := range len(seg) {
			ch := seg[i]
			if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
				b.WriteByte(ch)
				prevDash = false
			} else if !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		}
		cleaned := strings.Trim(b.String(), "-")
		if cleaned != "" {
			labels = append(labels, cleaned)
		}
	}

	sanitized := strings.Join(labels, ".")
	maxBody := validation.DNS1123SubdomainMaxLength - len(imex.DomainPoolPrefix) - len(suffix)
	if len(sanitized) > maxBody {
		sanitized = sanitized[:maxBody]
		sanitized = strings.TrimRight(sanitized, "-.")
	}
	if sanitized == "" {
		sanitized = "clique"
	}

	candidate := imex.DomainPoolPrefix + sanitized + suffix
	if len(validation.IsDNS1123Subdomain(candidate)) != 0 {
		return imex.DomainPoolPrefix + "clique" + suffix
	}
	return candidate
}
