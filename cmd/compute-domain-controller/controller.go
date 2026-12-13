/*
Copyright The Kubernetes Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package main implements a Kubernetes Device Resource Allocation (DRA) driver controller
package main

import (
	"context"
	"fmt"
	"strings"

	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/flags"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/imex"
	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/workqueue"
)

// ManagerConfig defines the common configuration options shared across all managers.
// It contains essential fields for driver identification, Kubernetes client access,
// and work queue management.
type ManagerConfig struct {
	// driverName is the unique identifier for this DRA driver
	driverName string

	// driverNamespace is the Kubernetes namespace where the driver operates
	driverNamespace string

	// imageName is the full image name to use when rendering templates
	imageName string

	// maxNodesPerIMEXDomain is the maximum number of nodes per IMEX domain to allocate
	maxNodesPerIMEXDomain int

	// imexConfig holds the resolved imex.daemonLifecycle configuration.
	imexConfig imex.Config

	// imexConfigOverrides holds arbitrary nvidia-imex daemon config file
	// overrides (resources.computeDomains.imex.config Helm value), passed
	// through to dynamically rendered compute-domain-daemon DaemonSets.
	imexConfigOverrides map[string]string

	// imexMaxChannels bounds the reserved IMEX channel IDs.
	imexMaxChannels int

	// claimAdmission is false if the cluster does not serve
	// resource.k8s.io/v1 ResourceClaims.
	claimAdmission bool

	// clientsets provides access to various Kubernetes API client interfaces
	clientsets flags.ClientSets

	// workQueue manages the asynchronous processing of tasks
	workQueue *workqueue.WorkQueue

	// additionalNamespaces is a list of additional namespaces
	// where the driver can manage resources
	additionalNamespaces []string

	// logVerbosityCDDaemon controls the log verbosity for dynamically launched
	// ComputeDomain daemons.
	logVerbosityCDDaemon int

	// httpEndpoint is the TCP network address where the HTTP server for diagnostics
	// (including pprof and metrics) will listen
	httpEndpoint string

	// metricsPath is the HTTP path for Prometheus metrics
	metricsPath string

	// imagePullSecretNames are the names of the image pull secrets to apply to dynamically rendered compute-domain-daemon
	imagePullSecretNames []string

	// cdDaemonPriorityClassName is the priority class for dynamically rendered compute-domain-daemon.
	cdDaemonPriorityClassName string
}

// Controller manages the lifecycle of the DRA driver and its components.
type Controller struct {
	// config holds the controller's configuration settings
	config *Config
}

// NewController creates and initializes a new Controller instance with the provided configuration.
func NewController(config *Config) *Controller {
	return &Controller{config: config}
}

// Run starts the controller's main loop and manages the lifecycle of its components.
// It initializes the work queue, starts the ComputeDomain manager, and handles
// graceful shutdown when the context is cancelled.
func (c *Controller) Run(ctx context.Context) error {
	workQueue := workqueue.New(workqueue.DefaultControllerRateLimiter())

	managerConfig := &ManagerConfig{
		driverName:                c.config.driverName,
		driverNamespace:           c.config.flags.namespace,
		additionalNamespaces:      c.config.flags.additionalNamespaces.Value(),
		imageName:                 c.config.flags.imageName,
		maxNodesPerIMEXDomain:     c.config.flags.maxNodesPerIMEXDomain,
		imexConfig:                c.config.imexConfig,
		imexConfigOverrides:       c.config.imexConfigOverrides,
		imexMaxChannels:           c.config.flags.imexMaxChannels,
		clientsets:                c.config.clientsets,
		workQueue:                 workQueue,
		logVerbosityCDDaemon:      c.config.flags.logVerbosityCDDaemon,
		httpEndpoint:              c.config.flags.httpEndpoint,
		metricsPath:               c.config.flags.metricsPath,
		imagePullSecretNames:      c.config.imagePullSecretNames,
		cdDaemonPriorityClassName: c.config.cdDaemonPriorityClassName,
	}

	if managerConfig.imexConfig.ClaimMode() {
		return c.runClaimMode(ctx, managerConfig)
	}

	claimAdmission, err := claimAdmissionSupported(c.config.clientsets.Core)
	if err != nil {
		return err
	}
	if !claimAdmission {
		klog.Infof("Not admitting IMEX channels: %s ResourceClaims are not served", resourceapi.SchemeGroupVersion)
	}
	managerConfig.claimAdmission = claimAdmission

	// TODO: log full, nested cliFlags structure.
	klog.Infof("controller manager config: %+v", managerConfig)

	if claimAdmission {
		warnLeftoverDomainSlices(ctx, managerConfig)
	}

	cdManager := NewComputeDomainManager(managerConfig)

	if err := cdManager.Start(ctx); err != nil {
		return fmt.Errorf("error starting ComputeDomain manager: %w", err)
	}

	// Static IMEX daemons are shared by all ComputeDomains.
	var cddsManager *ComputeDomainDaemonSetManager
	if !managerConfig.imexConfig.StaticDaemon() {
		reportStaticDaemonsDisabled(ctx, managerConfig)
	} else {
		cddsManager = NewComputeDomainDaemonSetManager(managerConfig, cdManager.claimAdmissionManager.channelClaimNodes)
		if err := cddsManager.Start(ctx); err != nil {
			return fmt.Errorf("error starting ComputeDomainDaemonSet manager: %w", err)
		}
	}

	workQueue.Run(ctx)

	if cddsManager != nil {
		if err := cddsManager.Stop(); err != nil {
			return fmt.Errorf("error stopping ComputeDomainDaemonSet manager: %w", err)
		}
	}
	if err := cdManager.Stop(); err != nil {
		return fmt.Errorf("error stopping ComputeDomain manager: %w", err)
	}

	return nil
}

func (c *Controller) runClaimMode(ctx context.Context, managerConfig *ManagerConfig) error {
	if err := checkClaimModeAPIResources(c.config.clientsets.Core); err != nil {
		return err
	}
	managerConfig.claimAdmission = true

	klog.Infof("controller manager config (claim mode): %+v", managerConfig)

	warnLeftoverComputeDomains(ctx, managerConfig)

	sliceManager := NewDomainSliceManager(managerConfig)
	if err := sliceManager.Start(ctx); err != nil {
		return fmt.Errorf("error starting DomainSliceManager: %w", err)
	}

	claimManager := NewDomainClaimManager(managerConfig)
	if err := claimManager.Start(ctx); err != nil {
		if stopErr := sliceManager.Stop(); stopErr != nil {
			klog.Errorf("error stopping DomainSliceManager: %v", stopErr)
		}
		return fmt.Errorf("error starting DomainClaimManager: %w", err)
	}

	cddsManager := NewComputeDomainDaemonSetManager(managerConfig, claimManager.activeNodes)
	if err := cddsManager.Start(ctx); err != nil {
		if stopErr := claimManager.Stop(); stopErr != nil {
			klog.Errorf("error stopping DomainClaimManager: %v", stopErr)
		}
		if stopErr := sliceManager.Stop(); stopErr != nil {
			klog.Errorf("error stopping DomainSliceManager: %v", stopErr)
		}
		return fmt.Errorf("error starting ComputeDomainDaemonSet manager: %w", err)
	}

	managerConfig.workQueue.Run(ctx)

	if err := cddsManager.Stop(); err != nil {
		return fmt.Errorf("error stopping ComputeDomainDaemonSet manager: %w", err)
	}
	if err := claimManager.Stop(); err != nil {
		return fmt.Errorf("error stopping DomainClaimManager: %w", err)
	}
	if err := sliceManager.Stop(); err != nil {
		return fmt.Errorf("error stopping DomainSliceManager: %w", err)
	}

	return nil
}

func checkClaimModeAPIResources(clientset kubernetes.Interface) error {
	gv := resourceapi.SchemeGroupVersion.String()
	for _, resource := range []string{"resourceclaims", "resourceslices"} {
		served, err := servesResource(clientset, gv, resource)
		if err != nil {
			return fmt.Errorf("error discovering %s %s: %w", gv, resource, err)
		}
		if !served {
			return fmt.Errorf("compute-domain mode %q requires the cluster to serve %s %s", imex.ComputeDomainModeClaim, gv, resource)
		}
	}
	return nil
}

func warnLeftoverComputeDomains(ctx context.Context, config *ManagerConfig) {
	if config.clientsets.Nvidia == nil {
		return
	}
	list, err := config.clientsets.Nvidia.ResourceV1beta1().ComputeDomains(metav1.NamespaceAll).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		klog.Warningf("Unable to check for leftover ComputeDomain CRs on claim-mode startup: %v", err)
		return
	}
	if len(list.Items) > 0 {
		klog.Warningf("Found existing ComputeDomain CRs while starting in mode=%q (for example %s/%s); ComputeDomain CRs are not reconciled in claim mode, drain and delete them before switching modes",
			imex.ComputeDomainModeClaim, list.Items[0].Namespace, list.Items[0].Name)
	}
}

func warnLeftoverDomainSlices(ctx context.Context, config *ManagerConfig) {
	if config.clientsets.Core == nil {
		return
	}
	list, err := config.clientsets.Core.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{
		FieldSelector: fmt.Sprintf("spec.driver=%s,spec.nodeName=", config.driverName),
	})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return
		}
		klog.Warningf("Unable to check for leftover %s* ResourceSlices on crd-mode startup: %v", imex.DomainPoolPrefix, err)
		return
	}
	var leftover []string
	for _, slice := range list.Items {
		if strings.HasPrefix(slice.Spec.Pool.Name, imex.DomainPoolPrefix) {
			leftover = append(leftover, slice.Name)
		}
	}
	if len(leftover) > 0 {
		klog.Warningf("Found %d leftover cluster-scoped %s* ResourceSlice(s) while starting in mode=%q (for example %s); delete them after draining claim-mode workloads",
			len(leftover), imex.DomainPoolPrefix, imex.ComputeDomainModeCRD, leftover[0])
	}
}
