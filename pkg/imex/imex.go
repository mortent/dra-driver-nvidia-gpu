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

// Package imex resolves and validates the imex.daemonLifecycle Helm value
// shared by the compute-domain-controller and compute-domain-kubelet-plugin
// binaries.
package imex

import (
	"fmt"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/featuregates"
)

// DaemonLifecycle selects who runs the nvidia-imex daemons, and for how long.
type DaemonLifecycle string

const (
	// DaemonLifecyclePerComputeDomain is the default: the driver starts IMEX
	// daemons for each ComputeDomain on its nodes, and removes them with it.
	// A node runs the workloads of one ComputeDomain at a time.
	DaemonLifecyclePerComputeDomain DaemonLifecycle = "perComputeDomain"

	// DaemonLifecycleStatic runs one long-lived IMEX daemon per node, shared
	// by all ComputeDomains, from the ComputeDomainDaemonSet. Requires the
	// ComputeDomainDaemonSet and ComputeDomainChannelReservations feature
	// gates, as ComputeDomains sharing IMEX daemons are isolated by their
	// channels.
	DaemonLifecycleStatic DaemonLifecycle = "static"

	// DaemonLifecycleHostManaged assumes the cluster admin runs nvidia-imex
	// as a host service, shared by all ComputeDomains. The driver only
	// injects IMEX channels. Requires the HostManagedIMEXDaemon feature gate.
	DaemonLifecycleHostManaged DaemonLifecycle = "hostManaged"
)

// Deprecated imex.mode values, which v0.5 releases accept.
const (
	deprecatedModeDriverManaged = "driverManaged"
	deprecatedModeHostManaged   = "hostManaged"
)

// ComputeDomainMode selects whether ComputeDomains are orchestrated via
// per-workload ComputeDomain CRs or cluster-scoped per-clique DRA claims.
type ComputeDomainMode string

const (
	// ComputeDomainModeCRD is the default: workloads use per-workload
	// ComputeDomain CRs.
	ComputeDomainModeCRD ComputeDomainMode = "crd"

	// ComputeDomainModeClaim replaces per-workload ComputeDomain CRs with
	// cluster-scoped per-clique ResourceSlices backed by static IMEX daemons.
	// Requires the ComputeDomainClaims feature gate and imex.daemonLifecycle=static.
	ComputeDomainModeClaim ComputeDomainMode = "claim"
)

// Config is the resolved ComputeDomain mode and imex.daemonLifecycle
// configuration.
type Config struct {
	ComputeDomainMode ComputeDomainMode
	DaemonLifecycle   DaemonLifecycle
}

// ResolveConfig resolves resources.computeDomains.mode and
// imex.daemonLifecycle, falling back to the deprecated imex.mode so that
// values of earlier releases keep working. The deprecated imex.isolation is
// ignored, as the ComputeDomainChannelReservations feature gate and the
// ComputeDomain spec decide the channels of workloads. When cdMode is "claim",
// deprecated imex.mode and imex.isolation values are rejected instead of
// accepted with warnings. It returns a warning for each deprecated value that
// is set.
func ResolveConfig(cdMode, lifecycle, imexMode, isolation string) (Config, []string, error) {
	resolvedMode := ComputeDomainMode(cdMode)
	if resolvedMode == "" {
		resolvedMode = ComputeDomainModeCRD
	}
	switch resolvedMode {
	case ComputeDomainModeCRD, ComputeDomainModeClaim:
	default:
		return Config{}, nil, fmt.Errorf("unknown compute-domain mode %q: must be %q or %q", cdMode, ComputeDomainModeCRD, ComputeDomainModeClaim)
	}

	if resolvedMode == ComputeDomainModeClaim && (imexMode != "" || isolation != "") {
		return Config{}, nil, fmt.Errorf("deprecated imex.mode and imex.isolation are not supported with compute-domain mode %q", ComputeDomainModeClaim)
	}

	var warnings []string
	if imexMode != "" {
		warnings = append(warnings, fmt.Sprintf("imex.mode is deprecated, use imex.daemonLifecycle instead (imex.mode=%q)", imexMode))
	}
	if isolation != "" {
		warnings = append(warnings, fmt.Sprintf("imex.isolation is deprecated and ignored, IMEX channels follow the ComputeDomainChannelReservations feature gate (imex.isolation=%q)", isolation))
	}
	switch imexMode {
	case "", deprecatedModeDriverManaged, deprecatedModeHostManaged:
	default:
		return Config{}, warnings, fmt.Errorf("unknown imex.mode %q: must be %q or %q", imexMode, deprecatedModeDriverManaged, deprecatedModeHostManaged)
	}

	config := Config{
		ComputeDomainMode: resolvedMode,
		DaemonLifecycle:   DaemonLifecycle(lifecycle),
	}
	switch {
	case lifecycle == "" && imexMode == deprecatedModeHostManaged:
		config.DaemonLifecycle = DaemonLifecycleHostManaged
	case lifecycle == "":
		config.DaemonLifecycle = DaemonLifecyclePerComputeDomain
	case imexMode == deprecatedModeHostManaged && config.DaemonLifecycle != DaemonLifecycleHostManaged:
		return Config{}, warnings, fmt.Errorf("imex.mode=%q contradicts imex.daemonLifecycle=%q, unset imex.mode", imexMode, lifecycle)
	}
	return config, warnings, nil
}

// EffectiveHostManaged reports whether the admin runs the IMEX daemons as a
// host service.
func (c Config) EffectiveHostManaged() bool {
	return c.DaemonLifecycle == DaemonLifecycleHostManaged
}

// SharedIMEXDaemons reports whether all ComputeDomains share the IMEX daemons
// of a node, with no per-ComputeDomain IMEX daemon. Workloads are then isolated
// by IMEX channels within the IMEX domain, not by IMEX domains.
func (c Config) SharedIMEXDaemons() bool {
	return c.DaemonLifecycle == DaemonLifecycleHostManaged || c.DaemonLifecycle == DaemonLifecycleStatic
}

// StaticDaemon reports whether the driver runs one static IMEX daemon per
// node, managed through the ComputeDomainDaemonSet, instead of one per
// ComputeDomain.
func (c Config) StaticDaemon() bool {
	return c.DaemonLifecycle == DaemonLifecycleStatic
}

// ClaimMode reports whether cluster-wide compute-domain claim mode is active.
func (c Config) ClaimMode() bool {
	return c.ComputeDomainMode == ComputeDomainModeClaim
}

// String names the configuration for logs and errors.
func (c Config) String() string {
	return fmt.Sprintf("mode=%s, daemonLifecycle=%s", c.ComputeDomainMode, c.DaemonLifecycle)
}

// Validate checks the ComputeDomain mode and daemon lifecycle against the
// feature gates that unlock them.
func (c Config) Validate() error {
	switch c.ComputeDomainMode {
	case "", ComputeDomainModeCRD:
	case ComputeDomainModeClaim:
		if !featuregates.Enabled(featuregates.ComputeDomainClaims) {
			return fmt.Errorf("compute-domain mode %q requires the %s feature gate to be enabled", ComputeDomainModeClaim, featuregates.ComputeDomainClaims)
		}
		if c.DaemonLifecycle != DaemonLifecycleStatic {
			return fmt.Errorf("compute-domain mode %q requires imex.daemonLifecycle=%q, got %q", ComputeDomainModeClaim, DaemonLifecycleStatic, c.DaemonLifecycle)
		}
	default:
		return fmt.Errorf("unknown compute-domain mode %q: must be %q or %q", c.ComputeDomainMode, ComputeDomainModeCRD, ComputeDomainModeClaim)
	}

	switch c.DaemonLifecycle {
	case DaemonLifecyclePerComputeDomain:
	case DaemonLifecycleStatic:
		if !featuregates.Enabled(featuregates.ComputeDomainDaemonSet) {
			return fmt.Errorf("imex.daemonLifecycle=%q requires the ComputeDomainDaemonSet feature gate to be enabled", DaemonLifecycleStatic)
		}
		if !featuregates.Enabled(featuregates.ComputeDomainChannelReservations) {
			return fmt.Errorf("imex.daemonLifecycle=%q requires the ComputeDomainChannelReservations feature gate to be enabled, as ComputeDomains sharing IMEX daemons are isolated by their channels", DaemonLifecycleStatic)
		}
	case DaemonLifecycleHostManaged:
		if !featuregates.Enabled(featuregates.HostManagedIMEXDaemon) {
			return fmt.Errorf("imex.daemonLifecycle=%q requires the HostManagedIMEXDaemon feature gate to be enabled", DaemonLifecycleHostManaged)
		}
	default:
		return fmt.Errorf("unknown imex.daemonLifecycle %q: must be %q, %q or %q", c.DaemonLifecycle, DaemonLifecyclePerComputeDomain, DaemonLifecycleStatic, DaemonLifecycleHostManaged)
	}
	return nil
}
