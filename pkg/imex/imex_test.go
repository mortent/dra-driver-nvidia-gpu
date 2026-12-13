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

package imex

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/component-base/featuregate"

	"sigs.k8s.io/dra-driver-nvidia-gpu/pkg/featuregates"
)

// setGates enables the given IMEX feature gates and disables the others for
// the duration of the test.
func setGates(t *testing.T, enabled ...featuregate.Feature) {
	t.Helper()
	gates := map[string]bool{
		string(featuregates.HostManagedIMEXDaemon):            false,
		string(featuregates.ComputeDomainChannelReservations): false,
		string(featuregates.ComputeDomainDaemonSet):           false,
		string(featuregates.ComputeDomainClaims):              false,
	}
	restore := make(map[string]bool, len(gates))
	for name := range gates {
		restore[name] = featuregates.Enabled(featuregate.Feature(name))
	}
	for _, gate := range enabled {
		gates[string(gate)] = true
	}
	require.NoError(t, featuregates.FeatureGates().SetFromMap(gates))
	t.Cleanup(func() {
		require.NoError(t, featuregates.FeatureGates().SetFromMap(restore))
	})
}

func TestConfigValidate(t *testing.T) {
	tests := map[string]struct {
		config  Config
		gates   []featuregate.Feature
		wantErr string
	}{
		"perComputeDomain": {
			config: Config{DaemonLifecycle: DaemonLifecyclePerComputeDomain},
		},
		"hostManaged requires the feature gate": {
			config:  Config{DaemonLifecycle: DaemonLifecycleHostManaged},
			wantErr: "HostManagedIMEXDaemon",
		},
		"hostManaged": {
			config: Config{DaemonLifecycle: DaemonLifecycleHostManaged},
			gates:  []featuregate.Feature{featuregates.HostManagedIMEXDaemon},
		},
		"static": {
			config: Config{DaemonLifecycle: DaemonLifecycleStatic},
			gates:  []featuregate.Feature{featuregates.ComputeDomainDaemonSet, featuregates.ComputeDomainChannelReservations},
		},
		"static requires the ComputeDomainDaemonSet gate": {
			config:  Config{DaemonLifecycle: DaemonLifecycleStatic},
			gates:   []featuregate.Feature{featuregates.ComputeDomainChannelReservations},
			wantErr: "ComputeDomainDaemonSet",
		},
		"static requires channel reservations": {
			config:  Config{DaemonLifecycle: DaemonLifecycleStatic},
			gates:   []featuregate.Feature{featuregates.ComputeDomainDaemonSet},
			wantErr: "ComputeDomainChannelReservations",
		},
		"unknown lifecycle": {
			config:  Config{DaemonLifecycle: "bogus"},
			wantErr: "unknown imex.daemonLifecycle",
		},
		"crd mode explicit": {
			config: Config{ComputeDomainMode: ComputeDomainModeCRD, DaemonLifecycle: DaemonLifecyclePerComputeDomain},
		},
		"unknown compute-domain mode": {
			config:  Config{ComputeDomainMode: "bogus", DaemonLifecycle: DaemonLifecycleStatic},
			wantErr: "unknown compute-domain mode",
		},
		"claim mode requires ComputeDomainClaims gate": {
			config:  Config{ComputeDomainMode: ComputeDomainModeClaim, DaemonLifecycle: DaemonLifecycleStatic},
			gates:   []featuregate.Feature{featuregates.ComputeDomainDaemonSet, featuregates.ComputeDomainChannelReservations},
			wantErr: "ComputeDomainClaims",
		},
		"claim mode requires static lifecycle": {
			config:  Config{ComputeDomainMode: ComputeDomainModeClaim, DaemonLifecycle: DaemonLifecyclePerComputeDomain},
			gates:   []featuregate.Feature{featuregates.ComputeDomainClaims},
			wantErr: `requires imex.daemonLifecycle="static"`,
		},
		"claim mode still requires static lifecycle gates": {
			config:  Config{ComputeDomainMode: ComputeDomainModeClaim, DaemonLifecycle: DaemonLifecycleStatic},
			gates:   []featuregate.Feature{featuregates.ComputeDomainClaims, featuregates.ComputeDomainDaemonSet},
			wantErr: "ComputeDomainChannelReservations",
		},
		"claim mode valid with static and required gates": {
			config: Config{ComputeDomainMode: ComputeDomainModeClaim, DaemonLifecycle: DaemonLifecycleStatic},
			gates:  []featuregate.Feature{featuregates.ComputeDomainClaims, featuregates.ComputeDomainDaemonSet, featuregates.ComputeDomainChannelReservations},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			setGates(t, tc.gates...)
			err := tc.config.Validate()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestResolveConfig(t *testing.T) {
	tests := map[string]struct {
		cdMode, lifecycle, imexMode, isolation string
		wantMode                               ComputeDomainMode
		wantLifecycle                          DaemonLifecycle
		wantWarnings                           int
		wantErr                                string
	}{
		"defaults to perComputeDomain": {
			wantLifecycle: DaemonLifecyclePerComputeDomain,
		},
		"daemonLifecycle": {
			lifecycle:     "hostManaged",
			wantLifecycle: DaemonLifecycleHostManaged,
		},
		"v0.5 driverManaged defaults": {
			imexMode: "driverManaged", isolation: "domain",
			wantLifecycle: DaemonLifecyclePerComputeDomain,
			wantWarnings:  2,
		},
		"v0.5 hostManaged": {
			imexMode: "hostManaged", isolation: "domain",
			wantLifecycle: DaemonLifecycleHostManaged,
			wantWarnings:  2,
		},
		"daemonLifecycle wins over the driverManaged default": {
			lifecycle: "hostManaged", imexMode: "driverManaged",
			wantLifecycle: DaemonLifecycleHostManaged,
			wantWarnings:  1,
		},
		"hostManaged mode contradicts another lifecycle": {
			lifecycle: "perComputeDomain", imexMode: "hostManaged",
			wantErr: "contradicts",
		},
		"unknown mode": {
			imexMode: "bogus",
			wantErr:  "unknown imex.mode",
		},
		"isolation is ignored": {
			isolation:     "channel",
			wantLifecycle: DaemonLifecyclePerComputeDomain,
			wantWarnings:  1,
		},
		"claim with static": {
			cdMode:        "claim",
			lifecycle:     "static",
			wantMode:      ComputeDomainModeClaim,
			wantLifecycle: DaemonLifecycleStatic,
		},
		"claim rejects deprecated imex.mode": {
			cdMode:    "claim",
			lifecycle: "static",
			imexMode:  "driverManaged",
			wantErr:   "deprecated imex.mode and imex.isolation",
		},
		"claim rejects deprecated imex.isolation": {
			cdMode:    "claim",
			lifecycle: "static",
			isolation: "channel",
			wantErr:   "deprecated imex.mode and imex.isolation",
		},
		"unknown compute-domain mode": {
			cdMode:  "invalid",
			wantErr: "unknown compute-domain mode",
		},
		"crd still accepts deprecated imex.mode with warning": {
			cdMode:        "crd",
			imexMode:      "hostManaged",
			wantMode:      ComputeDomainModeCRD,
			wantLifecycle: DaemonLifecycleHostManaged,
			wantWarnings:  1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			config, warnings, err := ResolveConfig(tc.cdMode, tc.lifecycle, tc.imexMode, tc.isolation)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			wantMode := tc.wantMode
			if wantMode == "" {
				wantMode = ComputeDomainModeCRD
			}
			require.Equal(t, wantMode, config.ComputeDomainMode)
			require.Equal(t, tc.wantLifecycle, config.DaemonLifecycle)
			require.Len(t, warnings, tc.wantWarnings, warnings)
		})
	}
}

func TestConfigSharedIMEXDaemons(t *testing.T) {
	host := Config{ComputeDomainMode: ComputeDomainModeCRD, DaemonLifecycle: DaemonLifecycleHostManaged}
	require.True(t, host.EffectiveHostManaged())
	require.True(t, host.SharedIMEXDaemons())
	require.Equal(t, "mode=crd, daemonLifecycle=hostManaged", host.String())

	perComputeDomain := Config{DaemonLifecycle: DaemonLifecyclePerComputeDomain}
	require.False(t, perComputeDomain.EffectiveHostManaged())
	require.False(t, perComputeDomain.SharedIMEXDaemons())
	require.False(t, Config{}.EffectiveHostManaged())

	static := Config{DaemonLifecycle: DaemonLifecycleStatic}
	require.True(t, static.StaticDaemon())
	require.True(t, static.SharedIMEXDaemons())
	require.False(t, static.EffectiveHostManaged())
	require.False(t, host.StaticDaemon())

	claim := Config{ComputeDomainMode: ComputeDomainModeClaim, DaemonLifecycle: DaemonLifecycleStatic}
	require.True(t, claim.ClaimMode())
	require.False(t, static.ClaimMode())
	require.Equal(t, "mode=claim, daemonLifecycle=static", claim.String())
}
