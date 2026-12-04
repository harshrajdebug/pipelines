// Copyright 2026 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package driver

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/kubeflow/pipelines/api/v2alpha1/go/pipelinespec"
	apiv2 "github.com/kubeflow/pipelines/backend/api/v2/go_client"
	clientmanager "github.com/kubeflow/pipelines/backend/src/v2/client_manager"
	"github.com/kubeflow/pipelines/backend/src/v2/driver/common"
	"github.com/kubeflow/pipelines/kubernetes_platform/go/kubernetesplatform"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	k8score "k8s.io/api/core/v1"
)

type platformRun struct {
	fingerprint string
	cached      bool
	pod         k8score.PodSpec
}

// runPlatformTask drives the real Container() for the cache_test task with the
// given Kubernetes executor config, against a shared cache store.
func runPlatformTask(
	t *testing.T,
	store map[string]*apiv2.PipelineTask,
	config *kubernetesplatform.KubernetesExecutorConfig,
) platformRun {
	t.Helper()
	tc := NewTestContextWithRootExecuted(t, &pipelinespec.PipelineJob_RuntimeConfig{}, "test_data/cache_test.yaml")
	require.NoError(t, tc.Push("create-dataset"))
	defer func() {
		_, ok := tc.Pop()
		require.True(t, ok)
	}()

	opts := tc.setupContainerOptions(tc.RootTask, tc.GetLast().GetTaskSpec(), config)
	opts.Task = proto.Clone(tc.GetLast().GetTaskSpec()).(*pipelinespec.PipelineTaskSpec)
	opts.Task.CachingOptions = &pipelinespec.PipelineTaskSpec_CachingOptions{EnableCache: true}

	api := &cacheStoreAPI{API: tc.MockAPI, store: store}
	tc.ClientManager = clientmanager.NewFakeClientManager(tc.ClientManager.K8sClient(), api)

	execution, err := Container(context.Background(), opts, tc.ClientManager)
	require.NoError(t, err)
	require.NotNil(t, execution)

	run := platformRun{cached: execution.Cached != nil && *execution.Cached}
	require.Len(t, api.lookups, 1)
	run.fingerprint = api.lookups[0]
	if execution.PodSpecPatch != "" {
		require.NoError(t, json.Unmarshal([]byte(execution.PodSpecPatch), &run.pod))
	}
	return run
}

func configMapEnv(name string) *kubernetesplatform.KubernetesExecutorConfig {
	return &kubernetesplatform.KubernetesExecutorConfig{ConfigMapAsEnv: []*kubernetesplatform.ConfigMapAsEnv{{
		ConfigMapName: name,
		KeyToEnv:      []*kubernetesplatform.ConfigMapAsEnv_ConfigMapKeyToEnvMap{{ConfigMapKey: "mode", EnvVar: "MODE"}},
	}}}
}

func secretEnv(name string) *kubernetesplatform.KubernetesExecutorConfig {
	return &kubernetesplatform.KubernetesExecutorConfig{SecretAsEnv: []*kubernetesplatform.SecretAsEnv{{
		SecretName: name,
		KeyToEnv:   []*kubernetesplatform.SecretAsEnv_SecretKeyToEnvMap{{SecretKey: "token", EnvVar: "TOKEN"}},
	}}}
}

func configMapVolume(name string) *kubernetesplatform.KubernetesExecutorConfig {
	return &kubernetesplatform.KubernetesExecutorConfig{ConfigMapAsVolume: []*kubernetesplatform.ConfigMapAsVolume{{
		ConfigMapName: name, MountPath: "/etc/config",
	}}}
}

func secretVolume(name string) *kubernetesplatform.KubernetesExecutorConfig {
	return &kubernetesplatform.KubernetesExecutorConfig{SecretAsVolume: []*kubernetesplatform.SecretAsVolume{{
		SecretName: name, MountPath: "/etc/secret",
	}}}
}

// A task that read its settings from one ConfigMap or Secret must not satisfy
// the cache lookup of an otherwise identical task that reads a different one.
func TestContainer_PlatformSourceDoesNotReuseCacheFromOtherSource(t *testing.T) {
	for name, config := range map[string]func(string) *kubernetesplatform.KubernetesExecutorConfig{
		"ConfigMap as env":    configMapEnv,
		"Secret as env":       secretEnv,
		"ConfigMap as volume": configMapVolume,
		"Secret as volume":    secretVolume,
		"ConfigMap name from a parameter": func(name string) *kubernetesplatform.KubernetesExecutorConfig {
			return &kubernetesplatform.KubernetesExecutorConfig{ConfigMapAsEnv: []*kubernetesplatform.ConfigMapAsEnv{{
				ConfigMapNameParameter: common.InputParamConstant(name),
				KeyToEnv:               []*kubernetesplatform.ConfigMapAsEnv_ConfigMapKeyToEnvMap{{ConfigMapKey: "mode", EnvVar: "MODE"}},
			}}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := map[string]*apiv2.PipelineTask{}

			first := runPlatformTask(t, store, config("settings-a"))
			require.False(t, first.cached)
			podJSON, err := json.Marshal(first.pod)
			require.NoError(t, err)
			require.Contains(t, string(podJSON), `"settings-a"`, "the pod must read the configured source")
			store[first.fingerprint] = cachedTaskFor("settings-a")

			second := runPlatformTask(t, store, config("settings-b"))
			t.Logf("fingerprint settings-a=%s settings-b=%s cached=%v", first.fingerprint, second.fingerprint, second.cached)
			require.False(t, second.cached,
				"task reading settings-b was served the cached result of the task that read settings-a")
		})
	}
}

func TestContainer_PlatformSourceCacheIdentity(t *testing.T) {
	fp := func(config *kubernetesplatform.KubernetesExecutorConfig) string {
		return runPlatformTask(t, map[string]*apiv2.PipelineTask{}, config).fingerprint
	}
	noSources := fp(&kubernetesplatform.KubernetesExecutorConfig{})

	t.Run("same source shares a fingerprint", func(t *testing.T) {
		require.Equal(t, fp(configMapEnv("settings-a")), fp(configMapEnv("settings-a")))
		require.Equal(t, fp(secretVolume("settings-a")), fp(secretVolume("settings-a")))
	})
	t.Run("a task without ConfigMaps or Secrets keeps its fingerprint", func(t *testing.T) {
		require.Equal(t, noSources, fp(nil))
	})
	t.Run("reading a source differs from reading none", func(t *testing.T) {
		require.NotEqual(t, noSources, fp(configMapEnv("settings-a")))
	})
	t.Run("ConfigMap and Secret of the same name differ", func(t *testing.T) {
		require.NotEqual(t, fp(configMapEnv("settings-a")), fp(secretEnv("settings-a")))
		require.NotEqual(t, fp(configMapVolume("settings-a")), fp(secretVolume("settings-a")))
	})
	t.Run("a different key or env var differs", func(t *testing.T) {
		withMapping := func(key, env string) *kubernetesplatform.KubernetesExecutorConfig {
			return &kubernetesplatform.KubernetesExecutorConfig{ConfigMapAsEnv: []*kubernetesplatform.ConfigMapAsEnv{{
				ConfigMapName: "settings-a",
				KeyToEnv:      []*kubernetesplatform.ConfigMapAsEnv_ConfigMapKeyToEnvMap{{ConfigMapKey: key, EnvVar: env}},
			}}}
		}
		require.NotEqual(t, fp(withMapping("mode", "MODE")), fp(withMapping("other", "MODE")))
		require.NotEqual(t, fp(withMapping("mode", "MODE")), fp(withMapping("mode", "OTHER")))
	})
	t.Run("a different mount path differs", func(t *testing.T) {
		at := func(path string) *kubernetesplatform.KubernetesExecutorConfig {
			return &kubernetesplatform.KubernetesExecutorConfig{ConfigMapAsVolume: []*kubernetesplatform.ConfigMapAsVolume{{
				ConfigMapName: "settings-a", MountPath: path,
			}}}
		}
		require.NotEqual(t, fp(at("/etc/a")), fp(at("/etc/b")))
	})
	t.Run("source order does not matter", func(t *testing.T) {
		both := func(first, second *kubernetesplatform.KubernetesExecutorConfig) *kubernetesplatform.KubernetesExecutorConfig {
			return &kubernetesplatform.KubernetesExecutorConfig{
				ConfigMapAsEnv: append(append([]*kubernetesplatform.ConfigMapAsEnv{}, first.ConfigMapAsEnv...), second.ConfigMapAsEnv...),
			}
		}
		a, b := configMapEnv("settings-a"), configMapEnv("settings-b")
		require.Equal(t, fp(both(a, b)), fp(both(b, a)))
	})
}
