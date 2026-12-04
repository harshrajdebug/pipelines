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
	"errors"
	"fmt"

	"github.com/kubeflow/pipelines/api/v2alpha1/go/pipelinespec"
	apiV2 "github.com/kubeflow/pipelines/backend/api/v2/go_client"
	"github.com/kubeflow/pipelines/backend/src/v2/driver/common"
	"github.com/kubeflow/pipelines/backend/src/v2/driver/resolver"
)

// platformSourceCacheIdentities returns the cache identity of every ConfigMap
// and Secret the task reads through its Kubernetes executor config. A task that
// reads a different ConfigMap or Secret, maps a different key to an env var, or
// mounts it at a different path can produce a different result, so these are
// part of the cache key. The contents of the ConfigMap or Secret are not, as
// PVC contents are not.
//
// Each identity starts with its kind and a colon. Kubernetes object names can
// not contain a colon, so these never equal a PVC identity. A task without
// ConfigMaps or Secrets returns nothing and keeps its existing fingerprint.
// Sources whose name parameter resolves to null are skipped, as they are when
// the pod is built.
func platformSourceCacheIdentities(
	opts common.Options,
	inputParams []*apiV2.PipelineTask_InputOutputs_IOParameter,
) ([]string, error) {
	config := opts.KubernetesExecutorConfig
	if config == nil {
		return nil, nil
	}
	var identities []string
	resolveName := func(
		name string, parameter *pipelinespec.TaskInputsSpec_InputParameterSpec, kind string,
	) (string, bool, error) {
		if parameter == nil {
			return name, name != "", nil
		}
		resolved, err := resolver.ResolveInputParameterStr(opts, parameter, inputParams)
		if errors.Is(err, resolver.ErrResolvedParameterNull) {
			return "", false, nil
		}
		if err != nil {
			return "", false, fmt.Errorf("failed to resolve %s name while generating fingerprint: %w", kind, err)
		}
		return resolved.GetStringValue(), true, nil
	}

	for _, source := range config.GetConfigMapAsEnv() {
		name, ok, err := resolveName(source.ConfigMapName, source.GetConfigMapNameParameter(), "configmap") //nolint:staticcheck // SA1019: still support deprecated name fields
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		for _, keyToEnv := range source.GetKeyToEnv() {
			identities = append(identities, fmt.Sprintf("configmap-env:%s:%s=%s",
				name, keyToEnv.GetConfigMapKey(), keyToEnv.GetEnvVar()))
		}
	}
	for _, source := range config.GetSecretAsEnv() {
		name, ok, err := resolveName(source.SecretName, source.GetSecretNameParameter(), "secret") //nolint:staticcheck // SA1019: still support deprecated name fields
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		for _, keyToEnv := range source.GetKeyToEnv() {
			identities = append(identities, fmt.Sprintf("secret-env:%s:%s=%s",
				name, keyToEnv.GetSecretKey(), keyToEnv.GetEnvVar()))
		}
	}
	for _, source := range config.GetConfigMapAsVolume() {
		name, ok, err := resolveName(source.ConfigMapName, source.GetConfigMapNameParameter(), "configmap") //nolint:staticcheck // SA1019: still support deprecated name fields
		if err != nil {
			return nil, err
		}
		if ok {
			identities = append(identities, fmt.Sprintf("configmap-volume:%s@%s", name, source.GetMountPath()))
		}
	}
	for _, source := range config.GetSecretAsVolume() {
		name, ok, err := resolveName(source.SecretName, source.GetSecretNameParameter(), "secret") //nolint:staticcheck // SA1019: still support deprecated name fields
		if err != nil {
			return nil, err
		}
		if ok {
			identities = append(identities, fmt.Sprintf("secret-volume:%s@%s", name, source.GetMountPath()))
		}
	}
	return identities, nil
}
