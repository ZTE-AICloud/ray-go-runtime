// Copyright 2026 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runtime_env

import (
	"bytes"
	"encoding/json"
	"strings"
)

// RedactedPlaceholder is substituted for every redacted secret value while
// keeping variable names intact, aligned with REDACTED_PLACEHOLDER in
// python/ray/_private/runtime_env/redaction.py.
const RedactedPlaceholder = "<redacted>"

// RedactRuntimeEnvMap returns a shallow copy of runtimeEnv with env_vars values
// replaced by RedactedPlaceholder, without mutating the input map.
func RedactRuntimeEnvMap(runtimeEnv map[string]interface{}) map[string]interface{} {
	if runtimeEnv == nil {
		return nil
	}
	redacted := make(map[string]interface{}, len(runtimeEnv))
	for k, v := range runtimeEnv {
		redacted[k] = v
	}
	if rawVars, exists := redacted[FieldEnvVars]; exists {
		switch vars := rawVars.(type) {
		case map[string]interface{}:
			masked := make(map[string]interface{}, len(vars))
			for k := range vars {
				masked[k] = RedactedPlaceholder
			}
			redacted[FieldEnvVars] = masked
		case map[string]string:
			masked := make(map[string]string, len(vars))
			for k := range vars {
				masked[k] = RedactedPlaceholder
			}
			redacted[FieldEnvVars] = masked
		}
	}
	return redacted
}

// RedactRuntimeEnv returns a copy of env with env_vars values masked to
// RedactedPlaceholder, without mutating the input RuntimeEnv.
func RedactRuntimeEnv(env *RuntimeEnv) *RuntimeEnv {
	if env == nil {
		return nil
	}
	masked := RuntimeEnv(RedactRuntimeEnvMap(map[string]interface{}(*env)))
	return &masked
}

// RedactSerializedRuntimeEnv masks env_vars values in a JSON-serialized
// runtime_env string, aligned with redact_serialized_runtime_env in
// python/ray/_private/runtime_env/redaction.py.
//
// Fails closed: malformed JSON or non-object JSON is replaced with
// RedactedPlaceholder. Inputs without non-empty env_vars are returned as-is.
func RedactSerializedRuntimeEnv(serialized string) string {
	if serialized == "" {
		return ""
	}
	var parsed interface{}
	if err := json.Unmarshal([]byte(serialized), &parsed); err != nil {
		return RedactedPlaceholder
	}
	obj, ok := parsed.(map[string]interface{})
	if !ok {
		return RedactedPlaceholder
	}
	envVars, ok := obj[FieldEnvVars].(map[string]interface{})
	if !ok || len(envVars) == 0 {
		return serialized
	}
	redacted := RedactRuntimeEnvMap(obj)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(redacted); err != nil {
		return RedactedPlaceholder
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

// RedactSerializedRuntimeEnvContext masks env_vars values in a JSON-serialized
// RuntimeEnvContext string. RuntimeEnvContext stores env_vars at the top level,
// so the same redaction logic applies.
func RedactSerializedRuntimeEnvContext(serializedContext string) string {
	return RedactSerializedRuntimeEnv(serializedContext)
}
