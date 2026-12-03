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

package head

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strings"

	"github.com/ray-project/ray/go/internal/dashboard/auth"
)

const (
	// EnvDashboardRedactRuntimeEnv controls whether runtime_env secrets are
	// redacted in dashboard responses to browser-originated requests. Defaults
	// to true when unset, aligned with RAY_DASHBOARD_REDACT_RUNTIME_ENV in
	// python/ray/_private/ray_constants.py.
	EnvDashboardRedactRuntimeEnv = "RAY_DASHBOARD_REDACT_RUNTIME_ENV"

	// RedactedPlaceholder is substituted for every masked secret value,
	// aligned with REDACTED_PLACEHOLDER in
	// python/ray/_private/runtime_env/redaction.py.
	RedactedPlaceholder = "<redacted>"
)

// RedactRuntimeEnvEnabled reports whether runtime_env browser redaction is
// enabled via RAY_DASHBOARD_REDACT_RUNTIME_ENV (default true when unset).
func RedactRuntimeEnvEnabled() bool {
	raw, ok := os.LookupEnv(EnvDashboardRedactRuntimeEnv)
	if !ok {
		return true
	}
	v := strings.ToLower(strings.TrimSpace(raw))
	return v == "true" || v == "1"
}

// ShouldRedactRuntimeEnv reports whether r must not receive plaintext
// runtime_env secrets, aligned with should_redact_runtime_env in
// python/ray/dashboard/runtime_env_redaction.py.
func ShouldRedactRuntimeEnv(r *http.Request) bool {
	return RedactRuntimeEnvEnabled() && r != nil && auth.IsBrowserRequest(r)
}

// RedactRuntimeEnvMap returns a copy of runtimeEnv with secret field values
// (env_vars) masked to RedactedPlaceholder without mutating the input map.
func RedactRuntimeEnvMap(runtimeEnv map[string]interface{}) map[string]interface{} {
	if runtimeEnv == nil {
		return nil
	}
	redacted := make(map[string]interface{}, len(runtimeEnv))
	for k, v := range runtimeEnv {
		redacted[k] = v
	}
	if rawVars, exists := redacted["env_vars"]; exists {
		switch vars := rawVars.(type) {
		case map[string]interface{}:
			masked := make(map[string]interface{}, len(vars))
			for k := range vars {
				masked[k] = RedactedPlaceholder
			}
			redacted["env_vars"] = masked
		case map[string]string:
			masked := make(map[string]string, len(vars))
			for k := range vars {
				masked[k] = RedactedPlaceholder
			}
			redacted["env_vars"] = masked
		}
	}
	return redacted
}

// RedactSerializedRuntimeEnv masks env_vars values in a JSON-serialized
// runtime_env or RuntimeEnvContext string, aligned with
// redact_serialized_runtime_env in
// python/ray/_private/runtime_env/redaction.py. It fails closed: unparseable
// or non-object JSON is replaced with RedactedPlaceholder.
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
	envVars, hasVars := obj["env_vars"].(map[string]interface{})
	if !hasVars || len(envVars) == 0 {
		return serialized
	}
	redacted := RedactRuntimeEnvMap(obj)
	out, err := marshalJSONNoEscape(redacted)
	if err != nil {
		return RedactedPlaceholder
	}
	return string(out)
}

// RedactRuntimeEnvInfo returns a copy of a RuntimeEnvInfo map with serialized
// runtime_env fields masked, aligned with redact_runtime_env_info in
// python/ray/dashboard/runtime_env_redaction.py.
func RedactRuntimeEnvInfo(info map[string]interface{}) map[string]interface{} {
	if info == nil {
		return nil
	}
	redacted := make(map[string]interface{}, len(info))
	for k, v := range info {
		redacted[k] = v
	}
	for _, key := range []string{"serialized_runtime_env", "serializedRuntimeEnv"} {
		if val, exists := redacted[key]; exists {
			if s, ok := val.(string); ok {
				redacted[key] = RedactSerializedRuntimeEnv(s)
			}
		}
	}
	return redacted
}

// RedactStateRows returns state API rows with every runtime_env-bearing field
// masked without mutating the input slice or row maps, aligned with
// redact_state_rows in python/ray/dashboard/runtime_env_redaction.py.
func RedactStateRows(rows []map[string]interface{}) []map[string]interface{} {
	if len(rows) == 0 {
		return rows
	}
	out := make([]map[string]interface{}, len(rows))
	for i, row := range rows {
		if row == nil {
			continue
		}
		var copied map[string]interface{}
		ensureCopy := func() map[string]interface{} {
			if copied == nil {
				copied = make(map[string]interface{}, len(row))
				for k, v := range row {
					copied[k] = v
				}
			}
			return copied
		}
		for _, key := range []string{"runtime_env", "worker_runtime_env"} {
			if val, exists := row[key]; exists {
				if m, ok := val.(map[string]interface{}); ok {
					ensureCopy()[key] = RedactRuntimeEnvMap(m)
				}
			}
		}
		for _, key := range []string{"serialized_runtime_env", "serializedRuntimeEnv"} {
			if val, exists := row[key]; exists {
				if s, ok := val.(string); ok {
					ensureCopy()[key] = RedactSerializedRuntimeEnv(s)
				}
			}
		}
		if val, exists := row["runtime_env_info"]; exists {
			if m, ok := val.(map[string]interface{}); ok {
				ensureCopy()["runtime_env_info"] = RedactRuntimeEnvInfo(m)
			}
		}
		if copied != nil {
			out[i] = copied
		} else {
			out[i] = row
		}
	}
	return out
}

// RedactRuntimeEnvDeep returns a copy of payload with every nested runtime_env
// redacted, aligned with redact_runtime_env_deep in
// python/ray/dashboard/runtime_env_redaction.py.
func RedactRuntimeEnvDeep(payload interface{}) interface{} {
	switch v := payload.(type) {
	case map[string]interface{}:
		redacted := make(map[string]interface{}, len(v))
		for key, val := range v {
			switch key {
			case "runtime_env", "worker_runtime_env":
				if m, ok := val.(map[string]interface{}); ok {
					redacted[key] = RedactRuntimeEnvMap(m)
				} else {
					redacted[key] = val
				}
			case "serialized_runtime_env", "serializedRuntimeEnv":
				if s, ok := val.(string); ok {
					redacted[key] = RedactSerializedRuntimeEnv(s)
				} else {
					redacted[key] = val
				}
			case "runtime_env_info":
				if m, ok := val.(map[string]interface{}); ok {
					redacted[key] = RedactRuntimeEnvInfo(m)
				} else {
					redacted[key] = val
				}
			default:
				redacted[key] = RedactRuntimeEnvDeep(val)
			}
		}
		return redacted
	case []interface{}:
		out := make([]interface{}, len(v))
		for i, item := range v {
			out[i] = RedactRuntimeEnvDeep(item)
		}
		return out
	case []map[string]interface{}:
		out := make([]map[string]interface{}, len(v))
		for i, item := range v {
			if m, ok := RedactRuntimeEnvDeep(item).(map[string]interface{}); ok {
				out[i] = m
			}
		}
		return out
	default:
		return payload
	}
}

func marshalJSONNoEscape(v interface{}) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
