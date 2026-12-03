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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRedactRuntimeEnvEnabledEnvFlag(t *testing.T) {
	// Default is true when unset.
	t.Setenv(EnvDashboardRedactRuntimeEnv, "1")
	if !RedactRuntimeEnvEnabled() {
		t.Fatal("expected redaction enabled for 1")
	}
	t.Setenv(EnvDashboardRedactRuntimeEnv, "true")
	if !RedactRuntimeEnvEnabled() {
		t.Fatal("expected redaction enabled for true")
	}
	t.Setenv(EnvDashboardRedactRuntimeEnv, "0")
	if RedactRuntimeEnvEnabled() {
		t.Fatal("expected redaction disabled for 0")
	}
	t.Setenv(EnvDashboardRedactRuntimeEnv, "false")
	if RedactRuntimeEnvEnabled() {
		t.Fatal("expected redaction disabled for false")
	}
}

func TestShouldRedactRuntimeEnv(t *testing.T) {
	t.Setenv(EnvDashboardRedactRuntimeEnv, "1")

	browserReq := httptest.NewRequest(http.MethodGet, "/api/jobs/", nil)
	browserReq.Header.Set("User-Agent", "Mozilla/5.0")
	if !ShouldRedactRuntimeEnv(browserReq) {
		t.Fatal("expected browser request to be redacted when enabled")
	}

	secFetchReq := httptest.NewRequest(http.MethodGet, "/api/jobs/", nil)
	secFetchReq.Header.Set("Sec-Fetch-Mode", "cors")
	if !ShouldRedactRuntimeEnv(secFetchReq) {
		t.Fatal("expected Sec-Fetch request to be redacted when enabled")
	}

	cliReq := httptest.NewRequest(http.MethodGet, "/api/jobs/", nil)
	cliReq.Header.Set("User-Agent", "python-requests/2.31.0")
	if ShouldRedactRuntimeEnv(cliReq) {
		t.Fatal("expected non-browser CLI request not to be redacted")
	}

	t.Setenv(EnvDashboardRedactRuntimeEnv, "0")
	if ShouldRedactRuntimeEnv(browserReq) {
		t.Fatal("expected browser request not to be redacted when flag is disabled")
	}
}

func TestRedactRuntimeEnvMapDoesNotMutateInput(t *testing.T) {
	orig := map[string]interface{}{
		"working_dir": "gcs://pkg.zip",
		"env_vars": map[string]interface{}{
			"API_KEY": "super-secret",
			"DB_PASS": "hunter2",
		},
	}
	redacted := RedactRuntimeEnvMap(orig)
	if redacted["working_dir"] != "gcs://pkg.zip" {
		t.Fatalf("working_dir = %v, want gcs://pkg.zip", redacted["working_dir"])
	}
	redactedVars := redacted["env_vars"].(map[string]interface{})
	if redactedVars["API_KEY"] != RedactedPlaceholder || redactedVars["DB_PASS"] != RedactedPlaceholder {
		t.Fatalf("redacted env_vars = %v, want %q", redactedVars, RedactedPlaceholder)
	}
	// Original map must stay untouched.
	origVars := orig["env_vars"].(map[string]interface{})
	if origVars["API_KEY"] != "super-secret" {
		t.Fatalf("original env_vars mutated: %v", origVars)
	}
}

func TestRedactSerializedRuntimeEnv(t *testing.T) {
	if got := RedactSerializedRuntimeEnv(""); got != "" {
		t.Fatalf("empty = %q, want empty", got)
	}
	if got := RedactSerializedRuntimeEnv("{invalid json"); got != RedactedPlaceholder {
		t.Fatalf("malformed json = %q, want %q", got, RedactedPlaceholder)
	}
	if got := RedactSerializedRuntimeEnv(`["not", "an", "object"]`); got != RedactedPlaceholder {
		t.Fatalf("non-object json = %q, want %q", got, RedactedPlaceholder)
	}
	noSecrets := `{"working_dir": "gcs://pkg.zip"}`
	if got := RedactSerializedRuntimeEnv(noSecrets); got != noSecrets {
		t.Fatalf("no secrets = %q, want unchanged %q", got, noSecrets)
	}

	withSecrets := `{"working_dir":"gcs://pkg.zip","env_vars":{"SECRET":"top-secret"}}`
	got := RedactSerializedRuntimeEnv(withSecrets)
	if strings.Contains(got, "top-secret") {
		t.Fatalf("secret leaked in %q", got)
	}
	if !strings.Contains(got, RedactedPlaceholder) {
		t.Fatalf("expected literal %q in %q", RedactedPlaceholder, got)
	}
	var decoded map[string]interface{}
	if err := json.Unmarshal([]byte(got), &decoded); err != nil {
		t.Fatalf("unmarshal redacted json: %v", err)
	}
	vars := decoded["env_vars"].(map[string]interface{})
	if vars["SECRET"] != RedactedPlaceholder {
		t.Fatalf("decoded env_vars = %v", vars)
	}
}

func TestRedactStateRowsAndDeep(t *testing.T) {
	rows := []map[string]interface{}{
		{
			"runtime_env": map[string]interface{}{
				"env_vars": map[string]interface{}{"K1": "secret1"},
			},
			"serialized_runtime_env": `{"env_vars":{"K2":"secret2"}}`,
			"runtime_env_info": map[string]interface{}{
				"serialized_runtime_env": `{"env_vars":{"K3":"secret3"}}`,
				"uris":                   map[string]interface{}{"working_dir_uri": "gcs://a.zip"},
			},
		},
	}
	redactedRows := RedactStateRows(rows)
	raw, err := marshalJSONNoEscape(redactedRows)
	if err != nil {
		t.Fatal(err)
	}
	body := string(raw)
	for _, secret := range []string{"secret1", "secret2", "secret3"} {
		if strings.Contains(body, secret) {
			t.Fatalf("secret %q leaked in %s", secret, body)
		}
	}
	if !strings.Contains(body, RedactedPlaceholder) {
		t.Fatalf("expected placeholder in %s", body)
	}

	deep := map[string]interface{}{
		"applications": map[string]interface{}{
			"app1": map[string]interface{}{
				"deployed_app_config": map[string]interface{}{
					"runtime_env": map[string]interface{}{
						"env_vars": map[string]interface{}{"SERVE_SECRET": "s-val"},
					},
				},
			},
		},
		"run_settings": map[string]interface{}{
			"run_config": map[string]interface{}{
				"worker_runtime_env": map[string]interface{}{
					"env_vars": map[string]interface{}{"TRAIN_SECRET": "t-val"},
				},
			},
		},
	}
	redactedDeep := RedactRuntimeEnvDeep(deep)
	deepRaw, err := marshalJSONNoEscape(redactedDeep)
	if err != nil {
		t.Fatal(err)
	}
	deepStr := string(deepRaw)
	if strings.Contains(deepStr, "s-val") || strings.Contains(deepStr, "t-val") {
		t.Fatalf("deep secret leaked in %s", deepStr)
	}
	if strings.Count(deepStr, RedactedPlaceholder) != 2 {
		t.Fatalf("expected 2 redacted placeholders in %s", deepStr)
	}
}
