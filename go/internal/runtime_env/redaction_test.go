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
	"encoding/json"
	"strings"
	"testing"
)

func TestRedactRuntimeEnv(t *testing.T) {
	if got := RedactRuntimeEnv(nil); got != nil {
		t.Fatalf("RedactRuntimeEnv(nil) = %v, want nil", got)
	}

	orig := RuntimeEnv{
		FieldWorkingDir: "gcs://pkg.zip",
		FieldEnvVars: map[string]string{
			"API_KEY":  "secret-1",
			"DB_TOKEN": "secret-2",
		},
	}
	redacted := RedactRuntimeEnv(&orig)
	if redacted == nil {
		t.Fatal("RedactRuntimeEnv returned nil")
	}
	if (*redacted)[FieldWorkingDir] != "gcs://pkg.zip" {
		t.Fatalf("working_dir = %v, want gcs://pkg.zip", (*redacted)[FieldWorkingDir])
	}
	vars := (*redacted)[FieldEnvVars].(map[string]string)
	if vars["API_KEY"] != RedactedPlaceholder || vars["DB_TOKEN"] != RedactedPlaceholder {
		t.Fatalf("redacted env_vars = %v, want %q", vars, RedactedPlaceholder)
	}
	// Original RuntimeEnv must not be mutated.
	origVars := orig[FieldEnvVars].(map[string]string)
	if origVars["API_KEY"] != "secret-1" {
		t.Fatalf("original env_vars mutated: %v", origVars)
	}
}

func TestRedactSerializedRuntimeEnv(t *testing.T) {
	if got := RedactSerializedRuntimeEnv(""); got != "" {
		t.Fatalf("empty string = %q, want empty", got)
	}
	if got := RedactSerializedRuntimeEnv("{invalid"); got != RedactedPlaceholder {
		t.Fatalf("invalid json = %q, want %q", got, RedactedPlaceholder)
	}
	if got := RedactSerializedRuntimeEnv(`[1,2,3]`); got != RedactedPlaceholder {
		t.Fatalf("array json = %q, want %q", got, RedactedPlaceholder)
	}

	noSecrets := `{"working_dir": "gcs://pkg.zip", "env_vars": {}}`
	if got := RedactSerializedRuntimeEnv(noSecrets); got != noSecrets {
		t.Fatalf("no secrets = %q, want unchanged %q", got, noSecrets)
	}

	withSecrets := `{"working_dir":"gcs://pkg.zip","env_vars":{"SECRET_A":"valA","SECRET_B":"valB"}}`
	got := RedactSerializedRuntimeEnv(withSecrets)
	if strings.Contains(got, "valA") || strings.Contains(got, "valB") {
		t.Fatalf("secret leaked in %q", got)
	}
	if !strings.Contains(got, `"SECRET_A":"<redacted>"`) {
		t.Fatalf("expected literal unescaped placeholder in %q", got)
	}

	var decoded map[string]interface{}
	if err := json.Unmarshal([]byte(got), &decoded); err != nil {
		t.Fatalf("unmarshal redacted output: %v", err)
	}
	if decoded["working_dir"] != "gcs://pkg.zip" {
		t.Fatalf("working_dir = %v, want gcs://pkg.zip", decoded["working_dir"])
	}
	envVars := decoded["env_vars"].(map[string]interface{})
	if envVars["SECRET_A"] != RedactedPlaceholder || envVars["SECRET_B"] != RedactedPlaceholder {
		t.Fatalf("decoded env_vars = %v", envVars)
	}
}

func TestRedactSerializedRuntimeEnvContext(t *testing.T) {
	rawCtx := `{"command_prefix":[],"env_vars":{"TOKEN":"ctx-secret"},"py_executable":"python3"}`
	got := RedactSerializedRuntimeEnvContext(rawCtx)
	if strings.Contains(got, "ctx-secret") {
		t.Fatalf("context secret leaked in %q", got)
	}
	if !strings.Contains(got, `"TOKEN":"<redacted>"`) {
		t.Fatalf("expected redacted TOKEN in %q", got)
	}
	if !strings.Contains(got, `"py_executable":"python3"`) {
		t.Fatalf("expected py_executable preserved in %q", got)
	}
}
