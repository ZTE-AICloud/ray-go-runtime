// Copyright 2025 The Ray Authors.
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

package auth

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestAuthenticationConstants(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"authorization header", AuthorizationHeaderName, "authorization"},
		{"ray authorization header", RayAuthorizationHeader, "x-ray-authorization"},
		{"token cookie", AuthenticationTokenCookie, "ray-authentication-token"},
		{"bearer prefix", BearerPrefix, "Bearer "},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.got != c.want {
				t.Fatalf("%s = %q, want %q", c.name, c.got, c.want)
			}
		})
	}
}

// TestAuthModePredicates pins the case-insensitive auth mode matrix: both
// predicates must agree with the C++ GetAuthenticationMode lowercasing, and
// TokenModeEnabled must stay narrower than TokenAuthEnabled so the gRPC gate
// does not enforce in k8s mode.
func TestAuthModePredicates(t *testing.T) {
	cases := []struct {
		mode      string
		wantAny   bool
		wantToken bool
	}{
		{"token", true, true},
		{"TOKEN", true, true},
		{"Token", true, true},
		{"k8s", true, false},
		{"K8S", true, false},
		{"disabled", false, false},
		{"", false, false},
		{"unknown", false, false},
	}
	for _, c := range cases {
		t.Run(c.mode, func(t *testing.T) {
			t.Setenv("RAY_AUTH_MODE", c.mode)
			if got := TokenAuthEnabled(); got != c.wantAny {
				t.Fatalf("TokenAuthEnabled() = %v, want %v for mode %q", got, c.wantAny, c.mode)
			}
			if got := TokenModeEnabled(); got != c.wantToken {
				t.Fatalf("TokenModeEnabled() = %v, want %v for mode %q", got, c.wantToken, c.mode)
			}
		})
	}
}

func TestAuthenticationModeName(t *testing.T) {
	cases := []struct {
		mode string
		want string
	}{
		{"", "disabled"},
		{"disabled", "disabled"},
		{"unknown", "disabled"},
		{"token", "token"},
		{"TOKEN", "token"},
		{"Token", "token"},
		{"k8s", "k8s"},
		{"K8S", "k8s"},
	}
	for _, c := range cases {
		t.Run(c.mode, func(t *testing.T) {
			t.Setenv("RAY_AUTH_MODE", c.mode)
			if got := AuthenticationModeName(); got != c.want {
				t.Fatalf("AuthenticationModeName() = %q, want %q for mode %q", got, c.want, c.mode)
			}
		})
	}
}

func TestValidateRequestTokenRejectsMalformedHeader(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "secret")
	t.Setenv("RAY_AUTH_TOKEN_PATH", "")

	for _, header := range []string{
		"",
		"secret",
		"Token secret",
		"bearer secret",
		"Bearer ",
		"Bearer  ",
	} {
		if ValidateRequestToken(header) {
			t.Fatalf("ValidateRequestToken(%q) = true, want false", header)
		}
	}
}

func TestValidateRequestTokenFromEnv(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "env-token")
	t.Setenv("RAY_AUTH_TOKEN_PATH", "")

	if !ValidateRequestToken("Bearer env-token") {
		t.Fatal("expected the RAY_AUTH_TOKEN value to be accepted")
	}
	if ValidateRequestToken("Bearer other-token") {
		t.Fatal("expected a mismatched token to be rejected")
	}
}

// TestValidateRequestTokenFromFile pins the RAY_AUTH_TOKEN_PATH fallback and
// the per-call re-read so a rotated token file takes effect without a restart.
func TestValidateRequestTokenFromFile(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "")
	path := filepath.Join(t.TempDir(), "auth_token")
	if err := os.WriteFile(path, []byte("\n  file-token  \nsecond-line\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RAY_AUTH_TOKEN_PATH", path)

	// The first non-empty line is trimmed and used, mirroring ReadTokenFile.
	if !ValidateRequestToken("Bearer file-token") {
		t.Fatal("expected the trimmed first line of the token file to be accepted")
	}
	if ValidateRequestToken("Bearer second-line") {
		t.Fatal("expected only the first non-empty line to be accepted")
	}

	// Rotate the file: the loader re-reads it on every call.
	if err := os.WriteFile(path, []byte("rotated-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if !ValidateRequestToken("Bearer rotated-token") {
		t.Fatal("expected the rotated token to be accepted without a restart")
	}
	if ValidateRequestToken("Bearer file-token") {
		t.Fatal("expected the previous token to be rejected after rotation")
	}
}

func TestValidateRequestTokenNoExpectedToken(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "")
	t.Setenv("RAY_AUTH_TOKEN_PATH", filepath.Join(t.TempDir(), "missing"))

	if ValidateRequestToken("Bearer anything") {
		t.Fatal("expected validation to fail when no expected token is configured")
	}
}

// TestValidateRequestTokenK8sModeWithoutCluster verifies that k8s mode falls
// back to the k8s validator and rejects the token when the cluster environment
// is absent (no service host/port env), never to the static token.
func TestValidateRequestTokenK8sModeWithoutCluster(t *testing.T) {
	t.Setenv("RAY_AUTH_TOKEN", "env-token")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")

	// Both spellings must route to the k8s validator rather than the static
	// token comparison.
	for _, mode := range []string{"k8s", "K8S"} {
		t.Setenv("RAY_AUTH_MODE", mode)
		if ValidateRequestToken("Bearer env-token") {
			t.Fatalf("mode %q: expected the k8s validator to reject the token when the k8s client cannot initialize", mode)
		}
	}
}

func TestWithTokenAuthDisabledPassesThrough(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "")
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := WithTokenAuth([]string{"/public"}, []string{"/static/"}, next)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/jobs/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("disabled auth = %d, want 200", rec.Code)
	}
}

func TestWithTokenAuthPublicPaths(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "secret")
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := WithTokenAuth([]string{"/api/healthz"}, []string{"/static/"}, next)

	for _, path := range []string{"/api/healthz", "/static/app.js", "/static/"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("public path %q = %d, want 200", path, rec.Code)
		}
	}
	// A path that only shares a textual prefix with an exact entry is not
	// public.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/healthz/extra", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("/api/healthz/extra = %d, want 401", rec.Code)
	}
}

func TestWithTokenAuthTokenSources(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "secret")
	t.Setenv("RAY_AUTH_TOKEN_PATH", "")
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := WithTokenAuth(nil, nil, next)

	cases := []struct {
		name   string
		mutate func(*http.Request)
	}{
		{"authorization header", func(r *http.Request) {
			r.Header.Set(AuthorizationHeaderName, BearerPrefix+"secret")
		}},
		{"ray authorization header", func(r *http.Request) {
			r.Header.Set(RayAuthorizationHeader, BearerPrefix+"secret")
		}},
		{"authentication cookie", func(r *http.Request) {
			r.AddCookie(&http.Cookie{Name: AuthenticationTokenCookie, Value: "secret"})
		}},
		{"invalid ray authorization header ignored when authorization is valid", func(r *http.Request) {
			r.Header.Set(AuthorizationHeaderName, BearerPrefix+"secret")
			r.Header.Set(RayAuthorizationHeader, BearerPrefix+"wrong")
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/jobs/", nil)
			c.mutate(req)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
		})
	}

	// The standard Authorization header wins over the Ray header.
	req := httptest.NewRequest(http.MethodPost, "/api/jobs/", nil)
	req.Header.Set(AuthorizationHeaderName, BearerPrefix+"wrong")
	req.Header.Set(RayAuthorizationHeader, BearerPrefix+"secret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("invalid authorization with valid ray header = %d, want 403", rec.Code)
	}
}

// TestWithTokenAuthErrorResponses pins the rejection bodies to the aiohttp
// format: plain text, exact text without a trailing newline, and an explicit
// Content-Length.
func TestWithTokenAuthErrorResponses(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "token")
	t.Setenv("RAY_AUTH_TOKEN", "secret")
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := WithTokenAuth(nil, nil, next)

	cases := []struct {
		name string
		auth string
		code int
		body string
	}{
		{"missing", "", http.StatusUnauthorized, "Unauthorized: Missing authentication token"},
		{"invalid", BearerPrefix + "wrong", http.StatusForbidden, "Forbidden: Invalid authentication token"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/jobs/", nil)
			if c.auth != "" {
				req.Header.Set(AuthorizationHeaderName, c.auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != c.code {
				t.Fatalf("status = %d, want %d", rec.Code, c.code)
			}
			if got := rec.Body.String(); got != c.body {
				t.Fatalf("body = %q, want %q", got, c.body)
			}
			if got := rec.Header().Get("Content-Type"); got != "text/plain; charset=utf-8" {
				t.Fatalf("Content-Type = %q, want text/plain; charset=utf-8", got)
			}
			if got, want := rec.Header().Get("Content-Length"), strconv.Itoa(len(c.body)); got != want {
				t.Fatalf("Content-Length = %q, want %q", got, want)
			}
		})
	}
}

func TestExpectedTokenAllFourSources(t *testing.T) {
	t.Run("k8s service account fallback", func(t *testing.T) {
		clearTokenEnv(t)
		t.Setenv(envEnableK8sTokenAuth, "1")
		saPath := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(saPath, []byte("sa-server-token\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		oldPath := RayServiceAccountTokenPath
		RayServiceAccountTokenPath = saPath
		t.Cleanup(func() { RayServiceAccountTokenPath = oldPath })

		if got := expectedToken(); got != "sa-server-token" {
			t.Fatalf("expectedToken() = %q, want sa-server-token", got)
		}
		if !ValidateRequestToken("Bearer sa-server-token") {
			t.Fatal("expected k8s service-account token to validate")
		}
	})

	t.Run("default home path fallback", func(t *testing.T) {
		clearTokenEnv(t)
		home := t.TempDir()
		t.Setenv("HOME", home)
		writeDefaultToken(t, home, "home-server-token\n")

		if got := expectedToken(); got != "home-server-token" {
			t.Fatalf("expectedToken() = %q, want home-server-token", got)
		}
		if !ValidateRequestToken("Bearer home-server-token") {
			t.Fatal("expected default ~/.ray/auth_token to validate")
		}
	})

	t.Run("precedence matches RequestToken", func(t *testing.T) {
		clearTokenEnv(t)
		home := t.TempDir()
		t.Setenv("HOME", home)
		writeDefaultToken(t, home, "default-tok\n")

		if got := expectedToken(); got != "default-tok" {
			t.Fatalf("step 4: expectedToken() = %q, want default-tok", got)
		}

		saPath := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(saPath, []byte("sa-tok\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		oldPath := RayServiceAccountTokenPath
		RayServiceAccountTokenPath = saPath
		t.Cleanup(func() { RayServiceAccountTokenPath = oldPath })
		t.Setenv(envEnableK8sTokenAuth, "true")

		if got := expectedToken(); got != "sa-tok" {
			t.Fatalf("step 3: expectedToken() = %q, want sa-tok", got)
		}

		pathFile := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(pathFile, []byte("path-tok\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(envAuthTokenPath, pathFile)
		if got := expectedToken(); got != "path-tok" {
			t.Fatalf("step 2: expectedToken() = %q, want path-tok", got)
		}

		t.Setenv(envAuthToken, "env-tok\n")
		if got := expectedToken(); got != "env-tok" {
			t.Fatalf("step 1: expectedToken() = %q, want env-tok", got)
		}
	})

	t.Run("whitespace env and missing path are hard stops", func(t *testing.T) {
		clearTokenEnv(t)
		home := t.TempDir()
		t.Setenv("HOME", home)
		writeDefaultToken(t, home, "default-tok\n")

		t.Setenv(envAuthToken, "   \n")
		if got := expectedToken(); got != "" {
			t.Fatalf("whitespace RAY_AUTH_TOKEN: expectedToken() = %q, want empty", got)
		}

		t.Setenv(envAuthToken, "")
		t.Setenv(envAuthTokenPath, filepath.Join(t.TempDir(), "does-not-exist"))
		if got := expectedToken(); got != "" {
			t.Fatalf("missing RAY_AUTH_TOKEN_PATH: expectedToken() = %q, want empty", got)
		}
	})
}

func TestWithTokenAuthDisabledRejectsUnexpectedHeaders(t *testing.T) {
	t.Setenv("RAY_AUTH_MODE", "disabled")
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := WithTokenAuth([]string{"/public"}, []string{"/static/"}, next)

	cases := []struct {
		name     string
		path     string
		mutate   func(*http.Request)
		wantCode int
	}{
		{
			name:     "authorization bearer rejected",
			path:     "/api/jobs/",
			mutate:   func(r *http.Request) { r.Header.Set(AuthorizationHeaderName, BearerPrefix+"tok") },
			wantCode: http.StatusUnauthorized,
		},
		{
			name:     "authorization non-bearer rejected",
			path:     "/public",
			mutate:   func(r *http.Request) { r.Header.Set(AuthorizationHeaderName, "Basic abc") },
			wantCode: http.StatusUnauthorized,
		},
		{
			name:     "x-ray-authorization rejected",
			path:     "/api/jobs/",
			mutate:   func(r *http.Request) { r.Header.Set(RayAuthorizationHeader, BearerPrefix+"tok") },
			wantCode: http.StatusUnauthorized,
		},
		{
			name:     "stale cookie allowed when auth disabled",
			path:     "/api/jobs/",
			mutate:   func(r *http.Request) { r.AddCookie(&http.Cookie{Name: AuthenticationTokenCookie, Value: "old"}) },
			wantCode: http.StatusOK,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, c.path, nil)
			c.mutate(req)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != c.wantCode {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, c.wantCode, rec.Body.String())
			}
			if c.wantCode == http.StatusUnauthorized && rec.Body.String() != TokenAuthErrorMessage {
				t.Fatalf("body = %q, want TokenAuthErrorMessage", rec.Body.String())
			}
		})
	}
}

func TestMetricsAuthMiddleware(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("metrics"))
	})
	h := MetricsAuthMiddleware(next)

	t.Run("disabled passes without headers", func(t *testing.T) {
		t.Setenv("RAY_AUTH_MODE", "")
		t.Setenv("RAY_AUTH_SKIP_METRICS", "")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
	})

	t.Run("disabled rejects unexpected auth headers", func(t *testing.T) {
		t.Setenv("RAY_AUTH_MODE", "disabled")
		t.Setenv("RAY_AUTH_SKIP_METRICS", "")
		for _, hdr := range []string{AuthorizationHeaderName, RayAuthorizationHeader} {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			req.Header.Set(hdr, BearerPrefix+"tok")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("header %s: status = %d, want 401", hdr, rec.Code)
			}
		}
	})

	t.Run("enabled enforces token and WWW-Authenticate", func(t *testing.T) {
		t.Setenv("RAY_AUTH_MODE", "token")
		t.Setenv("RAY_AUTH_TOKEN", "metrics-secret")
		t.Setenv("RAY_AUTH_SKIP_METRICS", "")

		// Missing token -> 401 with WWW-Authenticate: Bearer.
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("missing token = %d, want 401", rec.Code)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
			t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
		}

		// Invalid token -> 403.
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set(AuthorizationHeaderName, BearerPrefix+"wrong")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("invalid token = %d, want 403", rec.Code)
		}

		// Valid Bearer header -> 200.
		req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set(AuthorizationHeaderName, BearerPrefix+"metrics-secret")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("valid Bearer = %d, want 200", rec.Code)
		}

		// Valid X-Ray-Authorization header -> 200.
		req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set(RayAuthorizationHeader, BearerPrefix+"metrics-secret")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("valid X-Ray-Authorization = %d, want 200", rec.Code)
		}

		// Valid cookie -> 200.
		req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.AddCookie(&http.Cookie{Name: AuthenticationTokenCookie, Value: "metrics-secret"})
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("valid cookie = %d, want 200", rec.Code)
		}
	})

	t.Run("RAY_AUTH_SKIP_METRICS allows unauthenticated scrape", func(t *testing.T) {
		t.Setenv("RAY_AUTH_MODE", "token")
		t.Setenv("RAY_AUTH_TOKEN", "metrics-secret")
		t.Setenv("RAY_AUTH_SKIP_METRICS", "1")

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("skip metrics = %d, want 200", rec.Code)
		}
	})
}
