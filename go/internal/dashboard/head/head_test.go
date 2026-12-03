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
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestRunPublishesDashboardAddressWithoutScheme verifies that DashboardHead.Run
// publishes the dashboard address to GCS KV in scheme-less "host:port" form,
// aligned with the Python head. The Python state API client
// (ray_address_to_api_server_url in dashboard/utils.py) prepends "http://"
// itself; writing a scheme here produces "http://http://host:port" and breaks
// every ray list/summary/get state command. Regression test for the Go
// dashboard head double-scheme bug.
func TestRunPublishesDashboardAddressWithoutScheme(t *testing.T) {
	srv := newMockInternalKVServer()
	addr, stop := startMockGCS(t, srv)
	defer stop()

	client, err := NewGCSClient(context.Background(), addr, WithClusterID("0123456789abcdef"))
	if err != nil {
		t.Fatalf("NewGCSClient: %v", err)
	}
	defer client.Close()

	cfg := &HeadConfig{
		HTTPHost:      "127.0.0.1",
		HTTPPort:      8265,
		GCSAddress:    addr,
		NodeIPAddress: "127.0.0.1",
		Minimal:       true,
		ServeFrontend: false,
	}

	head := New(cfg, client, nil)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- head.Run(ctx) }()

	// Give Run a moment to write the dashboard address KV.
	deadline := time.Now().Add(3 * time.Second)
	var stored []byte
	for time.Now().Before(deadline) {
		reply, err := client.InternalKVGet(context.Background(), "dashboard", "dashboard")
		if err == nil && reply != nil && len(reply.Value) > 0 {
			stored = reply.Value
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}

	if len(stored) == 0 {
		t.Fatal("dashboard address was not published to GCS KV")
	}
	got := string(stored)
	if strings.Contains(got, "http://") {
		t.Fatalf("dashboard address %q must be scheme-less (host:port), got a scheme", got)
	}
	if got != "127.0.0.1:8265" {
		t.Fatalf("dashboard address = %q, want %q", got, "127.0.0.1:8265")
	}
}

func TestRunEphemeralPortPublishesActualBoundPort(t *testing.T) {
	srv := newMockInternalKVServer()
	addr, stop := startMockGCS(t, srv)
	defer stop()

	client, err := NewGCSClient(context.Background(), addr, WithClusterID("0123456789abcdef"))
	if err != nil {
		t.Fatalf("NewGCSClient: %v", err)
	}
	defer client.Close()

	cfg := &HeadConfig{
		HTTPHost:      "127.0.0.1",
		HTTPPort:      0,
		GCSAddress:    addr,
		NodeIPAddress: "127.0.0.1",
		Minimal:       true,
		ServeFrontend: true,
	}

	h := New(cfg, client, nil)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- h.Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	var stored string
	for time.Now().Before(deadline) {
		reply, err := client.InternalKVGet(context.Background(), "dashboard", "dashboard")
		if err == nil && reply != nil && len(reply.Value) > 0 {
			stored = string(reply.Value)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}

	if stored == "" {
		t.Fatal("dashboard address was not published to GCS KV")
	}
	host, portStr, err := net.SplitHostPort(stored)
	if err != nil {
		t.Fatalf("invalid published address %q: %v", stored, err)
	}
	boundPort, err := strconv.Atoi(portStr)
	if err != nil || boundPort <= 0 {
		t.Fatalf("published port = %q (cfg.HTTPPort=%d), want > 0", portStr, cfg.HTTPPort)
	}
	if host != "127.0.0.1" {
		t.Fatalf("published host = %q, want 127.0.0.1", host)
	}
	if boundPort != cfg.HTTPPort {
		t.Fatalf("published port %d != cfg.HTTPPort %d", boundPort, cfg.HTTPPort)
	}
}

func TestRunPortInUseReturnsBindErrorAndRetriesWhenConfigured(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen occupied port: %v", err)
	}
	defer occupied.Close()
	occupiedPort := occupied.Addr().(*net.TCPAddr).Port

	srv := newMockInternalKVServer()
	addr, stop := startMockGCS(t, srv)
	defer stop()

	client, err := NewGCSClient(context.Background(), addr, WithClusterID("0123456789abcdef"))
	if err != nil {
		t.Fatalf("NewGCSClient: %v", err)
	}
	defer client.Close()

	// With HTTPPortRetries == 0, Run must fail synchronously with a bind error
	// instead of silently swallowing it and publishing the occupied port.
	failCfg := &HeadConfig{
		HTTPHost:        "127.0.0.1",
		HTTPPort:        occupiedPort,
		HTTPPortRetries: 0,
		GCSAddress:      addr,
		NodeIPAddress:   "127.0.0.1",
		Minimal:         true,
		ServeFrontend:   true,
	}
	if err := New(failCfg, client, nil).Run(context.Background()); err == nil {
		t.Fatalf("Run with occupied port %d and retries=0 succeeded, want bind error", occupiedPort)
	}

	// With HTTPPortRetries > 0, Run retries to the next free port and publishes
	// the actual bound port to GCS KV.
	retryCfg := &HeadConfig{
		HTTPHost:        "127.0.0.1",
		HTTPPort:        occupiedPort,
		HTTPPortRetries: 10,
		GCSAddress:      addr,
		NodeIPAddress:   "127.0.0.1",
		Minimal:         true,
		ServeFrontend:   true,
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- New(retryCfg, client, nil).Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	var stored string
	for time.Now().Before(deadline) {
		reply, err := client.InternalKVGet(context.Background(), "dashboard", "dashboard")
		if err == nil && reply != nil && len(reply.Value) > 0 {
			stored = string(reply.Value)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run with retries returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}

	wantAddr := fmt.Sprintf("127.0.0.1:%d", retryCfg.HTTPPort)
	if retryCfg.HTTPPort <= occupiedPort {
		t.Fatalf("retried port = %d, want > occupied port %d", retryCfg.HTTPPort, occupiedPort)
	}
	if stored != wantAddr {
		t.Fatalf("published dashboard address = %q, want %q", stored, wantAddr)
	}
}
