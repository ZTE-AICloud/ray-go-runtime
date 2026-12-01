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

package agent

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func TestStartParentWatcher_NoRayletPID(t *testing.T) {
	t.Setenv(rayletPIDEnvName, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := StartParentWatcher(ctx, cancel)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected already-closed done channel when RAY_RAYLET_PID is unset")
	}
	if ctx.Err() != nil {
		t.Fatalf("expected ctx not cancelled, got: %v", ctx.Err())
	}
}

func TestStartParentWatcher_PIDPollingCancelsOnParentDeath(t *testing.T) {
	t.Setenv(rayletPIDEnvName, "42424")
	t.Setenv(pipeHealthCheckEnvName, "0")
	t.Setenv(RuntimeEnvAgentCheckParentIntervalSEnvName, "0.01")

	var ppid atomic.Int64
	ppid.Store(42424)
	origParentPidFn := parentPidFn
	parentPidFn = func() int { return int(ppid.Load()) }
	t.Cleanup(func() { parentPidFn = origParentPidFn })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := StartParentWatcher(ctx, cancel)

	// Simulate parent raylet dying (re-parented to init PID 1).
	ppid.Store(1)

	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected parent watcher to cancel ctx after parent PID changed")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected watcher goroutine to exit after cancellation")
	}
}

func TestStartParentWatcher_PipeEOFCancelsContext(t *testing.T) {
	t.Setenv(rayletPIDEnvName, "42424")
	t.Setenv(pipeHealthCheckEnvName, "1")

	pr, pw := io.Pipe()
	origReader := stdinReader
	stdinReader = pr
	t.Cleanup(func() {
		stdinReader = origReader
		_ = pw.Close()
		_ = pr.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := StartParentWatcher(ctx, cancel)

	// Closing the write end simulates parent raylet death.
	_ = pw.Close()

	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected pipe watcher to cancel ctx on EOF")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected watcher goroutine to exit after pipe EOF")
	}
}
