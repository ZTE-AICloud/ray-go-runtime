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
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ray-project/ray/go/internal/common"
	"github.com/ray-project/ray/go/pkg/log"
)

const (
	rayletPIDEnvName           = "RAY_RAYLET_PID"
	pipeHealthCheckEnvName     = "RAY_enable_pipe_based_agent_to_parent_health_check"
	defaultParentCheckInterval = 400 * time.Millisecond
	parentDeathThreshold       = 5
)

// parentPidFn returns the current parent PID; overridable in tests.
var parentPidFn = os.Getppid

// stdinReader is the parent-lifetime pipe redirected to stdin by the raylet;
// overridable in tests.
var stdinReader io.Reader = os.Stdin

// StartParentWatcher monitors the parent raylet and cancels ctx when the raylet
// dies, mirroring Python's create_check_raylet_task. When RAY_RAYLET_PID is
// unset or invalid, the watcher is a no-op and returns an already-closed
// channel.
func StartParentWatcher(ctx context.Context, cancel context.CancelFunc) <-chan struct{} {
	rayletPid, ok := readRayletPID()
	if !ok {
		ch := make(chan struct{})
		close(ch)
		return ch
	}

	done := make(chan struct{})

	if common.EnvBool(pipeHealthCheckEnvName, false) {
		reader := stdinReader
		log.Log.Info("Checking raylet health by pipe", "raylet_pid", rayletPid)
		go func() {
			defer close(done)
			watchParentPipe(ctx, cancel, reader)
		}()
		return done
	}

	interval := parentCheckInterval()
	pidOf := parentPidFn
	log.Log.Info("Starting raylet health check",
		"raylet_pid", rayletPid,
		"interval", interval.String(),
		"threshold", parentDeathThreshold,
	)

	go func() {
		defer close(done)
		deathCount := 0
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			actual := pidOf()
			if actual == rayletPid {
				deathCount = 0
				continue
			}
			deathCount++
			log.Log.Info("Raylet considered dead",
				"death_count", deathCount,
				"threshold", parentDeathThreshold,
				"expected_pid", rayletPid,
				"actual_ppid", actual,
			)
			if deathCount >= parentDeathThreshold {
				log.Log.Info("Raylet is dead! Exiting Runtime Env Agent.",
					"expected_pid", rayletPid,
					"actual_ppid", actual,
				)
				cancel()
				return
			}
		}
	}()

	return done
}

func watchParentPipe(ctx context.Context, cancel context.CancelFunc, r io.Reader) {
	eof := make(chan struct{})
	readErr := make(chan error, 1)
	go func() {
		if _, err := io.Copy(io.Discard, r); err != nil {
			readErr <- err
			return
		}
		close(eof)
	}()

	select {
	case <-ctx.Done():
		return
	case err := <-readErr:
		log.Log.Error(err, "Raylet health check by pipe failed; the agent may outlive the raylet")
		return
	case <-eof:
		log.Log.Info("Raylet parent pipe closed (EOF). Exiting Runtime Env Agent.")
		cancel()
	}
}

func readRayletPID() (int, bool) {
	raw := strings.TrimSpace(os.Getenv(rayletPIDEnvName))
	if raw == "" {
		return 0, false
	}
	pid, err := strconv.Atoi(raw)
	if err != nil || pid <= 0 {
		log.Log.V(1).Info("Skipping raylet health check: invalid "+rayletPIDEnvName+" value", "raylet_pid", raw)
		return 0, false
	}
	return pid, true
}

func parentCheckInterval() time.Duration {
	if secs := common.EnvFloat(RuntimeEnvAgentCheckParentIntervalSEnvName, 0); secs > 0 && secs <= float64(math.MaxInt64/int64(time.Second)) {
		if d := time.Duration(secs * float64(time.Second)); d > 0 {
			return d
		}
	}
	return defaultParentCheckInterval
}
