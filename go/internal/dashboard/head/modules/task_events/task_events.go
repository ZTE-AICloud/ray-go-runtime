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

// Package task_events implements the TaskEventsHead dashboard module, which
// receives Ray task events pushed by node-level aggregators on POST /api/task_events
// and answers State API queries on POST /api/task_events/query.
package task_events

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ray-project/ray/go/internal/dashboard/head"
	"github.com/ray-project/ray/go/pkg/log"
	"github.com/ray-project/ray/go/proto"
	gproto "google.golang.org/protobuf/proto"
)

const (
	defaultReconcileInterval    = 30 * time.Second
	defaultReconcileTimeout     = 5 * time.Second
	defaultReconcileErrInterval = 60 * time.Second
	defaultJobGrace             = 15 * time.Second // RAY_gcs_mark_task_failed_on_job_done_delay_ms
	defaultWorkerGrace          = 1 * time.Second  // RAY_gcs_mark_task_failed_on_worker_dead_delay_ms
)

type gcsReconcileClient interface {
	GetAllJobInfo(ctx context.Context, req *proto.GetAllJobInfoRequest) (*proto.GetAllJobInfoReply, error)
	GetAllWorkerInfo(ctx context.Context, req *proto.GetAllWorkerInfoRequest) (*proto.GetAllWorkerInfoReply, error)
}

// TaskEventsHead implements head.HeadModule for in-head task event storage and querying.
type TaskEventsHead struct {
	cfg               *head.HeadConfig
	client            *head.GCSClient
	reconcileClient   gcsReconcileClient
	reconcileInterval time.Duration
	jobGrace          time.Duration
	workerGrace       time.Duration
	now               func() time.Time
	lastJobErrLog     time.Time
	lastWorkerErrLog  time.Time
	store             *TaskEventStore
}

func envDurationMs(envKey string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
		if ms, err := strconv.ParseInt(v, 10, 64); err == nil && ms >= 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return fallback
}

// New creates a TaskEventsHead module.
func New(cfg *head.HeadConfig, client *head.GCSClient) *TaskEventsHead {
	maxItems := defaultMaxNumTaskEvents
	if v := strings.TrimSpace(os.Getenv("RAY_task_events_max_num_task_in_gcs")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxItems = n
		}
	}
	var rc gcsReconcileClient
	if client != nil {
		rc = client
	}
	return &TaskEventsHead{
		cfg:               cfg,
		client:            client,
		reconcileClient:   rc,
		reconcileInterval: defaultReconcileInterval,
		jobGrace:          envDurationMs("RAY_gcs_mark_task_failed_on_job_done_delay_ms", defaultJobGrace),
		workerGrace:       envDurationMs("RAY_gcs_mark_task_failed_on_worker_dead_delay_ms", defaultWorkerGrace),
		now:               time.Now,
		store:             NewTaskEventStore(maxItems),
	}
}

// IsEnabled reports whether task-events-to-dashboard-head mode is enabled.
func IsEnabled() bool {
	v := strings.TrimSpace(os.Getenv("RAY_enable_task_events_to_dashboard_head"))
	return strings.EqualFold(v, "true") || v == "1"
}

// Name returns the module name matching Python's TaskEventsHead.
func (h *TaskEventsHead) Name() string {
	return "TaskEventsHead"
}

// RegisterHTTP mounts /api/task_events and /api/task_events/query on mux.
func (h *TaskEventsHead) RegisterHTTP(mux *http.ServeMux) error {
	mux.HandleFunc("POST /api/task_events", h.handleAddTaskEvents)
	mux.HandleFunc("POST /api/task_events/query", h.handleQueryTaskEvents)
	return nil
}

// maxRequestBodyBytes caps request bodies at the same limit as the Python
// dashboard (ray_constants.DASHBOARD_CLIENT_MAX_SIZE, enforced there through
// aiohttp client_max_size) so a runaway publisher cannot exhaust head memory
// with an unbounded request.
const maxRequestBodyBytes = 100 * 1024 * 1024

// Start runs a background GCS reconciliation loop that marks non-terminal
// task attempts as FAILED when their job finishes or their executing worker
// dies, preventing crashed workers or exited drivers from leaving attempts
// stuck in RUNNING until eviction.
func (h *TaskEventsHead) Start(ctx context.Context) error {
	if h.reconcileClient == nil {
		return nil
	}
	interval := h.reconcileInterval
	if interval <= 0 {
		interval = defaultReconcileInterval
	}
	go h.reconcileLoop(ctx, interval)
	return nil
}

func (h *TaskEventsHead) reconcileLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.ReconcileOnce(ctx)
		}
	}
}

// ReconcileOnce queries GCS for dead jobs and dead workers and transitions any
// still non-terminal task attempts belonging to them to FAILED once the
// configured grace period has elapsed. When no non-terminal task attempts exist
// in the store, both GCS RPCs are skipped.
func (h *TaskEventsHead) ReconcileOnce(ctx context.Context) {
	if h.reconcileClient == nil || !h.store.HasNonTerminal() {
		return
	}

	nowFn := h.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn()

	// Use independent per-RPC timeouts so a slow call does not starve the other.
	skip := true
	jobCtx, jobCancel := context.WithTimeout(ctx, defaultReconcileTimeout)
	jobReply, err := h.reconcileClient.GetAllJobInfo(jobCtx, &proto.GetAllJobInfoRequest{
		SkipSubmissionJobInfoField: &skip,
		SkipIsRunningTasksField:    &skip,
	})
	jobCancel()
	if err != nil {
		if h.lastJobErrLog.IsZero() || now.Sub(h.lastJobErrLog) >= defaultReconcileErrInterval {
			h.lastJobErrLog = now
			log.Log.Error(err, "task_events: GCS GetAllJobInfo reconciliation failed")
		}
	} else {
		for _, job := range jobReply.GetJobInfoList() {
			if !job.GetIsDead() || len(job.GetJobId()) == 0 {
				continue
			}
			endMs := int64(job.GetEndTime())
			if endMs <= 0 {
				endMs = job.GetTimestamp()
			}
			if endMs > 0 && h.jobGrace > 0 && now.Sub(time.UnixMilli(endMs)) < h.jobGrace {
				continue
			}
			tsNs := endMs * int64(time.Millisecond)
			if tsNs <= 0 {
				tsNs = now.UnixNano()
			}
			msg := fmt.Sprintf("Job finishes (%s) as driver exits. Marking all non-terminal tasks as failed.", hex.EncodeToString(job.GetJobId()))
			if n := h.store.MarkJobTasksFailed(job.GetJobId(), tsNs, msg); n > 0 {
				log.Log.V(1).Info("task_events: reconciled non-terminal tasks for dead job",
					"job_id", hex.EncodeToString(job.GetJobId()), "count", n)
			}
		}
	}

	if !h.store.HasNonTerminal() {
		return
	}

	workerCtx, workerCancel := context.WithTimeout(ctx, defaultReconcileTimeout)
	workerReply, err := h.reconcileClient.GetAllWorkerInfo(workerCtx, &proto.GetAllWorkerInfoRequest{})
	workerCancel()
	if err != nil {
		if h.lastWorkerErrLog.IsZero() || now.Sub(h.lastWorkerErrLog) >= defaultReconcileErrInterval {
			h.lastWorkerErrLog = now
			log.Log.Error(err, "task_events: GCS GetAllWorkerInfo reconciliation failed")
		}
	} else {
		deadWorkers := make(map[string]DeadWorkerInfo)
		for _, worker := range workerReply.GetWorkerTableData() {
			if worker.GetIsAlive() {
				continue
			}
			workerID := worker.GetWorkerAddress().GetWorkerId()
			if len(workerID) == 0 {
				continue
			}
			// WorkerTableData.end_time_ms is in milliseconds (matching C++
			// GcsTaskManager::MarkTasksFailedOnWorkerDead); timestamp is in seconds.
			deathMs := int64(worker.GetEndTimeMs())
			if deathMs <= 0 && worker.GetTimestamp() > 0 {
				deathMs = worker.GetTimestamp() * 1000
			}
			if deathMs > 0 && h.workerGrace > 0 && now.Sub(time.UnixMilli(deathMs)) < h.workerGrace {
				continue
			}
			tsNs := deathMs * int64(time.Millisecond)
			if tsNs <= 0 {
				tsNs = now.UnixNano()
			}
			msg := fmt.Sprintf("Worker running the task (%s) died with exit_type: %s with error_message: %s",
				hex.EncodeToString(workerID), worker.GetExitType().String(), worker.GetExitDetail())
			deadWorkers[string(workerID)] = DeadWorkerInfo{TsNs: tsNs, ErrMsg: msg}
		}
		if n := h.store.MarkWorkersTasksFailed(deadWorkers); n > 0 {
			log.Log.V(1).Info("task_events: reconciled non-terminal tasks for dead workers",
				"dead_workers", len(deadWorkers), "count", n)
		}
	}
}

// Healthy reports whether the module is healthy.
func (h *TaskEventsHead) Healthy() bool {
	return true
}

// Query answers a GetTaskEventsRequest directly from the in-memory store.
func (h *TaskEventsHead) Query(_ context.Context, req *proto.GetTaskEventsRequest) (*proto.GetTaskEventsReply, error) {
	return h.store.Query(req), nil
}

// NumStored returns the number of task attempts currently stored.
func (h *TaskEventsHead) NumStored() int {
	return h.store.Len()
}

func (h *TaskEventsHead) handleAddTaskEvents(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	var req proto.AddEventsRequest
	if err := gproto.Unmarshal(body, &req); err != nil {
		log.Log.Error(err, "failed to deserialize task events request")
		head.RESTResponse(w, http.StatusBadRequest, "Failed to deserialize task events request: "+err.Error(), nil)
		return
	}
	taskEvents, dropped, err := convertToTaskEvents(&req)
	if err != nil {
		head.RESTResponse(w, http.StatusBadRequest, err.Error(), nil)
		return
	}
	h.store.RecordDroppedAttempts(dropped)
	for _, te := range taskEvents {
		h.store.AddOrReplace(te)
	}
	head.RESTResponse(w, http.StatusOK, "", nil)
}

func (h *TaskEventsHead) handleQueryTaskEvents(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	if err != nil {
		http.Error(w, "failed to read query body", http.StatusBadRequest)
		return
	}
	var req proto.GetTaskEventsRequest
	if err := gproto.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	reply := h.store.Query(&req)
	raw, err := gproto.Marshal(reply)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}
