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

package task_events

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ray-project/ray/go/internal/dashboard/head"
	"github.com/ray-project/ray/go/proto"
	gproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTaskEventsHeadIngestMergeAndQuery(t *testing.T) {
	mod := New(&head.HeadConfig{}, nil)
	mux := http.NewServeMux()
	if err := mod.RegisterHTTP(mux); err != nil {
		t.Fatalf("RegisterHTTP: %v", err)
	}

	taskID := []byte("0123456789abcdef01234567")
	jobID := []byte("0100")

	// 1. Ingest task definition + lifecycle events via POST /api/task_events.
	addReq := &proto.AddEventsRequest{
		EventsData: &proto.RayEventsData{
			Events: []*proto.RayEvent{
				{
					EventId:   []byte("e1"),
					EventType: proto.RayEvent_TASK_DEFINITION_EVENT,
					TaskDefinitionEvent: &proto.TaskDefinitionEvent{
						TaskId:      taskID,
						TaskAttempt: 0,
						JobId:       jobID,
						TaskType:    proto.TaskType_NORMAL_TASK,
						TaskName:    "my_task",
						Language:    proto.Language_PYTHON,
						TaskFunc: &proto.FunctionDescriptor{
							FunctionDescriptor: &proto.FunctionDescriptor_PythonFunctionDescriptor{
								PythonFunctionDescriptor: &proto.PythonFunctionDescriptor{
									ModuleName:   "mod",
									FunctionName: "mod.my_task",
								},
							},
						},
					},
				},
				{
					EventId:   []byte("e2"),
					EventType: proto.RayEvent_TASK_LIFECYCLE_EVENT,
					TaskLifecycleEvent: &proto.TaskLifecycleEvent{
						TaskId:      taskID,
						TaskAttempt: 0,
						JobId:       jobID,
						StateTransitions: []*proto.TaskLifecycleEvent_StateTransition{
							{
								State:     proto.TaskStatus_FINISHED,
								Timestamp: timestamppb.Now(),
							},
						},
					},
				},
			},
			TaskEventsMetadata: &proto.TaskEventsMetadata{
				DroppedTaskAttempts: []*proto.TaskAttempt{{TaskId: []byte("drop"), AttemptNumber: 1}},
			},
		},
	}
	rawAdd, err := gproto.Marshal(addReq)
	if err != nil {
		t.Fatalf("marshal AddEventsRequest: %v", err)
	}
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/task_events", bytes.NewReader(rawAdd)))
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /api/task_events = %d (%s), want 200", rr.Code, rr.Body.String())
	}
	if mod.NumStored() != 1 {
		t.Fatalf("NumStored() = %d, want 1", mod.NumStored())
	}

	// 2. Query via POST /api/task_events/query with state filter.
	queryReq := &proto.GetTaskEventsRequest{
		Filters: &proto.GetTaskEventsRequest_Filters{
			StateFilters: []*proto.GetTaskEventsRequest_Filters_StateFilter{
				{Predicate: proto.FilterPredicate_EQUAL, State: "FINISHED"},
			},
		},
	}
	rawQuery, err := gproto.Marshal(queryReq)
	if err != nil {
		t.Fatalf("marshal GetTaskEventsRequest: %v", err)
	}
	qrr := httptest.NewRecorder()
	mux.ServeHTTP(qrr, httptest.NewRequest(http.MethodPost, "/api/task_events/query", bytes.NewReader(rawQuery)))
	if qrr.Code != http.StatusOK {
		t.Fatalf("POST /api/task_events/query = %d, want 200", qrr.Code)
	}
	var reply proto.GetTaskEventsReply
	if err := gproto.Unmarshal(qrr.Body.Bytes(), &reply); err != nil {
		t.Fatalf("unmarshal GetTaskEventsReply: %v", err)
	}
	if len(reply.EventsByTask) != 1 || reply.EventsByTask[0].GetTaskInfo().GetName() != "my_task" {
		t.Fatalf("unexpected reply: %+v", reply.EventsByTask)
	}
	if reply.GetNumStatusTaskEventsDropped() != 1 {
		t.Fatalf("NumStatusTaskEventsDropped = %d, want 1", reply.GetNumStatusTaskEventsDropped())
	}

	// 3. Query method directly (used by StateAPIManager).
	directReply, err := mod.Query(context.Background(), &proto.GetTaskEventsRequest{})
	if err != nil || len(directReply.EventsByTask) != 1 {
		t.Fatalf("Query() = (%d, %v), want (1, nil)", len(directReply.EventsByTask), err)
	}
}

type fakeGCSReconcileClient struct {
	jobs        []*proto.JobTableData
	workers     []*proto.WorkerTableData
	lastJobReq  *proto.GetAllJobInfoRequest
	jobCalls    int
	workerCalls int
}

func (f *fakeGCSReconcileClient) GetAllJobInfo(ctx context.Context, req *proto.GetAllJobInfoRequest) (*proto.GetAllJobInfoReply, error) {
	f.jobCalls++
	f.lastJobReq = req
	return &proto.GetAllJobInfoReply{JobInfoList: f.jobs}, nil
}

func (f *fakeGCSReconcileClient) GetAllWorkerInfo(ctx context.Context, req *proto.GetAllWorkerInfoRequest) (*proto.GetAllWorkerInfoReply, error) {
	f.workerCalls++
	return &proto.GetAllWorkerInfoReply{WorkerTableData: f.workers}, nil
}

func TestTaskEventsHeadReconcileDeadWorkerAndJob(t *testing.T) {
	mod := New(&head.HeadConfig{}, nil)
	baseNow := time.UnixMilli(1700000030000)
	mod.now = func() time.Time { return baseNow }

	jobDead := []byte("job-dead")
	jobDeadRecent := []byte("job-dead-recent")
	jobAlive := []byte("job-alive")
	workerDead := []byte("worker-dead")
	workerAlive := []byte("worker-alive")

	// 1. Running task on dead worker (past 1s grace) -> should become FAILED with EndTimeMs ns.
	mod.store.AddOrReplace(&proto.TaskEvents{
		TaskId:        []byte("task-dead-worker"),
		AttemptNumber: 0,
		JobId:         jobAlive,
		TaskInfo: &proto.TaskInfoEntry{
			TaskId: []byte("task-dead-worker"),
			JobId:  jobAlive,
			Name:   "dead_worker_task",
		},
		StateUpdates: &proto.TaskStateUpdate{
			WorkerId: workerDead,
			StateTsNs: map[int32]int64{
				int32(proto.TaskStatus_RUNNING): 1000,
			},
		},
	})

	// 2. Running task on dead job (past 15s grace) -> should become FAILED.
	mod.store.AddOrReplace(&proto.TaskEvents{
		TaskId:        []byte("task-dead-job"),
		AttemptNumber: 0,
		JobId:         jobDead,
		TaskInfo: &proto.TaskInfoEntry{
			TaskId: []byte("task-dead-job"),
			JobId:  jobDead,
			Name:   "dead_job_task",
		},
		StateUpdates: &proto.TaskStateUpdate{
			WorkerId: workerAlive,
			StateTsNs: map[int32]int64{
				int32(proto.TaskStatus_SUBMITTED_TO_WORKER): 2000,
			},
		},
	})

	// 3. Running task on recently-dead job (within 15s grace) -> must stay RUNNING.
	mod.store.AddOrReplace(&proto.TaskEvents{
		TaskId:        []byte("task-recent-dead-job"),
		AttemptNumber: 0,
		JobId:         jobDeadRecent,
		TaskInfo: &proto.TaskInfoEntry{
			TaskId: []byte("task-recent-dead-job"),
			JobId:  jobDeadRecent,
			Name:   "recent_dead_job_task",
		},
		StateUpdates: &proto.TaskStateUpdate{
			WorkerId: workerAlive,
			StateTsNs: map[int32]int64{
				int32(proto.TaskStatus_RUNNING): 2500,
			},
		},
	})

	// 4. Already FINISHED task on dead job -> must remain FINISHED.
	mod.store.AddOrReplace(&proto.TaskEvents{
		TaskId:        []byte("task-finished"),
		AttemptNumber: 0,
		JobId:         jobDead,
		TaskInfo: &proto.TaskInfoEntry{
			TaskId: []byte("task-finished"),
			JobId:  jobDead,
			Name:   "finished_task",
		},
		StateUpdates: &proto.TaskStateUpdate{
			WorkerId: workerDead,
			StateTsNs: map[int32]int64{
				int32(proto.TaskStatus_FINISHED): 3000,
			},
		},
	})

	// 5. Running task on alive job + alive worker -> must remain RUNNING.
	mod.store.AddOrReplace(&proto.TaskEvents{
		TaskId:        []byte("task-still-running"),
		AttemptNumber: 0,
		JobId:         jobAlive,
		TaskInfo: &proto.TaskInfoEntry{
			TaskId: []byte("task-still-running"),
			JobId:  jobAlive,
			Name:   "running_task",
		},
		StateUpdates: &proto.TaskStateUpdate{
			WorkerId: workerAlive,
			StateTsNs: map[int32]int64{
				int32(proto.TaskStatus_RUNNING): 4000,
			},
		},
	})

	exitDetail := "worker crashed with SIGKILL"
	exitType := proto.WorkerExitType_NODE_OUT_OF_MEMORY
	workerEndMs := uint64(1700000025000) // 5s before baseNow (past 1s worker grace)
	fakeClient := &fakeGCSReconcileClient{
		jobs: []*proto.JobTableData{
			{JobId: jobDead, IsDead: true, EndTime: 1700000010000},       // 20s before baseNow (past 15s grace)
			{JobId: jobDeadRecent, IsDead: true, EndTime: 1700000028000}, // 2s before baseNow (within 15s grace)
			{JobId: jobAlive, IsDead: false},
		},
		workers: []*proto.WorkerTableData{
			{
				IsAlive:       false,
				WorkerAddress: &proto.Address{WorkerId: workerDead},
				Timestamp:     1700000025, // seconds
				EndTimeMs:     workerEndMs,
				ExitType:      &exitType,
				ExitDetail:    &exitDetail,
			},
			{
				IsAlive:       true,
				WorkerAddress: &proto.Address{WorkerId: workerAlive},
			},
		},
	}
	mod.reconcileClient = fakeClient

	mod.ReconcileOnce(context.Background())

	if fakeClient.lastJobReq == nil || !fakeClient.lastJobReq.GetSkipSubmissionJobInfoField() || !fakeClient.lastJobReq.GetSkipIsRunningTasksField() {
		t.Fatalf("GetAllJobInfoRequest should set SkipSubmissionJobInfoField and SkipIsRunningTasksField, got %+v", fakeClient.lastJobReq)
	}

	reply, err := mod.Query(context.Background(), &proto.GetTaskEventsRequest{})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	byName := make(map[string]*proto.TaskEvents)
	for _, ev := range reply.GetEventsByTask() {
		byName[ev.GetTaskInfo().GetName()] = ev
	}

	if got := latestStateName(byName["dead_worker_task"]); got != "FAILED" {
		t.Errorf("dead_worker_task state = %s, want FAILED", got)
	}
	if ts := byName["dead_worker_task"].GetStateUpdates().GetStateTsNs()[int32(proto.TaskStatus_FAILED)]; ts != int64(workerEndMs)*int64(time.Millisecond) {
		t.Errorf("dead_worker_task FAILED ts = %d, want %d", ts, int64(workerEndMs)*int64(time.Millisecond))
	}
	if msg := byName["dead_worker_task"].GetStateUpdates().GetErrorInfo().GetErrorMessage(); msg != "Worker running the task (776f726b65722d64656164) died with exit_type: 4 with error_message: "+exitDetail {
		t.Errorf("dead_worker_task error = %q", msg)
	}
	if got := latestStateName(byName["dead_job_task"]); got != "FAILED" {
		t.Errorf("dead_job_task state = %s, want FAILED", got)
	}
	if msg := byName["dead_job_task"].GetStateUpdates().GetErrorInfo().GetErrorMessage(); msg != "Job finishes (6a6f622d64656164) as driver exits. Marking all non-terminal tasks as failed." {
		t.Errorf("dead_job_task error = %q", msg)
	}
	if got := latestStateName(byName["recent_dead_job_task"]); got != "RUNNING" {
		t.Errorf("recent_dead_job_task state = %s, want RUNNING (within grace period)", got)
	}
	if got := latestStateName(byName["finished_task"]); got != "FINISHED" {
		t.Errorf("finished_task state = %s, want FINISHED", got)
	}
	if got := latestStateName(byName["running_task"]); got != "RUNNING" {
		t.Errorf("running_task state = %s, want RUNNING", got)
	}
}

func TestTaskEventsHeadReconcileSkipsWhenAllTerminal(t *testing.T) {
	mod := New(&head.HeadConfig{}, nil)
	mod.store.AddOrReplace(&proto.TaskEvents{
		TaskId:        []byte("task-done"),
		AttemptNumber: 0,
		JobId:         []byte("job-1"),
		TaskInfo:      &proto.TaskInfoEntry{TaskId: []byte("task-done"), JobId: []byte("job-1"), Name: "done"},
		StateUpdates: &proto.TaskStateUpdate{
			StateTsNs: map[int32]int64{int32(proto.TaskStatus_FINISHED): 1000},
		},
	})
	fakeClient := &fakeGCSReconcileClient{}
	mod.reconcileClient = fakeClient

	mod.ReconcileOnce(context.Background())

	if fakeClient.jobCalls != 0 || fakeClient.workerCalls != 0 {
		t.Fatalf("expected 0 GCS RPCs when all stored tasks are terminal, got jobCalls=%d workerCalls=%d",
			fakeClient.jobCalls, fakeClient.workerCalls)
	}
}
