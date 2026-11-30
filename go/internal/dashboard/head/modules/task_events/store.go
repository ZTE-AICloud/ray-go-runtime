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
	"container/list"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ray-project/ray/go/proto"
	gproto "google.golang.org/protobuf/proto"
)

const (
	defaultMaxNumTaskEvents    = 100000
	maxProfileEventsPerAttempt = 1000
)

type taskAttemptKey struct {
	taskID  string // raw binary string
	attempt int32
}

type storedTaskEvent struct {
	key   taskAttemptKey
	jobID string
	event *proto.TaskEvents
	elem  *list.Element
	seq   uint64
}

// TaskEventStore is a bounded, thread-safe in-memory store for TaskEvents,
// keyed by (task_id, attempt_number) with secondary indexes by task_id and job_id.
type TaskEventStore struct {
	mu       sync.RWMutex
	maxItems int

	byAttempt       map[taskAttemptKey]*storedTaskEvent
	byTask          map[string]map[int32]*storedTaskEvent
	byJob           map[string]map[taskAttemptKey]*storedTaskEvent
	nonTerminal     map[taskAttemptKey]struct{}
	lru             *list.List // oldest at front, newest at back
	nextSeq         uint64
	droppedAttempts map[taskAttemptKey]struct{}

	droppedStatusCount int64
}

// NewTaskEventStore creates a TaskEventStore with the given capacity.
func NewTaskEventStore(maxItems int) *TaskEventStore {
	if maxItems <= 0 {
		maxItems = defaultMaxNumTaskEvents
	}
	return &TaskEventStore{
		maxItems:        maxItems,
		byAttempt:       make(map[taskAttemptKey]*storedTaskEvent),
		byTask:          make(map[string]map[int32]*storedTaskEvent),
		byJob:           make(map[string]map[taskAttemptKey]*storedTaskEvent),
		nonTerminal:     make(map[taskAttemptKey]struct{}),
		lru:             list.New(),
		droppedAttempts: make(map[taskAttemptKey]struct{}),
	}
}

// Len returns the number of task attempts currently stored.
func (s *TaskEventStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byAttempt)
}

// HasNonTerminal reports whether at least one stored task attempt is still in
// a non-terminal state (neither FINISHED nor FAILED).
func (s *TaskEventStore) HasNonTerminal() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.nonTerminal) > 0
}

// RecordDroppedAttempts records worker-side dropped task attempts.
func (s *TaskEventStore) RecordDroppedAttempts(attempts []*proto.TaskAttempt) {
	if len(attempts) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range attempts {
		if a == nil {
			continue
		}
		key := taskAttemptKey{
			taskID:  string(a.GetTaskId()),
			attempt: a.GetAttemptNumber(),
		}
		if rec, ok := s.byAttempt[key]; ok {
			s.removeRecordLocked(rec)
		}
		if _, already := s.droppedAttempts[key]; already {
			continue
		}
		s.droppedAttempts[key] = struct{}{}
		s.droppedStatusCount++
	}
}

// AddOrReplace merges incoming TaskEvents into the store, evicting the oldest
// entries when capacity is exceeded.
func (s *TaskEventStore) AddOrReplace(ev *proto.TaskEvents) {
	if ev == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := taskAttemptKey{taskID: string(ev.GetTaskId()), attempt: ev.GetAttemptNumber()}
	if existing, ok := s.byAttempt[key]; ok {
		mergeTaskEvents(existing.event, ev)
		if isTerminalTaskStatus(latestStatus(existing.event)) {
			delete(s.nonTerminal, key)
		} else {
			s.nonTerminal[key] = struct{}{}
		}
		s.nextSeq++
		existing.seq = s.nextSeq
		s.lru.MoveToBack(existing.elem)
		return
	}

	for len(s.byAttempt) >= s.maxItems {
		s.evictOldestLocked()
	}

	cloned := gproto.Clone(ev).(*proto.TaskEvents)
	if cloned.ProfileEvents != nil && len(cloned.ProfileEvents.Events) > maxProfileEventsPerAttempt {
		cloned.ProfileEvents.Events = cloned.ProfileEvents.Events[:maxProfileEventsPerAttempt]
	}
	s.nextSeq++
	rec := &storedTaskEvent{
		key:   key,
		jobID: string(ev.GetJobId()),
		event: cloned,
		seq:   s.nextSeq,
	}
	rec.elem = s.lru.PushBack(rec)
	s.byAttempt[key] = rec
	if !isTerminalTaskStatus(latestStatus(cloned)) {
		s.nonTerminal[key] = struct{}{}
	}

	if s.byTask[key.taskID] == nil {
		s.byTask[key.taskID] = make(map[int32]*storedTaskEvent)
	}
	s.byTask[key.taskID][key.attempt] = rec

	if rec.jobID != "" {
		if s.byJob[rec.jobID] == nil {
			s.byJob[rec.jobID] = make(map[taskAttemptKey]*storedTaskEvent)
		}
		s.byJob[rec.jobID][key] = rec
	}
}

func (s *TaskEventStore) removeRecordLocked(rec *storedTaskEvent) {
	if rec.elem != nil {
		s.lru.Remove(rec.elem)
	}
	delete(s.byAttempt, rec.key)
	delete(s.nonTerminal, rec.key)
	if m := s.byTask[rec.key.taskID]; m != nil {
		delete(m, rec.key.attempt)
		if len(m) == 0 {
			delete(s.byTask, rec.key.taskID)
		}
	}
	if rec.jobID != "" {
		if m := s.byJob[rec.jobID]; m != nil {
			delete(m, rec.key)
			if len(m) == 0 {
				delete(s.byJob, rec.jobID)
			}
		}
	}
}

func (s *TaskEventStore) evictOldestLocked() {
	front := s.lru.Front()
	if front == nil {
		return
	}
	rec := front.Value.(*storedTaskEvent)
	s.removeRecordLocked(rec)
	s.droppedStatusCount++
}

func mergeTaskEvents(dst, src *proto.TaskEvents) {
	if len(dst.JobId) == 0 && len(src.JobId) > 0 {
		dst.JobId = append([]byte(nil), src.JobId...)
	}
	if src.TaskInfo != nil {
		if dst.TaskInfo == nil {
			dst.TaskInfo = gproto.Clone(src.TaskInfo).(*proto.TaskInfoEntry)
		} else {
			gproto.Merge(dst.TaskInfo, src.TaskInfo)
		}
	}
	if src.StateUpdates != nil {
		if dst.StateUpdates == nil {
			dst.StateUpdates = gproto.Clone(src.StateUpdates).(*proto.TaskStateUpdate)
		} else {
			mergeStateUpdates(dst.StateUpdates, src.StateUpdates)
		}
	}
	if src.ProfileEvents != nil {
		if dst.ProfileEvents == nil {
			dst.ProfileEvents = gproto.Clone(src.ProfileEvents).(*proto.ProfileEvents)
		} else if remaining := maxProfileEventsPerAttempt - len(dst.ProfileEvents.Events); remaining > 0 {
			toAdd := src.ProfileEvents.Events
			if len(toAdd) > remaining {
				toAdd = toAdd[:remaining]
			}
			dst.ProfileEvents.Events = append(dst.ProfileEvents.Events, toAdd...)
		}
		if len(dst.ProfileEvents.Events) > maxProfileEventsPerAttempt {
			dst.ProfileEvents.Events = dst.ProfileEvents.Events[:maxProfileEventsPerAttempt]
		}
	}
}

func mergeStateUpdates(dst, src *proto.TaskStateUpdate) {
	if len(src.NodeId) > 0 {
		dst.NodeId = append([]byte(nil), src.NodeId...)
	}
	if len(src.WorkerId) > 0 {
		dst.WorkerId = append([]byte(nil), src.WorkerId...)
	}
	if src.WorkerPid != nil {
		v := *src.WorkerPid
		dst.WorkerPid = &v
	}
	if src.ErrorInfo != nil {
		dst.ErrorInfo = gproto.Clone(src.ErrorInfo).(*proto.RayErrorInfo)
	}
	if src.IsDebuggerPaused != nil {
		v := *src.IsDebuggerPaused
		dst.IsDebuggerPaused = &v
	}
	if src.ActorReprName != nil {
		v := *src.ActorReprName
		dst.ActorReprName = &v
	}
	if src.TaskLogInfo != nil {
		if dst.TaskLogInfo == nil {
			dst.TaskLogInfo = gproto.Clone(src.TaskLogInfo).(*proto.TaskLogInfo)
		} else {
			gproto.Merge(dst.TaskLogInfo, src.TaskLogInfo)
		}
	}
	if len(src.StateTsNs) > 0 {
		if dst.StateTsNs == nil {
			dst.StateTsNs = make(map[int32]int64, len(src.StateTsNs))
		}
		for k, v := range src.StateTsNs {
			dst.StateTsNs[k] = v
		}
	}
}

// Query answers a GetTaskEventsRequest against the in-memory store.
func (s *TaskEventStore) Query(req *proto.GetTaskEventsRequest) *proto.GetTaskEventsReply {
	s.mu.RLock()
	defer s.mu.RUnlock()

	candidates := s.selectCandidatesLocked(req.GetFilters())
	limit := int(req.GetLimit())
	matched := make([]*proto.TaskEvents, 0, len(candidates))
	var truncated int64

	for _, rec := range candidates {
		if !passesFilters(rec.event, req.GetFilters()) {
			continue
		}
		if limit > 0 && len(matched) >= limit {
			truncated++
			continue
		}
		matched = append(matched, gproto.Clone(rec.event).(*proto.TaskEvents))
	}

	return &proto.GetTaskEventsReply{
		Status:                      &proto.GcsStatus{Code: 0},
		EventsByTask:                matched,
		NumProfileTaskEventsDropped: 0,
		NumStatusTaskEventsDropped:  int32(s.droppedStatusCount),
		NumTotalStored:              int64(len(s.byAttempt)),
		NumTruncated:                truncated,
	}
}

func (s *TaskEventStore) selectCandidatesLocked(filters *proto.GetTaskEventsRequest_Filters) []*storedTaskEvent {
	if filters != nil {
		// Index lookup by task_id if there is a single EQUAL task filter.
		var eqTaskIDs []string
		for _, f := range filters.GetTaskFilters() {
			if f.GetPredicate() == proto.FilterPredicate_EQUAL {
				eqTaskIDs = append(eqTaskIDs, string(f.GetTaskId()))
			}
		}
		if len(eqTaskIDs) == 1 {
			m := s.byTask[eqTaskIDs[0]]
			out := make([]*storedTaskEvent, 0, len(m))
			for _, rec := range m {
				out = append(out, rec)
			}
			sort.Slice(out, func(i, j int) bool { return out[i].seq > out[j].seq })
			return out
		}

		// Index lookup by job_id if there is a single EQUAL job filter.
		var eqJobIDs []string
		for _, f := range filters.GetJobFilters() {
			if f.GetPredicate() == proto.FilterPredicate_EQUAL {
				eqJobIDs = append(eqJobIDs, string(f.GetJobId()))
			}
		}
		if len(eqJobIDs) == 1 {
			m := s.byJob[eqJobIDs[0]]
			out := make([]*storedTaskEvent, 0, len(m))
			for _, rec := range m {
				out = append(out, rec)
			}
			sort.Slice(out, func(i, j int) bool { return out[i].seq > out[j].seq })
			return out
		}
	}

	out := make([]*storedTaskEvent, 0, len(s.byAttempt))
	for elem := s.lru.Back(); elem != nil; elem = elem.Prev() {
		out = append(out, elem.Value.(*storedTaskEvent))
	}
	return out
}

func applyPredicate[T comparable](pred proto.FilterPredicate, actual, expected T) bool {
	switch pred {
	case proto.FilterPredicate_EQUAL:
		return actual == expected
	case proto.FilterPredicate_NOT_EQUAL:
		return actual != expected
	default:
		return false
	}
}

func isTerminalTaskStatus(st proto.TaskStatus) bool {
	return st == proto.TaskStatus_FINISHED || st == proto.TaskStatus_FAILED
}

func latestStatus(ev *proto.TaskEvents) proto.TaskStatus {
	latest := proto.TaskStatus_NIL
	for statusInt := range ev.GetStateUpdates().GetStateTsNs() {
		st := proto.TaskStatus(statusInt)
		if st > latest {
			latest = st
		}
	}
	return latest
}

func latestStateName(ev *proto.TaskEvents) string {
	return latestStatus(ev).String()
}

func markTaskAttemptFailed(ev *proto.TaskEvents, tsNs int64, errMsg string) bool {
	if ev == nil || isTerminalTaskStatus(latestStatus(ev)) {
		return false
	}
	if tsNs <= 0 {
		tsNs = time.Now().UnixNano()
	}
	if ev.StateUpdates == nil {
		ev.StateUpdates = &proto.TaskStateUpdate{}
	}
	if ev.StateUpdates.StateTsNs == nil {
		ev.StateUpdates.StateTsNs = make(map[int32]int64)
	}
	ev.StateUpdates.StateTsNs[int32(proto.TaskStatus_FAILED)] = tsNs
	if errMsg != "" {
		ev.StateUpdates.ErrorInfo = &proto.RayErrorInfo{
			ErrorMessage: errMsg,
			ErrorType:    proto.ErrorType_WORKER_DIED,
		}
	}
	return true
}

// MarkJobTasksFailed transitions all non-terminal task attempts belonging to
// jobID to FAILED. Returns the number of attempts updated.
func (s *TaskEventStore) MarkJobTasksFailed(jobID []byte, tsNs int64, errMsg string) int {
	if len(jobID) == 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	records := s.byJob[string(jobID)]
	updated := 0
	for _, rec := range records {
		if markTaskAttemptFailed(rec.event, tsNs, errMsg) {
			delete(s.nonTerminal, rec.key)
			updated++
		}
	}
	return updated
}

// DeadWorkerInfo carries the failure timestamp and error message for a dead worker.
type DeadWorkerInfo struct {
	TsNs   int64
	ErrMsg string
}

// MarkWorkersTasksFailed transitions all non-terminal task attempts executed by
// any worker in deadWorkers (keyed by raw binary workerID string) to FAILED in
// a single pass under one write lock acquisition. Returns the number of
// attempts updated.
func (s *TaskEventStore) MarkWorkersTasksFailed(deadWorkers map[string]DeadWorkerInfo) int {
	if len(deadWorkers) == 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	updated := 0
	for _, rec := range s.byAttempt {
		wid := rec.event.GetStateUpdates().GetWorkerId()
		if len(wid) == 0 {
			continue
		}
		info, dead := deadWorkers[string(wid)]
		if !dead {
			continue
		}
		if markTaskAttemptFailed(rec.event, info.TsNs, info.ErrMsg) {
			delete(s.nonTerminal, rec.key)
			updated++
		}
	}
	return updated
}

// MarkWorkerTasksFailed transitions all non-terminal task attempts executed by
// workerID to FAILED. Returns the number of attempts updated.
func (s *TaskEventStore) MarkWorkerTasksFailed(workerID []byte, tsNs int64, errMsg string) int {
	if len(workerID) == 0 {
		return 0
	}
	return s.MarkWorkersTasksFailed(map[string]DeadWorkerInfo{
		string(workerID): {TsNs: tsNs, ErrMsg: errMsg},
	})
}

func passesFilters(ev *proto.TaskEvents, filters *proto.GetTaskEventsRequest_Filters) bool {
	if filters == nil {
		return ev.TaskInfo != nil
	}
	ti := ev.GetTaskInfo()
	if ti == nil {
		return false
	}
	if filters.GetExcludeDriver() && ti.GetType() == proto.TaskType_DRIVER_TASK {
		return false
	}
	for _, f := range filters.GetTaskFilters() {
		if !applyPredicate(f.GetPredicate(), string(ev.GetTaskId()), string(f.GetTaskId())) {
			return false
		}
	}
	for _, f := range filters.GetJobFilters() {
		if !applyPredicate(f.GetPredicate(), string(ti.GetJobId()), string(f.GetJobId())) {
			return false
		}
	}
	for _, f := range filters.GetActorFilters() {
		if !applyPredicate(f.GetPredicate(), string(ti.GetActorId()), string(f.GetActorId())) {
			return false
		}
	}
	for _, f := range filters.GetTaskNameFilters() {
		if !applyPredicate(f.GetPredicate(), strings.ToLower(ti.GetName()), strings.ToLower(f.GetTaskName())) {
			return false
		}
	}
	if len(filters.GetStateFilters()) > 0 {
		stateName := strings.ToLower(latestStateName(ev))
		for _, f := range filters.GetStateFilters() {
			if !applyPredicate(f.GetPredicate(), stateName, strings.ToLower(f.GetState())) {
				return false
			}
		}
	}
	return true
}
