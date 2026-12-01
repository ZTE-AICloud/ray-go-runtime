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

package agent

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ray-project/ray/go/internal/runtime_env"
	"github.com/ray-project/ray/go/pkg/gcs/mockgcs"
	"github.com/ray-project/ray/go/proto"
	protobuf "google.golang.org/protobuf/proto"
)

func newTestService() *RuntimeEnvAgentService {
	config := &RuntimeEnvAgentConfig{
		GcsClient:     &mockgcs.Client{},
		Address:       "127.0.0.1",
		LoggingParams: &LoggingConfig{},
	}
	service, err := NewRuntimeEnvAgentService(config)
	if err != nil {
		panic(err)
	}
	return service
}

func TestGetOrCreateRuntimeEnv_EmptyEnv(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job"),
		SerializedRuntimeEnv: "{}",
		RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
		SourceProcess:        "test",
	}
	reply, err := service.GetOrCreateRuntimeEnv(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
		t.Errorf("expected OK status, got: %v, error message: %s", reply.Status, reply.ErrorMessage)
	}
}

func TestGetOrCreateRuntimeEnv_InvalidJSON(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job"),
		SerializedRuntimeEnv: "invalid json",
		RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
		SourceProcess:        "test",
	}
	reply, err := service.GetOrCreateRuntimeEnv(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_FAILED {
		t.Errorf("expected FAILED status for invalid JSON, got: %v", reply.Status)
	}
}

func TestDeleteRuntimeEnvIfPossible_NonExistent(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.DeleteRuntimeEnvIfPossibleRequest{
		SerializedRuntimeEnv: "{}",
		SourceProcess:        "test",
	}
	reply, err := service.DeleteRuntimeEnvIfPossible(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// A non-existent runtime env should yield a failure.
	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_FAILED {
		t.Errorf("expected FAILED status for non-existent env, got: %v", reply.Status)
	}
}

func TestGetRuntimeEnvsInfo_Empty(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.GetRuntimeEnvsInfoRequest{}
	reply, err := service.GetRuntimeEnvsInfo(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.Total != 0 {
		t.Errorf("expected 0 total envs, got: %d", reply.Total)
	}
}

func TestGetOrCreateRuntimeEnv_CachedSuccess(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job"),
		SerializedRuntimeEnv: "{}",
		RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
		SourceProcess:        "test",
	}

	// The first call creates the env.
	reply1, err := service.GetOrCreateRuntimeEnv(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply1.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
		t.Errorf("expected OK status, got: %v", reply1.Status)
	}

	// The second call is served from the cache.
	reply2, err := service.GetOrCreateRuntimeEnv(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply2.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
		t.Errorf("expected OK status, got: %v", reply2.Status)
	}
}

func TestDeleteRuntimeEnvIfPossible_Success(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	// Create an env first.
	createRequest := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job"),
		SerializedRuntimeEnv: "{}",
		RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
		SourceProcess:        "test",
	}
	_, _ = service.GetOrCreateRuntimeEnv(ctx, createRequest)

	// Then delete it.
	deleteRequest := &proto.DeleteRuntimeEnvIfPossibleRequest{
		SerializedRuntimeEnv: "{}",
		SourceProcess:        "test",
	}
	reply, err := service.DeleteRuntimeEnvIfPossible(ctx, deleteRequest)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
		t.Errorf("expected OK status, got: %v", reply.Status)
	}
}

func TestDeleteRuntimeEnvIfPossible_InvalidJSON(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.DeleteRuntimeEnvIfPossibleRequest{
		SerializedRuntimeEnv: "invalid json",
		SourceProcess:        "test",
	}
	reply, err := service.DeleteRuntimeEnvIfPossible(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_FAILED {
		t.Errorf("expected FAILED status, got: %v", reply.Status)
	}
}

func TestGetRuntimeEnvsInfo_WithLimit(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job"),
		SerializedRuntimeEnv: "{}",
		RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
		SourceProcess:        "test",
	}

	// Create a few envs.
	for i := 0; i < 5; i++ {
		_, _ = service.GetOrCreateRuntimeEnv(ctx, request)
	}

	// Query the env info.
	infoRequest := &proto.GetRuntimeEnvsInfoRequest{}
	reply, err := service.GetRuntimeEnvsInfo(ctx, infoRequest)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// All requests share the same serialized env, so only one exists.
	if reply.Total != 1 {
		t.Errorf("expected 1 total envs, got: %d", reply.Total)
	}

	if int64(len(reply.RuntimeEnvStates)) > 2 {
		t.Errorf("expected at most 2 states, got: %d", len(reply.RuntimeEnvStates))
	}
}

func TestGetRuntimeEnvsInfo_WithMultipleEnvs(t *testing.T) {
	ctx := context.Background()
	service := newTestService()

	envs := []string{
		`{"env_vars": {"VAR1": "val1"}}`,
		`{"env_vars": {"VAR2": "val2"}}`,
		`{"env_vars": {"VAR3": "val3"}}`,
	}

	for _, env := range envs {
		request := &proto.GetOrCreateRuntimeEnvRequest{
			JobId:                []byte("test_job"),
			SerializedRuntimeEnv: env,
			RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
			SourceProcess:        "test",
		}
		reply, err := service.GetOrCreateRuntimeEnv(ctx, request)
		if err != nil {
			t.Fatalf("GetOrCreateRuntimeEnv failed: %v", err)
		}
		if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
			t.Fatalf("Expected OK status, got: %v, error: %s", reply.Status, reply.ErrorMessage)
		}
	}

	request := &proto.GetRuntimeEnvsInfoRequest{}
	reply, err := service.GetRuntimeEnvsInfo(ctx, request)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.Total != 3 {
		t.Errorf("expected 3 total envs, got: %d", reply.Total)
	}
	if len(reply.RuntimeEnvStates) != 3 {
		t.Errorf("expected 3 states when limit is nil (unlimited), got: %d", len(reply.RuntimeEnvStates))
	}

	// Explicit limit=2 should truncate RuntimeEnvStates to 2 while Total stays 3.
	replyLimited, err := service.GetRuntimeEnvsInfo(ctx, &proto.GetRuntimeEnvsInfoRequest{
		Limit: protobuf.Int64(2),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if replyLimited.Total != 3 {
		t.Errorf("expected Total=3, got: %d", replyLimited.Total)
	}
	if len(replyLimited.RuntimeEnvStates) != 2 {
		t.Errorf("expected 2 states with limit=2, got: %d", len(replyLimited.RuntimeEnvStates))
	}

	// Explicit limit=0 should return 0 states while Total stays 3.
	replyZero, err := service.GetRuntimeEnvsInfo(ctx, &proto.GetRuntimeEnvsInfoRequest{
		Limit: protobuf.Int64(0),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if replyZero.Total != 3 {
		t.Errorf("expected Total=3, got: %d", replyZero.Total)
	}
	if len(replyZero.RuntimeEnvStates) != 0 {
		t.Errorf("expected 0 states with limit=0, got: %d", len(replyZero.RuntimeEnvStates))
	}

	// Explicit limit=-1 should return all states.
	replyAll, err := service.GetRuntimeEnvsInfo(ctx, &proto.GetRuntimeEnvsInfoRequest{
		Limit: protobuf.Int64(-1),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(replyAll.RuntimeEnvStates) != 3 {
		t.Errorf("expected 3 states with limit=-1, got: %d", len(replyAll.RuntimeEnvStates))
	}
}

func TestURIsParser_EmptyPlugins(t *testing.T) {
	service := newTestService()

	// Build an empty runtime env.
	env := &runtime_env.RuntimeEnv{}

	uris := service.urisParser(env)

	if len(uris) != 0 {
		t.Errorf("expected 0 URIs, got: %d", len(uris))
	}
}

func TestUnusedURIsProcessor(t *testing.T) {
	service := newTestService()

	uris := []URIWithType{
		{URI: "test_uri", URIType: "test_type"},
	}

	// Must not panic.
	service.unusedURIsProcessor(uris)
}

func TestUnusedRuntimeEnvProcessor(t *testing.T) {
	service := newTestService()

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job"),
		SerializedRuntimeEnv: "{}",
		RuntimeEnvConfig:     &proto.RuntimeEnvConfig{},
		SourceProcess:        "test",
	}
	_, _ = service.GetOrCreateRuntimeEnv(context.Background(), request)

	// While a reference is still held, unusedRuntimeEnvProcessor must NOT evict it.
	service.unusedRuntimeEnvProcessor("{}")
	if _, exists := service.envCache.Load("{}"); !exists {
		t.Error("expected still-referenced env to remain in cache")
	}

	// Decreasing the last reference triggers synchronous eviction.
	delReply, err := service.DeleteRuntimeEnvIfPossible(context.Background(), &proto.DeleteRuntimeEnvIfPossibleRequest{
		SerializedRuntimeEnv: "{}",
		SourceProcess:        "test",
	})
	if err != nil || delReply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
		t.Fatalf("DeleteRuntimeEnvIfPossible failed: err=%v, reply=%v", err, delReply)
	}

	if _, exists := service.envCache.Load("{}"); exists {
		t.Error("expected unreferenced env to be deleted from cache")
	}
}

func TestGetOrCreateRuntimeEnv_SetupTimeoutDisabledMinusOne(t *testing.T) {
	service := newTestService()

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job_minus_one"),
		SerializedRuntimeEnv: "{}",
		RuntimeEnvConfig: &proto.RuntimeEnvConfig{
			SetupTimeoutSeconds: -1,
		},
		SourceProcess: "test",
	}

	reply, err := service.GetOrCreateRuntimeEnv(context.Background(), request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_OK {
		t.Fatalf("expected OK status for setup_timeout_seconds=-1, got %v: %s", reply.Status, reply.ErrorMessage)
	}
}

type blockingTestPlugin struct {
	name string
}

func (p *blockingTestPlugin) Name() string                                { return p.name }
func (p *blockingTestPlugin) Priority() int                               { return 50 }
func (p *blockingTestPlugin) Validate(re *runtime_env.RuntimeEnv) error   { return nil }
func (p *blockingTestPlugin) GetURIs(re *runtime_env.RuntimeEnv) []string { return nil }
func (p *blockingTestPlugin) Create(ctx context.Context, uri string, re *runtime_env.RuntimeEnv, envCtx *runtime_env.RuntimeEnvContext) (int64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}
func (p *blockingTestPlugin) ModifyContext(uris []string, re *runtime_env.RuntimeEnv, envCtx *runtime_env.RuntimeEnvContext) error {
	return nil
}
func (p *blockingTestPlugin) DeleteURI(uri string) int64 { return 0 }

func TestGetOrCreateRuntimeEnv_TimeoutHintMessage(t *testing.T) {
	origRetries := RuntimeEnvRetryTimes
	RuntimeEnvRetryTimes = 1
	t.Cleanup(func() { RuntimeEnvRetryTimes = origRetries })

	service := newTestService()
	if err := service.pluginManager.AddPlugin(&blockingTestPlugin{name: "slow_plugin"}); err != nil {
		t.Fatalf("AddPlugin failed: %v", err)
	}

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job_timeout"),
		SerializedRuntimeEnv: `{"slow_plugin": "yes"}`,
		RuntimeEnvConfig: &proto.RuntimeEnvConfig{
			SetupTimeoutSeconds: 1,
		},
		SourceProcess: "test",
	}

	reply, err := service.GetOrCreateRuntimeEnv(context.Background(), request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_FAILED {
		t.Fatalf("expected FAILED status on timeout, got %v", reply.Status)
	}
	if !strings.Contains(reply.ErrorMessage, "Consider increasing the timeout in the runtime_env config") {
		t.Errorf("expected timeout hint in error message, got: %s", reply.ErrorMessage)
	}
}

func TestGetOrCreateRuntimeEnv_ConfigParseErrorDecreasesReference(t *testing.T) {
	service := newTestService()
	serializedEnv := `{"env_vars": {"K": "V"}}`

	request := &proto.GetOrCreateRuntimeEnvRequest{
		JobId:                []byte("test_job_bad_cfg"),
		SerializedRuntimeEnv: serializedEnv,
		RuntimeEnvConfig: &proto.RuntimeEnvConfig{
			SetupTimeoutSeconds: -2, // invalid: must be > 0 or -1
		},
		SourceProcess: "test",
	}

	reply, err := service.GetOrCreateRuntimeEnv(context.Background(), request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_FAILED {
		t.Fatalf("expected FAILED status for invalid config, got %v", reply.Status)
	}
	if got := service.referenceTable.GetRefCount(serializedEnv); got != 0 {
		t.Errorf("expected refCount=0 after config parse failure (no leak), got %d", got)
	}
}

func TestReferenceTable_DecreaseReferenceSynchronousCallbacks(t *testing.T) {
	var events []string
	rt := NewReferenceTable(
		func(env *runtime_env.RuntimeEnv) []URIWithType {
			return []URIWithType{{URI: "gcs://pkg.zip", URIType: "working_dir"}}
		},
		func(uris []URIWithType) {
			events = append(events, "unused_uri:"+uris[0].URI)
		},
		func(serializedEnv string) {
			events = append(events, "unused_env:"+serializedEnv)
		},
		nil,
	)

	env := &runtime_env.RuntimeEnv{}
	rt.IncreaseReference(env, "env1", "worker")
	if err := rt.DecreaseReference(env, "env1", "worker"); err != nil {
		t.Fatalf("DecreaseReference failed: %v", err)
	}

	// Both callbacks must have already run synchronously before DecreaseReference returned.
	if len(events) != 2 || events[0] != "unused_uri:gcs://pkg.zip" || events[1] != "unused_env:env1" {
		t.Fatalf("expected synchronous ordered callbacks, got: %v", events)
	}
}

func TestUnusedRuntimeEnvProcessor_DoesNotEvictReplacementEntry(t *testing.T) {
	origTTL := BadRuntimeEnvCacheTTLSeconds
	BadRuntimeEnvCacheTTLSeconds = 0
	t.Cleanup(func() { BadRuntimeEnvCacheTTLSeconds = origTTL })

	service := newTestService()
	serializedEnv := `{"env_vars": {"RACE": "1"}}`

	failedEntry := &CreatedEnvResult{Success: false, Result: "transient error"}
	service.envCache.Store(serializedEnv, failedEntry)

	// Hold the env lock while unusedRuntimeEnvProcessor schedules the TTL goroutine,
	// then replace the cache entry with a successful one before releasing the lock.
	lockIface, _ := service.envLocks.LoadOrStore(serializedEnv, &sync.Mutex{})
	lock := lockIface.(*sync.Mutex)
	lock.Lock()
	service.unusedRuntimeEnvProcessor(serializedEnv)
	newSuccessEntry := &CreatedEnvResult{Success: true, Result: "{}"}
	service.envCache.Store(serializedEnv, newSuccessEntry)
	lock.Unlock()

	time.Sleep(50 * time.Millisecond)

	cur, exists := service.envCache.Load(serializedEnv)
	if !exists || cur != newSuccessEntry {
		t.Fatalf("expected replacement success entry to survive failed-entry TTL cleanup, exists=%v cur=%v", exists, cur)
	}
}

func TestPerJobLogger_ClosesOnEvictionAndShutdown(t *testing.T) {
	service := newTestService()
	service.maxJobLoggerCount = 2

	closedJobs := make(map[string]bool)
	service.loggerMutex.Lock()
	service.perJobLoggerCache["job1"] = &PerJobLogger{
		Ts: time.Now().Add(-2 * time.Second),
		closeFn: func() error {
			closedJobs["job1"] = true
			return nil
		},
	}
	service.perJobLoggerCache["job2"] = &PerJobLogger{
		Ts: time.Now().Add(-1 * time.Second),
		closeFn: func() error {
			closedJobs["job2"] = true
			return nil
		},
	}
	service.loggerMutex.Unlock()

	// Creating job3 should evict and close job1.
	_ = service.getOrCreateLogger([]byte("job3"), nil)
	if !closedJobs["job1"] {
		t.Error("expected evicted job1 logger to be closed")
	}
	if closedJobs["job2"] {
		t.Error("expected non-evicted job2 logger to remain open")
	}

	// Shutting down the service should close remaining loggers (including job2).
	service.Close()
	if !closedJobs["job2"] {
		t.Error("expected job2 logger to be closed on service.Close()")
	}
}

func TestDecreaseReferenceRedactsSecretsInError(t *testing.T) {
	service := newTestService()
	serialized := `{"env_vars":{"API_SECRET":"super-secret-xyz"}}`
	reply, err := service.DeleteRuntimeEnvIfPossible(context.Background(), &proto.DeleteRuntimeEnvIfPossibleRequest{
		SerializedRuntimeEnv: serialized,
		SourceProcess:        "test",
	})
	if err != nil {
		t.Fatalf("unexpected rpc error: %v", err)
	}
	if reply.Status != proto.AgentRpcStatus_AGENT_RPC_STATUS_FAILED {
		t.Fatalf("status = %v, want FAILED", reply.Status)
	}
	if strings.Contains(reply.ErrorMessage, "super-secret-xyz") {
		t.Fatalf("secret leaked in error message: %q", reply.ErrorMessage)
	}
	if !strings.Contains(reply.ErrorMessage, runtime_env.RedactedPlaceholder) {
		t.Fatalf("expected redacted placeholder in error message: %q", reply.ErrorMessage)
	}
}
