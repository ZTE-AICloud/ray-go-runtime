// Copyright 2025 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package api

import (
	"bytes"
	"testing"

	"github.com/ray-project/ray/go/pkg/ids"
	"github.com/ray-project/ray/go/pkg/runtime/contract"
	"github.com/ray-project/ray/go/pkg/runtime/object"
)

// TestFunctionArgByValue_DeepCopy verifies that functionArgByValue deep-copies
// the NativeRayObject payload so the returned FunctionArg does not share
// backing arrays with the source (which may be recycled by the buffer pool).
func TestFunctionArgByValue_DeepCopy(t *testing.T) {
	nativeObj := object.NewNativeRayObject([]byte("payload-data"), []byte("RAW"))

	arg := functionArgByValue(nativeObj)

	if !arg.IsPassByValue() {
		t.Fatal("functionArgByValue should produce a pass-by-value arg")
	}
	if arg.Data == nil {
		t.Fatal("functionArgByValue should carry data")
	}
	if !bytes.Equal(arg.Data.Data, nativeObj.Data) {
		t.Errorf("data mismatch: got %q, want %q", arg.Data.Data, nativeObj.Data)
	}
	if !bytes.Equal(arg.Data.Metadata, nativeObj.Metadata) {
		t.Errorf("metadata mismatch: got %q, want %q", arg.Data.Metadata, nativeObj.Metadata)
	}

	// Mutating the source must not affect the copied arg.
	nativeObj.Data[0] = 'X'
	nativeObj.Metadata[0] = 'Y'
	if bytes.Equal(arg.Data.Data, nativeObj.Data) {
		t.Error("arg data shares backing array with source; expected a deep copy")
	}
	if bytes.Equal(arg.Data.Metadata, nativeObj.Metadata) {
		t.Error("arg metadata shares backing array with source; expected a deep copy")
	}
}

// TestConvertArgToFunctionArgTypedRefByRef verifies that a typed ObjectRef
// (any T, not just *ObjectRef[any]) is routed by reference. The by-ref check
// must catch every ObjectRef instantiation via the ObjectID interface shape;
// the direct *ObjectRef[any] assertion alone would miss typed refs and fall
// through to serialization, re-writing the payload into the object store.
func TestConvertArgToFunctionArgTypedRefByRef(t *testing.T) {
	ref := &ObjectRef[[]byte]{} // zero ObjectID is fine: only by-ref routing is asserted
	arg := convertArgToFunctionArg(ref)
	if !arg.IsPassByRef() {
		t.Fatal("typed ObjectRef arg routed by value, want by-ref")
	}
}

type ownerLookupStore struct {
	*recordingObjectStore
	addr []byte
}

func (s *ownerLookupStore) GetOwnerAddress(objectID *ids.ObjectID) ([]byte, error) {
	return s.addr, nil
}

type ownerWorkerContext struct {
	contract.WorkerContext
	rpcAddr []byte
}

func (w ownerWorkerContext) GetRpcAddress() []byte {
	return w.rpcAddr
}

type ownerLookupRuntime struct {
	recordingRuntime
	wc contract.WorkerContext
}

func (r ownerLookupRuntime) WorkerContext() contract.WorkerContext {
	return r.wc
}

func TestResolveObjectRefOwnerAddress(t *testing.T) {
	oid := ids.NewObjectID()
	storeAddr := []byte("store-owner-addr")
	workerAddr := []byte("worker-rpc-addr")

	rtWithStoreOwner := ownerLookupRuntime{
		recordingRuntime: recordingRuntime{store: &ownerLookupStore{recordingObjectStore: newRecordingObjectStore(), addr: storeAddr}},
		wc:               ownerWorkerContext{rpcAddr: workerAddr},
	}
	if got := resolveObjectRefOwnerAddress(oid, rtWithStoreOwner); !bytes.Equal(got, storeAddr) {
		t.Fatalf("got %q, want %q from object store", got, storeAddr)
	}

	rtFallback := ownerLookupRuntime{
		recordingRuntime: recordingRuntime{store: &ownerLookupStore{recordingObjectStore: newRecordingObjectStore(), addr: nil}},
		wc:               ownerWorkerContext{rpcAddr: workerAddr},
	}
	if got := resolveObjectRefOwnerAddress(oid, rtFallback); !bytes.Equal(got, workerAddr) {
		t.Fatalf("got %q, want %q fallback from worker context", got, workerAddr)
	}

	if got := resolveObjectRefOwnerAddress(oid, nil); got != nil {
		t.Fatalf("got %q for nil runtime, want nil", got)
	}
}
