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

package objectstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"unsafe"

	"github.com/ray-project/ray/go/pkg/ids"
	"github.com/ray-project/ray/go/pkg/runtime/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestObject constructs a test object. Shared by the native and local-mode
// object store tests (the latter now live in the pure-Go localstore package).
func newTestObject(data, metadata string, contained [][]byte) *object.NativeRayObject {
	return &object.NativeRayObject{
		Data:               []byte(data),
		Metadata:           []byte(metadata),
		ContainedObjectIds: contained,
	}
}

// newObjectID generates a random ObjectID pointer.
func newObjectID() *ids.ObjectID {
	id := ids.NewObjectID()
	return &id
}

func TestNewNativeObjectStore(t *testing.T) {
	lock := &sync.RWMutex{}
	store := NewNativeObjectStore(lock)
	require.NotNil(t, store)
	assert.Same(t, lock, store.shutdownLock)
}

func TestGetRawWithContext_AlreadyCancelled(t *testing.T) {
	store := NewNativeObjectStore(&sync.RWMutex{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := store.GetRawWithContext(ctx, []*ids.ObjectID{newObjectID()}, -1, "RAW")
	assert.Error(t, err)
	assert.Equal(t, context.Canceled, err)
}

// nativeGetView/nativeWait/nativeDelete return early on empty input without
// touching the C++ runtime, so they can be tested safely.
func TestNativeGetView_EmptyInput(t *testing.T) {
	store := NewNativeObjectStore(&sync.RWMutex{})

	result, err := store.nativeGetView(nil, 1000)
	require.NoError(t, err)
	assert.Empty(t, result)
}

func TestNativeWait_EmptyInput(t *testing.T) {
	store := NewNativeObjectStore(&sync.RWMutex{})

	result, err := store.nativeWait(nil, 0, 1000, false)
	require.NoError(t, err)
	assert.Empty(t, result)
}

func TestDecodeWaitResult_FailureReturnsError(t *testing.T) {
	// CgoErrorHandler returns a zero CWaitResult{nil, 0} on C++ exception.
	// For a non-empty wait request this must surface as an error instead of
	// an empty ready slice.
	result, err := decodeWaitResult(nil, 0, 2)
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "CObjectStore_Wait failed")

	// Mismatched result count must also fail.
	flags := []bool{true}
	result, err = decodeWaitResult(unsafe.Pointer(&flags[0]), 1, 2)
	require.Error(t, err)
	assert.Nil(t, result)
}

func TestDecodeWaitResult_ValidFlags(t *testing.T) {
	flags := []bool{true, false, true}
	result, err := decodeWaitResult(unsafe.Pointer(&flags[0]), len(flags), len(flags))
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false, true}, result)
}

func TestNativeDelete_EmptyInput(t *testing.T) {
	store := NewNativeObjectStore(&sync.RWMutex{})

	err := store.nativeDelete(nil, false)
	require.NoError(t, err)
}

func TestNativeObjectStoreInterfaceCompliance(t *testing.T) {
	// Compile-time check that NativeObjectStore implements object.ObjectStore.
	var _ object.ObjectStore = (*NativeObjectStore)(nil)
}

func TestCgoByteSlice_NilAndEmptyDoNotPanic(t *testing.T) {
	ptr, size, pinner := cgoByteSlice(nil)
	pinner.Unpin()
	assert.Nil(t, ptr)
	assert.Equal(t, 0, int(size))

	// Non-nil empty slice must not panic on &data[0].
	ptr, size, pinner = cgoByteSlice([]byte{})
	pinner.Unpin()
	assert.Nil(t, ptr)
	assert.Equal(t, 0, int(size))

	data := []byte("abc")
	ptr, size, pinner = cgoByteSlice(data)
	defer pinner.Unpin()
	assert.NotNil(t, ptr)
	assert.Equal(t, 3, int(size))
}

func TestPutOwnedWithOps_RollsBackLocalRefOnFailure(t *testing.T) {
	obj := newTestObject("payload", "meta", nil)

	t.Run("WriteFailureReleasesBufferAndRemovesLocalRef", func(t *testing.T) {
		expectedID := newObjectID()
		var releasedHandle uint64
		var removedID *ids.ObjectID
		sealCalled := false

		gotID, err := putOwnedWithOps(
			obj,
			func([]byte, int) (*ids.ObjectID, uintptr, uint64, error) {
				return expectedID, 0x1000, 42, nil
			},
			func(uint64, uintptr, []byte) error {
				return errors.New("write failed")
			},
			func(*ids.ObjectID) error {
				sealCalled = true
				return nil
			},
			func(h uint64) { releasedHandle = h },
			func(id *ids.ObjectID) error {
				removedID = id
				return nil
			},
		)

		require.Error(t, err)
		assert.Nil(t, gotID)
		assert.False(t, sealCalled)
		assert.Equal(t, uint64(42), releasedHandle)
		assert.Equal(t, expectedID, removedID)
	})

	t.Run("SealFailureReleasesBufferAndRemovesLocalRef", func(t *testing.T) {
		expectedID := newObjectID()
		var releasedHandle uint64
		var removedID *ids.ObjectID

		gotID, err := putOwnedWithOps(
			obj,
			func([]byte, int) (*ids.ObjectID, uintptr, uint64, error) {
				return expectedID, 0x1000, 99, nil
			},
			func(uint64, uintptr, []byte) error { return nil },
			func(*ids.ObjectID) error { return errors.New("seal failed") },
			func(h uint64) { releasedHandle = h },
			func(id *ids.ObjectID) error {
				removedID = id
				return nil
			},
		)

		require.Error(t, err)
		assert.Nil(t, gotID)
		assert.Equal(t, uint64(99), releasedHandle)
		assert.Equal(t, expectedID, removedID)
	})

	t.Run("ZeroHandleSealFailureRemovesLocalRef", func(t *testing.T) {
		expectedID := newObjectID()
		var removedID *ids.ObjectID
		releaseCalled := false

		gotID, err := putOwnedWithOps(
			obj,
			func([]byte, int) (*ids.ObjectID, uintptr, uint64, error) {
				return expectedID, 0, 0, nil
			},
			func(uint64, uintptr, []byte) error { return nil },
			func(*ids.ObjectID) error { return errors.New("seal failed") },
			func(uint64) { releaseCalled = true },
			func(id *ids.ObjectID) error {
				removedID = id
				return nil
			},
		)

		require.Error(t, err)
		assert.Nil(t, gotID)
		assert.False(t, releaseCalled)
		assert.Equal(t, expectedID, removedID)
	})

	t.Run("SuccessReleasesBufferWithoutRemovingLocalRef", func(t *testing.T) {
		expectedID := newObjectID()
		var releasedHandle uint64
		removeCalled := false

		gotID, err := putOwnedWithOps(
			obj,
			func([]byte, int) (*ids.ObjectID, uintptr, uint64, error) {
				return expectedID, 0x1000, 77, nil
			},
			func(uint64, uintptr, []byte) error { return nil },
			func(*ids.ObjectID) error { return nil },
			func(h uint64) { releasedHandle = h },
			func(*ids.ObjectID) error {
				removeCalled = true
				return nil
			},
		)

		require.NoError(t, err)
		assert.Equal(t, expectedID, gotID)
		assert.Equal(t, uint64(77), releasedHandle)
		assert.False(t, removeCalled)
	})
}
