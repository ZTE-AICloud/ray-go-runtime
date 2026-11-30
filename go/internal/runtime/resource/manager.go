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

// Package resource provides resource management functionality for Ray runtime.
package resource

import (
	"sync"

	"github.com/ray-project/ray/go/pkg/ids"
)

// ResourceManager provides methods to query and manage worker resource allocations.
// Corresponds to Java's resource management functionality.
type ResourceManager interface {
	// GetWorkerResourceIds returns the resource IDs allocated to a worker.
	// The returned map has resource names as keys (e.g., "GPU", "CPU") and
	// resource IDs as values (e.g., ["0", "1"] for GPUs).
	GetWorkerResourceIds(workerID ids.UniqueID) map[string][]string
	// ClearWorkerResources clears the resource allocation for a worker.
	// This is called when a worker exits to prevent memory leak from the cache.
	ClearWorkerResources(workerID ids.UniqueID)
}

// ResourceFetcher queries the backing runtime (e.g., Raylet / GCS) for the
// resource IDs allocated to a worker when not present in the local cache.
type ResourceFetcher func(workerID ids.UniqueID) map[string][]string

// Option configures a ResourceManagerImpl instance.
type Option func(*ResourceManagerImpl)

// WithResourceFetcher configures a backing fetcher used on cache misses in
// GetWorkerResourceIds.
func WithResourceFetcher(fetcher ResourceFetcher) Option {
	return func(r *ResourceManagerImpl) {
		r.fetcher = fetcher
	}
}

// ResourceManagerImpl implements ResourceManager with caching support.
type ResourceManagerImpl struct {
	// workerResources caches worker resource mappings
	workerResources map[ids.UniqueID]map[string][]string
	fetcher         ResourceFetcher
	mu              sync.RWMutex
}

// NewResourceManager creates a new ResourceManager instance.
func NewResourceManager(opts ...Option) *ResourceManagerImpl {
	rm := &ResourceManagerImpl{
		workerResources: make(map[ids.UniqueID]map[string][]string),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(rm)
		}
	}
	return rm
}

// SetResourceFetcher sets or replaces the backing resource fetcher used on
// cache misses and invalidates previously cached entries so subsequent queries
// consult the new fetcher.
func (r *ResourceManagerImpl) SetResourceFetcher(fetcher ResourceFetcher) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fetcher = fetcher
	r.workerResources = make(map[ids.UniqueID]map[string][]string)
}

// GetWorkerResourceIds returns the resource IDs allocated to a worker.
// This implementation first checks the cache, then queries the configured
// resource fetcher if needed.
func (r *ResourceManagerImpl) GetWorkerResourceIds(workerID ids.UniqueID) map[string][]string {
	// 1. Check cache first
	r.mu.RLock()
	resourceMap, ok := r.workerResources[workerID]
	fetcher := r.fetcher
	r.mu.RUnlock()

	if ok {
		return resourceMap
	}

	// 2. Query backing fetcher outside the lock to avoid blocking concurrent reads.
	resourceMap = queryRayletResources(fetcher, workerID)

	// 3. Cache the result (skip caching empty results when a live fetcher is
	// configured so transient / pre-registration misses can recover).
	if fetcher == nil || len(resourceMap) > 0 {
		r.mu.Lock()
		if existing, exists := r.workerResources[workerID]; exists {
			r.mu.Unlock()
			return existing
		}
		r.workerResources[workerID] = resourceMap
		r.mu.Unlock()
	}

	return resourceMap
}

func queryRayletResources(fetcher ResourceFetcher, workerID ids.UniqueID) map[string][]string {
	if fetcher == nil {
		return make(map[string][]string)
	}
	fetched := fetcher(workerID)
	if fetched == nil {
		return make(map[string][]string)
	}
	cloned := make(map[string][]string, len(fetched))
	for k, v := range fetched {
		cp := make([]string, len(v))
		copy(cp, v)
		cloned[k] = cp
	}
	return cloned
}

// SetWorkerResources sets the resource allocation for a worker (for testing).
// This method allows tests to simulate resource allocations.
func (r *ResourceManagerImpl) SetWorkerResources(workerID ids.UniqueID, resources map[string][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.workerResources[workerID] = resources
}

// ClearWorkerResources clears the resource allocation for a worker (for testing).
func (r *ResourceManagerImpl) ClearWorkerResources(workerID ids.UniqueID) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.workerResources, workerID)
}

// ClearAllResources clears all cached resource allocations (for testing).
func (r *ResourceManagerImpl) ClearAllResources() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.workerResources = make(map[ids.UniqueID]map[string][]string)
}
