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

package logmonitor

import (
	"errors"
	"os"
	"syscall"
)

// isSignalZeroAlive interprets the result of kill(pid, 0): nil means the
// process exists and can be signaled, and EPERM means the process exists under
// a different user/privilege context (matching psutil.Process.is_running()).
func isSignalZeroAlive(err error) bool {
	return err == nil || errors.Is(err, syscall.EPERM)
}

func defaultIsProcAlive(pid int) bool {
	process, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return isSignalZeroAlive(process.Signal(syscall.Signal(0)))
}
