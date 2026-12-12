// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package main

import (
	"os"
	"syscall"
)

// openCAFile opens path with O_NONBLOCK so a writer-less FIFO cannot block
// open(2) outside the probe timeout before f.Stat() rejects non-regular files.
// O_NONBLOCK has no effect on regular files.
func openCAFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
