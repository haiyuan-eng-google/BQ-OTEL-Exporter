// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//go:build !unix

package main

import "os"

func openCAFile(path string) (*os.File, error) {
	return os.Open(path)
}
