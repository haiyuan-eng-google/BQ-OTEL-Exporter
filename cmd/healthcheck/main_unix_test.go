// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func runFIFOGuarded[T any](t *testing.T, fifoPath string, deadline time.Duration, fn func() T) T {
	t.Helper()
	ch := make(chan T, 1)
	go func() {
		ch <- fn()
	}()
	select {
	case res := <-ch:
		return res
	case <-time.After(deadline):
		// Unblock a goroutine stuck in blocking open(2) on the writer-less FIFO
		// so the test fails cleanly instead of hanging until the global timeout.
		if w, err := os.OpenFile(fifoPath, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			_ = w.Close()
		}
		<-ch
		t.Fatalf("operation on FIFO %q blocked past %v", fifoPath, deadline)
		var zero T
		return zero
	}
}

func TestCAFileFIFOFailsFastWithoutBlocking(t *testing.T) {
	fifoPath := filepath.Join(t.TempDir(), "ca.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("Mkfifo(%q): %v", fifoPath, err)
	}

	t.Run("loadCACertPool_rejects_fifo_promptly", func(t *testing.T) {
		start := time.Now()
		err := runFIFOGuarded(t, fifoPath, 500*time.Millisecond, func() error {
			_, loadErr := loadCACertPool(fifoPath)
			return loadErr
		})
		if err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Fatalf("loadCACertPool(fifo) = %v, want non-regular file error", err)
		}
		if elapsed := time.Since(start); elapsed >= 100*time.Millisecond {
			t.Errorf("loadCACertPool(fifo) took %v, want < 100ms", elapsed)
		}
	})

	t.Run("run_rejects_fifo_ca_file_within_timeout", func(t *testing.T) {
		var hits atomic.Int32
		tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(tlsSrv.Close)

		type runResult struct {
			code   int
			stderr string
		}
		start := time.Now()
		res := runFIFOGuarded(t, fifoPath, 500*time.Millisecond, func() runResult {
			var stderr bytes.Buffer
			code := run(context.Background(), []string{"--timeout=100ms", "--ca-file", fifoPath, tlsSrv.URL}, mapGetenv(nil), &stderr)
			return runResult{code: code, stderr: stderr.String()}
		})
		if res.code != 1 {
			t.Fatalf("run(--ca-file fifo) = %d (stderr=%q), want 1", res.code, res.stderr)
		}
		if !strings.Contains(res.stderr, "not a regular file") {
			t.Errorf("run(--ca-file fifo) stderr = %q, want non-regular file error", res.stderr)
		}
		if elapsed := time.Since(start); elapsed >= 100*time.Millisecond {
			t.Errorf("run(--ca-file fifo) took %v, want < 100ms", elapsed)
		}
		if hits.Load() != 0 {
			t.Errorf("server received %d hits, want 0", hits.Load())
		}
	})
}
