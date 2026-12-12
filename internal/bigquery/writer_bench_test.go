// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package bigquery

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"

	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/protoenc"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/schema"
)

var writerBenchClosedReady = func() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

type writerBenchSyncResult struct{}

func (writerBenchSyncResult) Ready() <-chan struct{}                   { return writerBenchClosedReady }
func (writerBenchSyncResult) GetResult(context.Context) (int64, error) { return 0, nil }
func (writerBenchSyncResult) FullResponse(context.Context) (*storagepb.AppendRowsResponse, error) {
	return nil, nil
}

type writerBenchSyncStream struct{}

func (writerBenchSyncStream) AppendRows(context.Context, [][]byte, ...managedwriter.AppendOption) (appendResult, error) {
	return writerBenchSyncResult{}, nil
}

func (writerBenchSyncStream) Close() error { return nil }

// writerBenchAsyncResult starts unready and completes asynchronously when the
// owning stream's responder closes ready, exercising Writer.Append's async
// readiness watcher and sub-request drain path without sleep jitter.
type writerBenchAsyncResult struct {
	ready chan struct{}
}

func (r *writerBenchAsyncResult) Ready() <-chan struct{} { return r.ready }

func (r *writerBenchAsyncResult) GetResult(ctx context.Context) (int64, error) {
	select {
	case <-r.ready:
		return 0, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (r *writerBenchAsyncResult) FullResponse(context.Context) (*storagepb.AppendRowsResponse, error) {
	return nil, nil
}

type writerBenchAsyncStream struct {
	mu     sync.Mutex
	closed bool
	ackCh  chan chan struct{}
	wg     sync.WaitGroup
}

func newWriterBenchAsyncStream() *writerBenchAsyncStream {
	s := &writerBenchAsyncStream{
		ackCh: make(chan chan struct{}, 256),
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for ch := range s.ackCh {
			close(ch)
		}
	}()
	return s
}

func (s *writerBenchAsyncStream) AppendRows(ctx context.Context, _ [][]byte, _ ...managedwriter.AppendOption) (appendResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ch := make(chan struct{})
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errWriterClosed
	}
	s.ackCh <- ch
	s.mu.Unlock()
	return &writerBenchAsyncResult{ready: ch}, nil
}

func (s *writerBenchAsyncStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.ackCh)
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

func benchmarkSpansDescriptor(tb testing.TB) *descriptorpb.DescriptorProto {
	tb.Helper()
	enc, err := protoenc.New(schema.SpansTableSchema())
	if err != nil {
		tb.Fatalf("protoenc.New(SpansTableSchema): %v", err)
	}
	desc := enc.Descriptor()
	if proto.Size(desc) == 0 {
		tb.Fatal("expected non-empty SpansTableSchema DescriptorProto")
	}
	return desc
}

func makeBenchSerializedRows(count, rowBytes int) [][]byte {
	rows := make([][]byte, count)
	for i := range rows {
		rows[i] = bytes.Repeat([]byte{byte('a' + (i % 26))}, rowBytes)
	}
	return rows
}

type writerBenchCase struct {
	name            string
	rowCount        int
	rowBytes        int
	maxRequestBytes int
	maxInflightReqs int
	wantMinSubReqs  int
}

func writerBenchCases() []writerBenchCase {
	return []writerBenchCase{
		{
			name:            "single_subreq",
			rowCount:        4,
			rowBytes:        512,
			maxRequestBytes: 64 * 1024,
			maxInflightReqs: 8,
			wantMinSubReqs:  1,
		},
		{
			name:            "multi_subreq",
			rowCount:        32,
			rowBytes:        1024,
			maxRequestBytes: 8 * 1024,
			maxInflightReqs: 4,
			wantMinSubReqs:  6,
		},
	}
}

func newBenchmarkWriter(
	desc *descriptorpb.DescriptorProto,
	poolSize, maxRequestBytes, maxInflightReqs int,
	async bool,
) *Writer {
	w := &Writer{
		opts: WriterOptions{
			Project:             "bench-project",
			Dataset:             "otel",
			Table:               "otel_spans",
			Signal:              "traces",
			Descriptor:          desc,
			MaxRequestBytes:     maxRequestBytes,
			MaxInflightRequests: maxInflightReqs,
			MaxInflightBytes:    64 * 1024 * 1024,
			StreamPoolSize:      poolSize,
			TraceID:             "bq-otel-bench",
		},
		lifetimeCtx: context.Background(),
		factory: func(context.Context, ...managedwriter.WriterOption) (stream, error) {
			if async {
				return newWriterBenchAsyncStream(), nil
			}
			return writerBenchSyncStream{}, nil
		},
	}
	w.ensureSlotsLocked()
	return w
}

// warmBenchmarkWriter opens every stream slot before measurement begins so
// benchmark timings isolate steady-state Writer.Append overhead.
func warmBenchmarkWriter(tb testing.TB, w *Writer, poolSize int, warmRows [][]byte) {
	tb.Helper()
	ctx := context.Background()
	for range max(1, poolSize) {
		out := w.Append(ctx, warmRows)
		if out.Err != nil || out.AcknowledgedRows != len(warmRows) {
			tb.Fatalf("warm-up Append outcome = %+v, want %d acked rows and nil err", out, len(warmRows))
		}
	}
}

// BenchmarkWriterAppend establishes a steady-state baseline for Writer.Append
// across stream_pool_size=1 and 4, single- and multi-subrequest batches, sync
// and async result delivery, and serial vs concurrent callers using the real
// SpansTableSchema protobuf descriptor.
func BenchmarkWriterAppend(b *testing.B) {
	desc := benchmarkSpansDescriptor(b)
	warmRows := makeBenchSerializedRows(1, 128)
	ctx := context.Background()

	for _, poolSize := range []int{1, 4} {
		for _, bc := range writerBenchCases() {
			rows := makeBenchSerializedRows(bc.rowCount, bc.rowBytes)
			for _, async := range []bool{false, true} {
				ackLabel := "sync"
				if async {
					ackLabel = "async"
				}
				for _, parallel := range []bool{false, true} {
					modeLabel := "serial"
					if parallel {
						modeLabel = "parallel"
					}
					subName := fmt.Sprintf("pool=%d/batch=%s/ack=%s/mode=%s", poolSize, bc.name, ackLabel, modeLabel)
					b.Run(subName, func(b *testing.B) {
						w := newBenchmarkWriter(desc, poolSize, bc.maxRequestBytes, bc.maxInflightReqs, async)
						warmBenchmarkWriter(b, w, poolSize, warmRows)

						b.ReportAllocs()
						b.ResetTimer()
						if parallel {
							b.RunParallel(func(pb *testing.PB) {
								for pb.Next() {
									out := w.Append(ctx, rows)
									if out.Err != nil || out.AcknowledgedRows != len(rows) {
										b.Fatalf("Append outcome = %+v, want %d acked rows and nil err", out, len(rows))
									}
								}
							})
						} else {
							for i := 0; i < b.N; i++ {
								out := w.Append(ctx, rows)
								if out.Err != nil || out.AcknowledgedRows != len(rows) {
									b.Fatalf("Append outcome = %+v, want %d acked rows and nil err", out, len(rows))
								}
							}
						}
						b.StopTimer()
						if err := w.Close(); err != nil {
							b.Fatalf("Writer.Close(): %v", err)
						}
					})
				}
			}
		}
	}
}

// TestBenchmarkWriterAppendHelpers smoke-tests every BenchmarkWriterAppend
// configuration under -race and verifies that the multi_subreq workload splits
// across multiple sub-requests exceeding MaxInflightRequests.
func TestBenchmarkWriterAppendHelpers(t *testing.T) {
	desc := benchmarkSpansDescriptor(t)
	warmRows := makeBenchSerializedRows(1, 128)
	ctx := context.Background()

	for _, poolSize := range []int{1, 4} {
		for _, bc := range writerBenchCases() {
			rows := makeBenchSerializedRows(bc.rowCount, bc.rowBytes)
			for _, async := range []bool{false, true} {
				ackLabel := "sync"
				if async {
					ackLabel = "async"
				}
				name := fmt.Sprintf("pool=%d/batch=%s/ack=%s", poolSize, bc.name, ackLabel)
				t.Run(name, func(t *testing.T) {
					w := newBenchmarkWriter(desc, poolSize, bc.maxRequestBytes, bc.maxInflightReqs, async)
					subReqs := splitRequestSlicesWithEnvelope(rows, w.EffectiveMaxRequestBytes(), w.envelopeOverheadBytes())
					if len(subReqs) < bc.wantMinSubReqs {
						t.Fatalf("split sub-requests = %d, want >= %d (maxReq=%d, envelope=%d)",
							len(subReqs), bc.wantMinSubReqs, w.EffectiveMaxRequestBytes(), w.envelopeOverheadBytes())
					}
					warmBenchmarkWriter(t, w, poolSize, warmRows)

					var wg sync.WaitGroup
					for range 4 {
						wg.Add(1)
						go func() {
							defer wg.Done()
							for range 3 {
								out := w.Append(ctx, rows)
								if out.Err != nil || out.AcknowledgedRows != len(rows) {
									t.Errorf("Append outcome = %+v, want %d acked rows and nil err", out, len(rows))
								}
							}
						}()
					}
					wg.Wait()
					if err := w.Close(); err != nil {
						t.Fatalf("Writer.Close(): %v", err)
					}
				})
			}
		}
	}
}
