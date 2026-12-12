// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package bigquery

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"cloud.google.com/go/bigquery/storage/managedwriter/adapt"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/api/option"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/testfakes/bqfake"
)

// The tests in this file drive the real managedwriter client through Writer,
// against an in-process Storage Write service. The stream seam used elsewhere
// cannot show how managedwriter itself retains contexts, fails requests when a
// connection is torn down, or reports a closed stream; issue #3 was a wedge
// in exactly that layer.

// fakeMode selects how storageWriteFake answers AppendRows requests.
type fakeMode int

const (
	// fakeAck acknowledges every request.
	fakeAck fakeMode = iota
	// fakeNoACK wedges the connection: requests keep arriving but none is
	// ever answered, until the client tears the connection down.
	fakeNoACK
	// fakeDeny rejects every request with PermissionDenied.
	fakeDeny
	// fakeFailOnce answers the next request with Unavailable, then
	// acknowledges.
	fakeFailOnce
	// fakeReject rejects a request with InvalidArgument and no row errors:
	// a permanent verdict on the whole request.
	fakeReject
	// fakeDeadline answers a request with the service's own
	// DeadlineExceeded, which leaves its outcome uncertain.
	fakeDeadline
)

// storageWriteFake is an in-process BigQuery Storage Write service with a
// switchable backend behavior.
type storageWriteFake struct {
	storagepb.UnimplementedBigQueryWriteServer

	mu          sync.Mutex
	mode        fakeMode
	plan        []fakeMode
	connections int
	requests    int
	ackedRows   int
}

func (f *storageWriteFake) setMode(m fakeMode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = m
}

// setPlan answers the next requests with the given modes, in order, before
// the current mode applies again.
func (f *storageWriteFake) setPlan(modes ...fakeMode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.plan = modes
}

func (f *storageWriteFake) counts() (connections, requests, ackedRows int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connections, f.requests, f.ackedRows
}

func (f *storageWriteFake) GetWriteStream(
	_ context.Context, req *storagepb.GetWriteStreamRequest,
) (*storagepb.WriteStream, error) {
	return &storagepb.WriteStream{Name: req.GetName(), Location: "us"}, nil
}

func (f *storageWriteFake) AppendRows(srv storagepb.BigQueryWrite_AppendRowsServer) error {
	f.mu.Lock()
	f.connections++
	f.mu.Unlock()
	for {
		req, err := srv.Recv()
		if err != nil {
			return nil
		}
		f.mu.Lock()
		f.requests++
		mode := f.mode
		if len(f.plan) > 0 {
			mode, f.plan = f.plan[0], f.plan[1:]
		} else if mode == fakeFailOnce {
			f.mode = fakeAck
		}
		if mode == fakeAck {
			f.ackedRows += len(req.GetProtoRows().GetRows().GetSerializedRows())
		}
		f.mu.Unlock()

		var resp *storagepb.AppendRowsResponse
		switch mode {
		case fakeNoACK:
			for {
				if _, err := srv.Recv(); err != nil {
					return nil
				}
				f.mu.Lock()
				f.requests++
				f.mu.Unlock()
			}
		case fakeDeny:
			resp = errorResponse(codes.PermissionDenied, "table access denied")
		case fakeFailOnce:
			resp = errorResponse(codes.Unavailable, "backend unavailable")
		case fakeReject:
			resp = errorResponse(codes.InvalidArgument, "request rejected")
		case fakeDeadline:
			resp = errorResponse(codes.DeadlineExceeded, "append deadline exceeded")
		default:
			resp = &storagepb.AppendRowsResponse{
				Response: &storagepb.AppendRowsResponse_AppendResult_{
					AppendResult: &storagepb.AppendRowsResponse_AppendResult{},
				},
			}
		}
		if err := srv.Send(resp); err != nil {
			return nil
		}
	}
}

func errorResponse(code codes.Code, msg string) *storagepb.AppendRowsResponse {
	return &storagepb.AppendRowsResponse{
		Response: &storagepb.AppendRowsResponse_Error{
			Error: &statuspb.Status{Code: int32(code), Message: msg},
		},
	}
}

// newManagedWriterUnderTest wires Writer to a real managedwriter client that
// talks to a fresh storageWriteFake, the same way the exporter does: one
// lifetime context owns both the client and every stream generation.
func newManagedWriterUnderTest(
	t *testing.T, maxInflight, maxRequestBytes int,
) (*Writer, *storageWriteFake, *fakeObserver) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	backend := &storageWriteFake{}
	server := grpc.NewServer()
	storagepb.RegisterBigQueryWriteServer(server, backend)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(lis)
	}()
	conn, err := grpc.NewClient("passthrough:///storage-write-fake",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	lifetimeCtx, cancelLifetime := context.WithCancel(context.Background())
	client, err := managedwriter.NewClient(lifetimeCtx, "p",
		option.WithGRPCConn(conn), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	observer := &fakeObserver{}
	w := NewWriter(lifetimeCtx, client, WriterOptions{
		Project: "p", Dataset: "d", Table: "t",
		Descriptor: &descriptorpb.DescriptorProto{
			Name: proto.String("Row"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:   proto.String("v"),
				Number: proto.Int32(1),
				Type:   descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			}},
		},
		MaxRequestBytes:     maxRequestBytes,
		MaxInflightRequests: maxInflight,
		MaxInflightBytes:    64 << 20,
		TraceID:             "writer-test",
		Observer:            observer,
	})
	// Mirrors signalExporter.shutdown: writer, then client, then lifetime.
	t.Cleanup(func() {
		_ = w.Close()
		_ = client.Close()
		cancelLifetime()
		_ = conn.Close()
		server.Stop()
		<-served
	})
	return w, backend, observer
}

// appendWithin runs one exporterhelper-shaped attempt: its context carries the
// attempt timeout and is canceled as soon as the attempt returns.
func appendWithin(w *Writer, timeout time.Duration, rows [][]byte) AppendOutcome {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return w.Append(ctx, rows)
}

func rowsOf(n int) [][]byte {
	rows := make([][]byte, n)
	for i := range rows {
		rows[i] = []byte{0x0a, 0x01, byte('a' + i%26)}
	}
	return rows
}

func waitForBackendRequests(t *testing.T, f *storageWriteFake, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, requests, _ := f.counts(); requests >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	_, requests, _ := f.counts()
	t.Fatalf("backend received %d requests, want %d", requests, want)
}

func waitForZeroGauges(t *testing.T, o *fakeObserver) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if inflight, unresolved, _, _, _ := o.snapshot(); inflight == 0 && unresolved == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	inflight, unresolved, _, _, _ := o.snapshot()
	t.Fatalf("inflight=%d unresolved=%d, want both gauges back at zero", inflight, unresolved)
}

// Before the fix, the stream retained the first attempt's context: once that
// attempt returned, every later append failed with a bare "context canceled"
// until the process restarted.
func TestManagedStreamOutlivesAttemptThatCreatedIt(t *testing.T) {
	w, backend, _ := newManagedWriterUnderTest(t, 8, 1<<20)

	for i := 1; i <= 6; i++ {
		if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
			t.Fatalf("append %d failed: %v (error_code=%s)", i, out.Err, out.Verdict.Label)
		}
	}
	if connections, _, acked := backend.counts(); connections != 1 || acked != 6 {
		t.Fatalf("connections=%d acked=%d, want all six appends on the first generation", connections, acked)
	}
}

// Run 1 of the live evidence: two appends failed fast with PermissionDenied,
// and every append after the table was fixed still failed until restart.
func TestFastRejectionsDoNotWedgeRestoredBackend(t *testing.T) {
	w, backend, _ := newManagedWriterUnderTest(t, 8, 1<<20)

	backend.setMode(fakeDeny)
	for i := 1; i <= 2; i++ {
		out := appendWithin(w, 5*time.Second, rowsOf(1))
		if out.Verdict.Class != Permanent || out.Verdict.Label != LabelPermission {
			t.Fatalf("rejected append %d = %s/%s (%v), want permanent/%s",
				i, out.Verdict.Class, out.Verdict.Label, out.Err, LabelPermission)
		}
	}

	backend.setMode(fakeAck)
	for i := 1; i <= 3; i++ {
		if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
			t.Fatalf("append %d after the backend recovered failed: %v (error_code=%s)",
				i, out.Err, out.Verdict.Label)
		}
	}
}

// The historical shipped relationship: ten queue senders share an eight-slot
// flow-control window on a connection that never acknowledges. Every sender
// must return at its deadline, only the window may reach the connection, and
// the next append must recover on a fresh generation without a restart.
func TestTenSendersRecoverFromWedgedEightSlotConnection(t *testing.T) {
	w, backend, observer := newManagedWriterUnderTest(t, 8, 1<<20)
	if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("warm-up append failed: %v", out.Err)
	}

	backend.setMode(fakeNoACK)
	const senders = 10
	outcomes := make(chan AppendOutcome, senders)
	for range senders {
		go func() { outcomes <- appendWithin(w, 300*time.Millisecond, rowsOf(1)) }()
	}
	uncertain, preDispatch := 0, 0
	for range senders {
		select {
		case out := <-outcomes:
			switch {
			case out.Err == nil:
				t.Fatal("an append on a connection that never acknowledges reported success")
			case out.Verdict.Class == Uncertain && out.Verdict.Label == LabelUncertainAck:
				uncertain++
			case out.Verdict.Class == Retryable:
				preDispatch++
			default:
				t.Fatalf("unexpected verdict %s/%s: %v", out.Verdict.Class, out.Verdict.Label, out.Err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a sender did not return after its attempt deadline")
		}
	}
	if uncertain != 8 || preDispatch != 2 {
		t.Fatalf("uncertain=%d pre-dispatch=%d, want 8 dispatched and 2 held back by the window",
			uncertain, preDispatch)
	}
	waitForBackendRequests(t, backend, 9)
	if _, requests, _ := backend.counts(); requests != 9 {
		t.Fatalf("backend received %d requests, want the warm-up plus the 8-request window", requests)
	}

	backend.setMode(fakeAck)
	if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("append after the backend recovered failed: %v (error_code=%s)", out.Err, out.Verdict.Label)
	}
	if connections, _, _ := backend.counts(); connections != 2 {
		t.Fatalf("connections=%d, want the wedged generation replaced exactly once", connections)
	}
	waitForZeroGauges(t, observer)
	// The first sender to expire retires the generation. Each other
	// dispatched sender either expires too or loses its connection to that
	// retirement first; both leave it uncertain, but only an expiry counts as
	// a timeout after dispatch.
	if _, _, _, timeouts, retirements := observer.snapshot(); timeouts < 1 || timeouts > 8 || retirements != 1 {
		t.Fatalf("timeouts_after_dispatch=%d retirements=%d, want 1..8 and exactly 1", timeouts, retirements)
	}
}

// A split request whose first result fails must still wait for every other
// result it dispatched, so none leaves the exporter's accounting.
func TestSplitFailureDrainsEveryManagedStreamResult(t *testing.T) {
	w, backend, observer := newManagedWriterUnderTest(t, 8, 1)

	backend.setMode(fakeFailOnce)
	out := appendWithin(w, 5*time.Second, rowsOf(4))
	if out.Verdict.Label != LabelUnavailable || out.AcknowledgedRows != 3 {
		t.Fatalf("outcome = %s acknowledged=%d (%v), want first failure %s and 3 acknowledged rows",
			out.Verdict.Label, out.AcknowledgedRows, out.Err, LabelUnavailable)
	}
	if inflight, unresolved, waits, _, _ := observer.snapshot(); inflight != 0 || unresolved != 0 || waits != 4 {
		t.Fatalf("after Append returned: inflight=%d unresolved=%d waits=%d, want 0/0/4",
			inflight, unresolved, waits)
	}
}

// A split batch takes its verdict from the request that still owes the most,
// not from whichever failure is drained first: rows that may already be
// applied (uncertain) outrank rows that certainly were not (retryable), which
// outrank rows that never can be (permanent). The exporter drops every row of
// a permanent batch, so a permanent first request must not decide the batch.
// The diagnostic error stays the first failure.
func TestSplitVerdictFollowsDeliveryPrecedenceOnManagedStream(t *testing.T) {
	for _, tc := range []struct {
		name      string
		plan      []fakeMode
		class     Class
		label     string
		firstCode codes.Code
	}{
		{"rejected then unacknowledged", []fakeMode{fakeReject, fakeNoACK},
			Uncertain, LabelUncertainAck, codes.InvalidArgument},
		{"rejected then service deadline", []fakeMode{fakeReject, fakeDeadline},
			Uncertain, LabelUncertainAck, codes.InvalidArgument},
		{"rejected then unavailable", []fakeMode{fakeReject, fakeFailOnce},
			Retryable, LabelUnavailable, codes.InvalidArgument},
		{"service deadline then rejected", []fakeMode{fakeDeadline, fakeReject},
			Uncertain, LabelUncertainAck, codes.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, backend, _ := newManagedWriterUnderTest(t, 8, 1)
			backend.setPlan(tc.plan...)
			observer := &dispatchObserver{}
			w.opts.Observer = observer

			out := appendWithin(w, 300*time.Millisecond, rowsOf(2))
			if n := observer.dispatches.Load(); n != 2 {
				t.Fatalf("dispatched %d requests, want both halves of the split", n)
			}
			if out.Verdict.Class != tc.class || out.Verdict.Label != tc.label {
				t.Fatalf("batch verdict = %s/%s (%v), want %s/%s",
					out.Verdict.Class, out.Verdict.Label, out.Err, tc.class, tc.label)
			}
			if got := status.Code(out.Err); got != tc.firstCode {
				t.Fatalf("diagnostic error code = %s, want the first failure's %s", got, tc.firstCode)
			}
		})
	}
}

// dispatchObserver counts the requests Writer handed to managedwriter, and can
// act at that moment. Whether the service then read a request can race a
// retirement that tears the connection down, so the client-side count is the
// deterministic one.
type dispatchObserver struct {
	fakeObserver
	dispatches atomic.Int32
	onDispatch func()
}

func (o *dispatchObserver) RecordInflightRequests(ctx context.Context, delta int64) {
	o.fakeObserver.RecordInflightRequests(ctx, delta)
	if delta > 0 {
		o.dispatches.Add(1)
		if o.onDispatch != nil {
			o.onDispatch()
		}
	}
}

// When the attempt ends between the requests of a split batch, the unsent
// request is a certain retry but the sent one may already be applied: the
// batch is an uncertain replay, not a routine cancellation.
func TestPartialSplitDispatchIsUncertainOnManagedStream(t *testing.T) {
	w, backend, _ := newManagedWriterUnderTest(t, 8, 1)
	backend.setMode(fakeNoACK)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// End the attempt the moment its first request is handed over.
	observer := &dispatchObserver{onDispatch: cancel}
	w.opts.Observer = observer

	out := w.Append(ctx, rowsOf(2))
	if n := observer.dispatches.Load(); n != 1 {
		t.Fatalf("dispatched %d requests, want only the first before the attempt ended", n)
	}
	if _, requests, _ := backend.counts(); requests > 1 {
		t.Fatalf("backend received %d requests, want at most the first", requests)
	}
	if out.Verdict.Class != Uncertain || out.Verdict.Label != LabelUncertainAck {
		t.Fatalf("partially dispatched batch = %s/%s (%v), want uncertain/%s",
			out.Verdict.Class, out.Verdict.Label, out.Err, LabelUncertainAck)
	}
}

// With a one-slot window the second request of a split can only be sent after
// the first is drained. A permanent rejection of the first must not stop the
// second from being sent; a batch dropped as permanent would otherwise lose
// rows nobody ever tried to deliver.
func TestPermanentRejectionDoesNotStopSplitDispatchOnManagedStream(t *testing.T) {
	w, backend, _ := newManagedWriterUnderTest(t, 1, 1)
	backend.setPlan(fakeReject)

	out := appendWithin(w, 5*time.Second, rowsOf(2))
	if _, requests, acked := backend.counts(); requests != 2 || acked != 1 {
		t.Fatalf("backend received %d requests and acknowledged %d rows, want both requests sent and the second acknowledged",
			requests, acked)
	}
	if out.AcknowledgedRows != 1 || out.Verdict.Class != Permanent || out.Verdict.Label != LabelInvalidArgument {
		t.Fatalf("outcome = %s/%s acknowledged=%d (%v), want permanent/%s with the second request acknowledged",
			out.Verdict.Class, out.Verdict.Label, out.AcknowledgedRows, out.Err, LabelInvalidArgument)
	}
}

// Retiring a generation closes the connection under every request still in
// flight on it. Those requests reached the service and may have been applied,
// so their replay is an uncertain-acknowledgement replay, not a certain retry.
func TestRetiredGenerationOutcomesAreUncertain(t *testing.T) {
	w, backend, observer := newManagedWriterUnderTest(t, 8, 1<<20)
	if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("warm-up append failed: %v", out.Err)
	}

	backend.setMode(fakeNoACK)
	sibling := make(chan AppendOutcome, 1)
	go func() { sibling <- appendWithin(w, 10*time.Second, rowsOf(1)) }()
	waitForBackendRequests(t, backend, 2)

	// This attempt expires after dispatch and retires the shared generation.
	if out := appendWithin(w, 150*time.Millisecond, rowsOf(1)); out.Verdict.Label != LabelUncertainAck {
		t.Fatalf("expired attempt = %s/%s (%v), want uncertain_ack", out.Verdict.Class, out.Verdict.Label, out.Err)
	}
	select {
	case out := <-sibling:
		if out.Verdict.Class != Uncertain || out.Verdict.Label != LabelUncertainAck {
			t.Fatalf("sibling on the retired generation = %s/%s (%v), want uncertain/%s",
				out.Verdict.Class, out.Verdict.Label, out.Err, LabelUncertainAck)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sibling append did not finish after its generation was retired")
	}
	// Only the expired attempt timed out; the sibling's attempt was still live.
	if _, _, _, timeouts, retirements := observer.snapshot(); timeouts != 1 || retirements != 1 {
		t.Fatalf("timeouts_after_dispatch=%d retirements=%d, want 1 and 1", timeouts, retirements)
	}

	backend.setMode(fakeAck)
	if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("append after the backend recovered failed: %v", out.Err)
	}
}

// Closing the writer tears down the connection under an append that is still
// waiting for its acknowledgement. managedwriter reports that as a gRPC
// Canceled status, which must be labeled as shutdown rather than as a routine
// runtime cancellation.
func TestShutdownLabelsAppendInFlightOnManagedStream(t *testing.T) {
	w, backend, _ := newManagedWriterUnderTest(t, 8, 1<<20)
	if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("warm-up append failed: %v", out.Err)
	}

	backend.setMode(fakeNoACK)
	inflight := make(chan AppendOutcome, 1)
	go func() { inflight <- appendWithin(w, 10*time.Second, rowsOf(1)) }()
	waitForBackendRequests(t, backend, 2)

	closed := make(chan error, 1)
	go func() { closed <- w.Close() }()
	select {
	case out := <-inflight:
		if out.Verdict.Class != Uncertain || out.Verdict.Label != LabelShutdown {
			t.Fatalf("append in flight at shutdown = %s/%s (%v), want uncertain/%s",
				out.Verdict.Class, out.Verdict.Label, out.Err, LabelShutdown)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("append in flight did not finish after the writer closed")
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
}

// managedwriter reports io.EOF as the terminal state of a stream closed on
// purpose. A clean shutdown after successful appends must not surface it as a
// failure.
func TestCleanCloseAfterManagedStreamAppendReportsNoError(t *testing.T) {
	w, _, _ := newManagedWriterUnderTest(t, 8, 1<<20)
	if out := appendWithin(w, 5*time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("append failed: %v", out.Err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("clean Close returned %v, want nil", err)
	}
}

// guardedStream records any Close of a generation that is still the writer's
// current stream. Only retired or discarded generations may be closed.
type guardedStream struct {
	stream
	w          *Writer
	violations *atomic.Int32
}

func (g *guardedStream) Close() error {
	if g.w.isCurrentStream(g) {
		g.violations.Add(1)
	}
	return g.stream.Close()
}

// Concurrent appends with short deadlines, a backend flipping between healthy,
// wedged and failing, repeated retirement and replacement, and a shutdown in
// the middle of traffic. The writer must never close its current generation,
// never deadlock, never classify its own lifecycle as a permanent rejection
// (which would drop the batch), and must recover once the backend does.
func TestConcurrentAppendRetirementAndShutdownOnManagedStream(t *testing.T) {
	w, backend, observer := newManagedWriterUnderTest(t, 8, 1<<20)
	var violations atomic.Int32
	realFactory := w.factory
	w.factory = func(ctx context.Context, opts ...managedwriter.WriterOption) (stream, error) {
		s, err := realFactory(ctx, opts...)
		if err != nil {
			return nil, err
		}
		return &guardedStream{stream: s, w: w, violations: &violations}, nil
	}

	var permanent atomic.Int32
	stop := make(chan struct{})
	var workers sync.WaitGroup
	for i := range 8 {
		workers.Add(1)
		go func(seed int64) {
			defer workers.Done()
			r := rand.New(rand.NewSource(seed))
			for {
				select {
				case <-stop:
					return
				default:
				}
				timeout := time.Duration(5+r.Intn(60)) * time.Millisecond
				if out := appendWithin(w, timeout, rowsOf(1+r.Intn(3))); out.Verdict.Class == Permanent && out.Err != nil {
					permanent.Add(1)
				}
			}
		}(int64(i))
	}

	r := rand.New(rand.NewSource(99))
	modes := []fakeMode{fakeAck, fakeNoACK, fakeAck, fakeFailOnce}
	for range 25 {
		backend.setMode(modes[r.Intn(len(modes))])
		time.Sleep(time.Duration(20+r.Intn(30)) * time.Millisecond)
	}
	backend.setMode(fakeAck)
	recovered := false
	for i := 0; i < 50 && !recovered; i++ {
		recovered = appendWithin(w, time.Second, rowsOf(1)).Err == nil
	}
	if !recovered {
		t.Error("no append succeeded after the backend recovered")
	}

	closed := make(chan error, 1)
	go func() { closed <- w.Close() }()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close deadlocked with concurrent appends")
	}
	close(stop)
	stopped := make(chan struct{})
	go func() { workers.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("appends did not return after Close")
	}

	if n := violations.Load(); n != 0 {
		t.Fatalf("the current stream generation was closed %d times", n)
	}
	if n := permanent.Load(); n != 0 {
		t.Fatalf("%d appends were classified permanent although the backend never rejected one", n)
	}
	if _, _, _, _, retirements := observer.snapshot(); retirements == 0 {
		t.Fatal("no generation was retired; the storm did not exercise recovery")
	}
	waitForZeroGauges(t, observer)
}

func newMultiplexedClientUnderTest(
	t *testing.T,
	lis *bufconn.Listener,
	maxInflightReqs, maxInflightBytes int,
) *managedwriter.Client {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///storage-write-fake",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	lifetimeCtx, cancelLifetime := context.WithCancel(context.Background())
	client, err := managedwriter.NewClient(lifetimeCtx, "p",
		option.WithGRPCConn(conn),
		option.WithoutAuthentication(),
		managedwriter.WithMultiplexing(),
		managedwriter.WithDefaultInflightRequests(maxInflightReqs),
		managedwriter.WithDefaultInflightBytes(maxInflightBytes),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelLifetime()
		_ = conn.Close()
	})
	return client
}

func testRowDescriptor() *descriptorpb.DescriptorProto {
	return &descriptorpb.DescriptorProto{
		Name: proto.String("Row"),
		Field: []*descriptorpb.FieldDescriptorProto{{
			Name:   proto.String("v"),
			Number: proto.Int32(1),
			Type:   descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
			Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}},
	}
}

// When multiplexing is enabled, managedwriter enforces WithDefaultInflightBytes
// on the shared connection rather than per-stream WithMaxInflightBytes. With a
// 1,500-byte client budget and an unacknowledged 1,000-byte request in flight,
// a second concurrent 1,000-byte request must block in client flow control and
// never be dispatched to the backend.
func TestManagedWriterMultiplexingByteBudgetBlocksSecondSendWhenUnacked(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	backend := &storageWriteFake{mode: fakeNoACK}
	server := grpc.NewServer()
	storagepb.RegisterBigQueryWriteServer(server, backend)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(lis)
	}()
	t.Cleanup(func() {
		server.Stop()
		<-served
	})

	client := newMultiplexedClientUnderTest(t, lis, 100, 1500)
	w := NewWriter(context.Background(), client, WriterOptions{
		Project: "p", Dataset: "d", Table: "t",
		Descriptor:          testRowDescriptor(),
		MaxRequestBytes:     1200,
		MaxInflightRequests: 100,
		MaxInflightBytes:    1500,
		TraceID:             "writer-test",
	})
	t.Cleanup(func() { _ = w.Close() })

	row1000 := make([]byte, 1000)
	row1000[0] = 0x0a
	row1000[1] = 0xe4
	row1000[2] = 0x07

	firstDone := make(chan AppendOutcome, 1)
	go func() {
		firstDone <- appendWithin(w, 400*time.Millisecond, [][]byte{row1000})
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, reqs, _ := backend.counts(); reqs == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first multiplexed request never reached the backend")
		}
		time.Sleep(5 * time.Millisecond)
	}

	secondOut := appendWithin(w, 120*time.Millisecond, [][]byte{row1000})
	if !errors.Is(secondOut.Err, context.DeadlineExceeded) {
		t.Fatalf("second append = %+v, want context.DeadlineExceeded while blocked on byte budget", secondOut)
	}
	if _, reqs, _ := backend.counts(); reqs != 1 {
		t.Fatalf("backend received %d requests, want 1 (second 1,000-byte request must be held by 1,500-byte budget)", reqs)
	}
	<-firstDone
}

// Giving the quarantine writer its own managedwriter.Client ensures that an
// initialized but idle quarantine stream does not remain attached to the
// primary writer's multiplexed connection and prevent connection retirement
// after a ten-sender timeout burst.
func TestManagedWriterMultiplexingRetiresPrimaryWhenQuarantineHasDedicatedClient(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	backend := &storageWriteFake{mode: fakeAck}
	server := grpc.NewServer()
	storagepb.RegisterBigQueryWriteServer(server, backend)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(lis)
	}()
	t.Cleanup(func() {
		server.Stop()
		<-served
	})

	primaryClient := newMultiplexedClientUnderTest(t, lis, 1000, 64<<20)
	quarantineClient := newMultiplexedClientUnderTest(t, lis, 1000, 64<<20)

	primary := NewWriter(context.Background(), primaryClient, WriterOptions{
		Project: "p", Dataset: "d", Table: "spans",
		Descriptor:          testRowDescriptor(),
		MaxRequestBytes:     1 << 20,
		MaxInflightRequests: 1000,
		MaxInflightBytes:    64 << 20,
		TraceID:             "writer-test",
	})
	quarantine := NewWriter(context.Background(), quarantineClient, WriterOptions{
		Project: "p", Dataset: "d", Table: "quarantine",
		Descriptor:          testRowDescriptor(),
		MaxRequestBytes:     1 << 20,
		MaxInflightRequests: 1000,
		MaxInflightBytes:    64 << 20,
		TraceID:             "writer-test",
	})
	t.Cleanup(func() {
		_ = primary.Close()
		_ = quarantine.Close()
	})

	// Warm both streams while the backend is healthy, then leave quarantine idle.
	if out := appendWithin(primary, time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("initial primary append failed: %v", out.Err)
	}
	if out := appendWithin(quarantine, time.Second, rowsOf(1)); out.Err != nil {
		t.Fatalf("initial quarantine append failed: %v", out.Err)
	}
	connsBefore, _, _ := backend.counts()

	// Wedge the backend and fire 10 concurrent primary appends that time out.
	backend.setMode(fakeNoACK)
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = appendWithin(primary, 100*time.Millisecond, rowsOf(1))
		}()
	}
	wg.Wait()

	// Restore the backend; primary must open a fresh multiplexed connection
	// and succeed within < 5s despite quarantine remaining idle.
	backend.setMode(fakeAck)
	start := time.Now()
	out := appendWithin(primary, 3*time.Second, rowsOf(1))
	if out.Err != nil {
		t.Fatalf("primary append after retirement failed: %v", out.Err)
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Fatalf("primary recovery took %v, want < 5s", elapsed)
	}
	connsAfter, _, _ := backend.counts()
	if connsAfter <= connsBefore {
		t.Fatalf("connections after retirement = %d, want > %d (fresh primary connection)", connsAfter, connsBefore)
	}
}

type stalledMetadataServer struct {
	storagepb.UnimplementedBigQueryWriteServer

	getStreamCalls atomic.Int32
	secondEntered  chan struct{}
	secondOnce     sync.Once
	releaseSecond  chan struct{}
	appendConns    atomic.Int32
	wedgedThrough  atomic.Int32
}

// wedgeOpenConnections marks all AppendRows RPC streams opened up to this point
// as wedged (stopped acknowledging), while allowing fresh AppendRows RPC streams
// opened after pool retirement to acknowledge normally.
func (s *stalledMetadataServer) wedgeOpenConnections() int32 {
	wedged := s.appendConns.Load()
	s.wedgedThrough.Store(wedged)
	return wedged
}

func (s *stalledMetadataServer) GetWriteStream(
	_ context.Context, req *storagepb.GetWriteStreamRequest,
) (*storagepb.WriteStream, error) {
	if s.getStreamCalls.Add(1) == 2 {
		s.secondOnce.Do(func() { close(s.secondEntered) })
		// Hold the server handler until releaseSecond even if the client
		// cancels its context so we verify client-side cancellation + non-blocking
		// retirement.
		<-s.releaseSecond
	}
	return &storagepb.WriteStream{Name: req.GetName(), Location: "us"}, nil
}

func (s *stalledMetadataServer) AppendRows(srv storagepb.BigQueryWrite_AppendRowsServer) error {
	conn := s.appendConns.Add(1)
	for {
		_, err := srv.Recv()
		if err != nil {
			return nil
		}
		if conn <= s.wedgedThrough.Load() {
			<-srv.Context().Done()
			return nil
		}
		resp := &storagepb.AppendRowsResponse{
			Response: &storagepb.AppendRowsResponse_AppendResult_{
				AppendResult: &storagepb.AppendRowsResponse_AppendResult{},
			},
		}
		if err := srv.Send(resp); err != nil {
			return nil
		}
	}
}

func TestWriterStreamPoolMultiplexRetirementDoesNotWaitForStalledMetadata(t *testing.T) {
	for _, tc := range []struct {
		name               string
		slot1WaiterExpired bool
	}{
		{name: "after_slot1_waiter_timeout", slot1WaiterExpired: true},
		{name: "while_slot1_waiter_still_waiting", slot1WaiterExpired: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis := bufconn.Listen(1 << 20)
			backend := &stalledMetadataServer{
				secondEntered: make(chan struct{}),
				releaseSecond: make(chan struct{}),
			}
			server := grpc.NewServer()
			storagepb.RegisterBigQueryWriteServer(server, backend)
			served := make(chan struct{})
			go func() {
				defer close(served)
				_ = server.Serve(lis)
			}()
			releaseOnce := sync.OnceFunc(func() { close(backend.releaseSecond) })
			t.Cleanup(func() {
				releaseOnce()
				server.Stop()
				<-served
			})

			client := newMultiplexedClientUnderTest(t, lis, 100, 64<<20)
			w := NewWriter(context.Background(), client, WriterOptions{
				Project: "p", Dataset: "d", Table: "t",
				Descriptor:          testRowDescriptor(),
				MaxRequestBytes:     1200,
				MaxInflightRequests: 100,
				MaxInflightBytes:    64 << 20,
				StreamPoolSize:      2,
				TraceID:             "writer-test",
			})
			t.Cleanup(func() {
				releaseOnce()
				_ = w.Close()
			})

			// 1. Warm Slot 0 (GetWriteStream #1 succeeds, initial AppendRows succeeds).
			w.nextSlot.Store(0)
			if out := appendWithin(w, 10*time.Second, rowsOf(1)); out.Err != nil {
				t.Fatalf("slot 0 warm-up append failed: %v", out.Err)
			}

			// 2. Trigger Slot 1 stream creation; GetWriteStream #2 is held on the server.
			w.nextSlot.Store(1)
			slot1Done := make(chan AppendOutcome, 1)
			slot1Timeout := 10 * time.Second
			if tc.slot1WaiterExpired {
				slot1Timeout = 40 * time.Millisecond
			}
			go func() {
				slot1Done <- appendWithin(w, slot1Timeout, rowsOf(1))
			}()

			select {
			case <-backend.secondEntered:
			case <-time.After(10 * time.Second):
				t.Fatal("slot 1 GetWriteStream #2 did not reach the server")
			}

			if tc.slot1WaiterExpired {
				select {
				case out1 := <-slot1Done:
					if !errors.Is(out1.Err, context.DeadlineExceeded) {
						t.Fatalf("slot 1 timed-out constructor append = %+v, want context.DeadlineExceeded", out1)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("slot 1 Append did not time out while GetWriteStream #2 was held")
				}
			}

			// 3. Wedge currently open AppendRows RPC streams (generation 1) and dispatch
			// an unacknowledged request on Slot 0 with a 60ms deadline while
			// GetWriteStream #2 is STILL held.
			wedged := backend.wedgeOpenConnections()
			w.nextSlot.Store(0)
			start := time.Now()
			slot0Done := make(chan AppendOutcome, 1)
			go func() {
				slot0Done <- appendWithin(w, 60*time.Millisecond, rowsOf(1))
			}()
			var out0 AppendOutcome
			select {
			case out0 = <-slot0Done:
			case <-time.After(2 * time.Second):
				releaseOnce()
				t.Fatal("slot 0 append and pool retirement hung for > 2s while GetWriteStream #2 was stalled")
			}
			elapsed := time.Since(start)
			if !errors.Is(out0.Err, context.DeadlineExceeded) {
				t.Fatalf("slot 0 append = %+v, want context.DeadlineExceeded", out0)
			}
			if elapsed > 350*time.Millisecond {
				t.Fatalf("slot 0 retirement blocked for %v while GetWriteStream #2 was stalled, want <= 350ms", elapsed)
			}

			w.mu.Lock()
			slots := w.ensureSlotsLocked()
			w.mu.Unlock()
			for i, s := range slots {
				s.mu.Lock()
				retiring := s.retiring
				s.mu.Unlock()
				if retiring {
					t.Fatalf("slot %d remained stuck with retiring == true after retirement returned", i)
				}
			}

			// 4. Release GetWriteStream #2; subsequent appends must open a fresh
			// post-retirement AppendRows RPC stream (conn > wedgedThrough) and succeed
			// while generation 1 remains wedged.
			releaseOnce()
			if !tc.slot1WaiterExpired {
				select {
				case out1 := <-slot1Done:
					if out1.Err != nil || out1.AcknowledgedRows != 1 {
						t.Fatalf("slot 1 append after stalled metadata release = %+v, want 1 acknowledged row", out1)
					}
				case <-time.After(12 * time.Second):
					t.Fatal("slot 1 append did not finish after GetWriteStream #2 was released")
				}
			}
			if out := appendWithin(w, 10*time.Second, rowsOf(1)); out.Err != nil || out.AcknowledgedRows != 1 {
				t.Fatalf("recovery append after retirement = %+v, want 1 acknowledged row", out)
			}
			if gotConns := backend.appendConns.Load(); gotConns <= wedged {
				t.Fatalf("appendConns = %d, want > wedgedThrough (%d) after retirement opened a fresh AppendRows RPC stream", gotConns, wedged)
			}
		})
	}
}

func TestManagedWriterLiveAdditiveAlterTableAcrossStreamPool(t *testing.T) {
	t.Setenv("GOOGLE_API_USE_CLIENT_CERTIFICATE", "false")
	t.Setenv("GOOGLE_API_CERTIFICATE_CONFIG", "")

	srv := bqfake.NewServer(t)
	ctx := context.Background()

	baseSchema := &storagepb.TableSchema{
		Fields: []*storagepb.TableFieldSchema{
			{Name: "event_id", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_REQUIRED},
			{Name: "body", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_NULLABLE},
		},
	}
	if err := srv.SeedTable("proj", "ds", "events", baseSchema); err != nil {
		t.Fatalf("SeedTable: %v", err)
	}
	rawDesc, err := adapt.StorageSchemaToProto2Descriptor(baseSchema, "root")
	if err != nil {
		t.Fatalf("StorageSchemaToProto2Descriptor: %v", err)
	}
	md := rawDesc.(protoreflect.MessageDescriptor)
	writerDP, err := adapt.NormalizeDescriptor(md)
	if err != nil {
		t.Fatalf("NormalizeDescriptor: %v", err)
	}

	encodeRow := func(id string) []byte {
		m := dynamicpb.NewMessage(md)
		m.Set(md.Fields().ByName("event_id"), protoreflect.ValueOfString(id))
		m.Set(md.Fields().ByName("body"), protoreflect.ValueOfString("payload-"+id))
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatalf("proto.Marshal: %v", err)
		}
		return b
	}

	client, err := managedwriter.NewClient(ctx, "proj", srv.WriteClientOptions()...)
	if err != nil {
		t.Fatalf("managedwriter.NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	core, recorded := observer.New(zap.InfoLevel)
	obs := &fakeObserver{}
	var callbackMu sync.Mutex
	var callbackEvents []UpdatedSchemaEvent

	const poolSize = 4
	w := NewWriter(ctx, client, WriterOptions{
		Project:         "proj",
		Dataset:         "ds",
		Table:           "events",
		Signal:          "logs",
		Descriptor:      writerDP,
		StreamPoolSize:  poolSize,
		MaxRequestBytes: 1 << 20,
		Observer:        obs,
		Logger:          zap.New(core),
		OnSchemaUpdate: func(ev UpdatedSchemaEvent) {
			callbackMu.Lock()
			callbackEvents = append(callbackEvents, ev)
			callbackMu.Unlock()
		},
	})
	defer func() {
		if err := w.Close(); err != nil {
			t.Errorf("w.Close(): %v", err)
		}
	}()

	// Phase 1: open all 4 stream slots and append initial batches before schema evolution.
	var seq atomic.Int64
	appendConcurrentWave := func(batches int) {
		var wg sync.WaitGroup
		for range batches {
			wg.Add(1)
			go func() {
				defer wg.Done()
				id1 := seq.Add(1)
				id2 := seq.Add(1)
				rows := [][]byte{
					encodeRow("row-" + time.Duration(id1).String()),
					encodeRow("row-" + time.Duration(id2).String()),
				}
				out := w.Append(ctx, rows)
				if out.Err != nil || len(out.RowErrors) != 0 || out.AcknowledgedRows != 2 {
					t.Errorf("Append outcome = %+v, want 2 acknowledged rows and nil error", out)
				}
			}()
		}
		wg.Wait()
	}

	appendConcurrentWave(8)
	if w.UpdatedSchemaCount() != 0 || w.LastUpdatedSchema() != nil {
		t.Fatalf("pre-evolution UpdatedSchemaCount = %d, want 0", w.UpdatedSchemaCount())
	}

	// Phase 2: live additive ALTER TABLE #1 (add nullable STRING + INT64).
	schemaV2 := &storagepb.TableSchema{
		Fields: []*storagepb.TableFieldSchema{
			{Name: "event_id", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_REQUIRED},
			{Name: "body", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_NULLABLE},
			{Name: "tenant_id", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_NULLABLE},
			{Name: "rollout_stage", Type: storagepb.TableFieldSchema_INT64, Mode: storagepb.TableFieldSchema_NULLABLE},
		},
	}
	if err := srv.UpdateTableSchema("proj", "ds", "events", schemaV2); err != nil {
		t.Fatalf("UpdateTableSchema(v2): %v", err)
	}
	appendConcurrentWave(12)

	if w.UpdatedSchemaCount() != 1 {
		t.Fatalf("UpdatedSchemaCount after v2 = %d, want 1", w.UpdatedSchemaCount())
	}
	if !proto.Equal(w.LastUpdatedSchema(), schemaV2) {
		t.Fatalf("LastUpdatedSchema after v2 = %v, want %v", w.LastUpdatedSchema(), schemaV2)
	}

	// Phase 3: live additive ALTER TABLE #2 (add nullable nested STRUCT).
	schemaV3 := &storagepb.TableSchema{
		Fields: []*storagepb.TableFieldSchema{
			{Name: "event_id", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_REQUIRED},
			{Name: "body", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_NULLABLE},
			{Name: "tenant_id", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_NULLABLE},
			{Name: "rollout_stage", Type: storagepb.TableFieldSchema_INT64, Mode: storagepb.TableFieldSchema_NULLABLE},
			{
				Name: "extra_meta",
				Type: storagepb.TableFieldSchema_STRUCT,
				Mode: storagepb.TableFieldSchema_NULLABLE,
				Fields: []*storagepb.TableFieldSchema{
					{Name: "cluster", Type: storagepb.TableFieldSchema_STRING, Mode: storagepb.TableFieldSchema_NULLABLE},
				},
			},
		},
	}
	if err := srv.UpdateTableSchema("proj", "ds", "events", schemaV3); err != nil {
		t.Fatalf("UpdateTableSchema(v3): %v", err)
	}
	appendConcurrentWave(12)

	if w.UpdatedSchemaCount() != 2 {
		t.Fatalf("UpdatedSchemaCount after v3 = %d, want 2", w.UpdatedSchemaCount())
	}
	if w.UpdatedSchemaNotifications() < 2 {
		t.Fatalf("UpdatedSchemaNotifications = %d, want >= 2 across stream pool", w.UpdatedSchemaNotifications())
	}
	if !proto.Equal(w.LastUpdatedSchema(), schemaV3) {
		t.Fatalf("LastUpdatedSchema after v3 = %v, want %v", w.LastUpdatedSchema(), schemaV3)
	}
	desc := w.LastUpdatedDescriptor()
	if desc == nil || len(desc.GetField()) != 5 {
		t.Fatalf("LastUpdatedDescriptor = %v, want 5 top-level fields", desc)
	}
	resolveDescriptor := func(label string, dp *descriptorpb.DescriptorProto) protoreflect.MessageDescriptor {
		t.Helper()
		if dp == nil {
			t.Fatalf("%s descriptor is nil", label)
		}
		fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name:        proto.String("updated_" + label + ".proto"),
			Syntax:      proto.String("proto2"),
			MessageType: []*descriptorpb.DescriptorProto{proto.CloneOf(dp)},
		}, nil)
		if err != nil {
			t.Fatalf("%s descriptor does not resolve with protodesc.NewFile: %v", label, err)
		}
		resolved := fd.Messages().ByName(protoreflect.Name(dp.GetName()))
		if resolved == nil {
			t.Fatalf("%s descriptor missing root message %q", label, dp.GetName())
		}
		return resolved
	}
	v3MD := resolveDescriptor("last_updated", desc)
	extraMetaFD := v3MD.Fields().ByName("extra_meta")
	if extraMetaFD == nil || extraMetaFD.Kind() != protoreflect.MessageKind || extraMetaFD.Message().Fields().ByName("cluster") == nil {
		t.Fatalf("resolved LastUpdatedDescriptor missing nested extra_meta.cluster field")
	}

	if recorded.Len() != 2 {
		t.Fatalf("logged schema updates = %d, want 2 deduplicated entries", recorded.Len())
	}

	callbackMu.Lock()
	gotEvents := append([]UpdatedSchemaEvent(nil), callbackEvents...)
	callbackMu.Unlock()
	if len(gotEvents) != 2 || gotEvents[0].Version != 1 || gotEvents[1].Version != 2 {
		t.Fatalf("OnSchemaUpdate events = %+v, want versions [1 2]", gotEvents)
	}
	resolveDescriptor("callback_v3", gotEvents[1].Descriptor)

	// Verify 0 dropped rows and 0 unnecessary stream retirements.
	qualKey := bqfake.CanonicalTableKey("proj", "ds", "events")
	wantRows := int(seq.Load())
	if gotRows := srv.RowCount(qualKey); gotRows != wantRows {
		t.Fatalf("bqfake RowCount = %d, want %d (0 dropped rows)", gotRows, wantRows)
	}
	_, _, _, _, retirements := obs.snapshot()
	if retirements != 0 {
		t.Fatalf("stream retirements = %d, want 0 across live additive ALTER TABLE rollouts", retirements)
	}
	conns, _, _ := srv.Counts()
	if conns > poolSize {
		t.Fatalf("gRPC AppendRows stream connections = %d, want <= %d (no stream recreation)", conns, poolSize)
	}

	// Verify the returned descriptor is accepted by bqfake when updating an
	// active stream and can encode rows populating the new nested STRUCT field.
	ms, err := client.NewManagedStream(ctx,
		managedwriter.WithType(managedwriter.DefaultStream),
		managedwriter.WithDestinationTable(managedwriter.TableParentFromParts("proj", "ds", "events")),
		managedwriter.WithSchemaDescriptor(writerDP),
	)
	if err != nil {
		t.Fatalf("NewManagedStream for schema update verification: %v", err)
	}
	defer func() { _ = ms.Close() }()
	streamCreatedAt := time.Now()

	if res, err := ms.AppendRows(ctx, [][]byte{encodeRow("pre-update")}); err != nil {
		t.Fatalf("initial AppendRows on verification stream: %v", err)
	} else if _, err := res.GetResult(ctx); err != nil {
		t.Fatalf("initial GetResult on verification stream: %v", err)
	}

	rowV3 := dynamicpb.NewMessage(v3MD)
	rowV3.Set(v3MD.Fields().ByName("event_id"), protoreflect.ValueOfString("post-update"))
	rowV3.Set(v3MD.Fields().ByName("body"), protoreflect.ValueOfString("payload-v3"))
	rowV3.Set(v3MD.Fields().ByName("tenant_id"), protoreflect.ValueOfString("tenant-a"))
	rowV3.Set(v3MD.Fields().ByName("rollout_stage"), protoreflect.ValueOfInt64(3))
	extraMetaMsg := dynamicpb.NewMessage(extraMetaFD.Message())
	extraMetaMsg.Set(extraMetaFD.Message().Fields().ByName("cluster"), protoreflect.ValueOfString("us-central1"))
	rowV3.Set(extraMetaFD, protoreflect.ValueOfMessage(extraMetaMsg))
	rawV3, err := proto.Marshal(rowV3)
	if err != nil {
		t.Fatalf("proto.Marshal(rowV3): %v", err)
	}
	// managedwriter's simplex connection promotes UpdateSchemaDescriptor only
	// when the revised template's time.Now() is strictly after the initial
	// template's versionTime; wait for a clock tick so coarse monotonic timers
	// (such as Windows) do not silently skip schema promotion and omit
	// WriterSchema on the updated AppendRowsRequest.
	for !time.Now().After(streamCreatedAt) {
		time.Sleep(time.Millisecond)
	}
	if res, err := ms.AppendRows(ctx, [][]byte{rawV3}, managedwriter.UpdateSchemaDescriptor(desc)); err != nil {
		t.Fatalf("AppendRows with UpdateSchemaDescriptor(LastUpdatedDescriptor): %v", err)
	} else if _, err := res.GetResult(ctx); err != nil {
		t.Fatalf("bqfake rejected LastUpdatedDescriptor on stream update: %v", err)
	}
	allRows := srv.Rows(qualKey)
	if len(allRows) != wantRows+2 {
		t.Fatalf("bqfake RowCount after stream update = %d, want %d", len(allRows), wantRows+2)
	}
	lastRow := allRows[len(allRows)-1]
	if lastRow["event_id"] != "post-update" || lastRow["tenant_id"] != "tenant-a" || lastRow["rollout_stage"] != int64(3) {
		t.Fatalf("decoded v3 row = %#v, want event_id=post-update tenant_id=tenant-a rollout_stage=3", lastRow)
	}
	metaMap, ok := lastRow["extra_meta"].(map[string]any)
	if !ok || metaMap["cluster"] != "us-central1" {
		t.Fatalf("decoded v3 row extra_meta = %#v (row=%#v), want map[cluster:us-central1]", lastRow["extra_meta"], lastRow)
	}
}
