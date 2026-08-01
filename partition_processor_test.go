package goka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lovoo/goka/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestPartitionProcessor creates a minimal stateless partition processor that
// records the offsets it commits instead of marking them in a consumer group
// session. It always defines the input topic "input" for cb, plus any additional
// edges passed by the caller.
func newTestPartitionProcessor(t *testing.T, cb ProcessCallback, edges ...Edge) (*PartitionProcessor, func() []int64) {
	t.Helper()

	opts := new(poptions)
	opts.log = defaultLogger
	opts.contextWrapper = func(ctx Context) Context { return ctx }
	opts.partitionChannelSize = defaultPartitionChannelSize

	var (
		mCommitted sync.Mutex
		committed  []int64
	)
	commit := func(msg *message, meta string) {
		mCommitted.Lock()
		defer mCommitted.Unlock()
		committed = append(committed, msg.offset)
	}

	ctrl, bm := createMockBuilder(t)
	t.Cleanup(ctrl.Finish)

	edges = append(edges, Input("input", new(codec.Int64), cb))

	pp := newPartitionProcessor(0,
		DefineGroup("test-group", edges...),
		commit, defaultLogger, opts, runModeActive,
		nil, NewMockAutoConsumer(t, nil), bm.producer, bm.tmgr,
		NewSimpleBackoff(defaultBackoffStep, defaultBackoffMax), time.Minute)

	return pp, func() []int64 {
		mCommitted.Lock()
		defer mCommitted.Unlock()
		return append([]int64(nil), committed...)
	}
}

// runPartitionProcessor starts pp.run and returns a function that waits for it
// to terminate, returning its error.
func runPartitionProcessor(t *testing.T, pp *PartitionProcessor, ctx context.Context) func() error {
	t.Helper()

	runDone := make(chan error, 1)
	go func() { runDone <- pp.run(ctx) }()

	return func() error {
		t.Helper()
		select {
		case err := <-runDone:
			return err
		case <-time.After(30 * time.Second):
			t.Fatal("partition processor did not shut down")
			return nil
		}
	}
}

// requireCommittedEventually waits until the recorded commits equal want. It
// gives asynchronous commits a chance to arrive before failing, so a test
// asserting on a growing list cannot pass just because it looked too early.
func requireCommittedEventually(t *testing.T, committed func() []int64, want []int64, msg string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, want, committed())
	}, 10*time.Second, time.Millisecond, msg)
}

// requireCommittedStable asserts that the recorded commits equal want and stay
// that way. Used for negative assertions, where an immediate check would pass
// simply because the commit under test had not happened yet.
func requireCommittedStable(t *testing.T, committed func() []int64, want []int64, msg string) {
	t.Helper()
	require.Never(t, func() bool {
		return !assert.ObjectsAreEqual(want, committed())
	}, 200*time.Millisecond, time.Millisecond, msg)
}

// TestPartitionProcessor_FailWithCancelledContext verifies that Context.Fail
// aborts the callback and skips the commit even when the partition context has
// already been cancelled, e.g. because a rebalance revoked the partition while
// the callback was in flight.
//
// Fail used to return normally in that situation, which let processMessage reach
// msgContext.finish and commit the offset of a message that was never processed
// successfully. The message was then never redelivered to the new owner of the
// partition.
func TestPartitionProcessor_FailWithCancelledContext(t *testing.T) {
	var (
		callbackEntered  = make(chan struct{})
		resumedAfterFail bool
	)

	cb := func(ctx Context, msg interface{}) {
		close(callbackEntered)
		// emulate a blocking request that is aborted when the partition context
		// is cancelled
		<-ctx.Context().Done()
		ctx.Fail(fmt.Errorf("request aborted: %w", ctx.Context().Err()))
		resumedAfterFail = true
	}

	pp, committed := newTestPartitionProcessor(t, cb)

	ctx, cancel := context.WithCancel(context.Background())
	waitRun := runPartitionProcessor(t, pp, ctx)

	pp.input <- &message{topic: "input", partition: 0, offset: 42, key: "key", value: []byte("1")}

	<-callbackEntered
	cancel()

	require.Error(t, waitRun(), "run must report the processing error")
	require.False(t, resumedAfterFail, "Fail must stop the callback by panicking")
	require.Empty(t, committed(), "offset of a failed message must not be committed")
}

// TestPartitionProcessor_NoProcessingAfterCancel verifies that messages which
// are already buffered in the input channel are left alone once the run context
// has been cancelled, e.g. because a rebalance revoked the partition.
//
// Their offsets are not committed either way, so the next owner of the partition
// receives them again. Processing them regardless only means running callbacks
// with a context that is already Done.
func TestPartitionProcessor_NoProcessingAfterCancel(t *testing.T) {
	var processed int64

	cb := func(ctx Context, msg interface{}) {
		atomic.AddInt64(&processed, 1)
	}

	pp, committed := newTestPartitionProcessor(t, cb)

	ctx, cancel := context.WithCancel(context.Background())

	// buffer the messages before the processor starts consuming them, so all of
	// them are pending when the context gets cancelled
	for offset := int64(0); offset < 5; offset++ {
		pp.input <- &message{topic: "input", partition: 0, offset: offset, key: "key", value: []byte("1")}
	}
	cancel()

	waitRun := runPartitionProcessor(t, pp, ctx)
	waitRun()

	require.Zero(t, atomic.LoadInt64(&processed), "buffered messages must not be processed after the context was cancelled")
	require.Empty(t, committed(), "no offset must be committed for unprocessed messages")
}

// TestPartitionProcessor_SuccessWithCancelledContext verifies the counterpart of
// TestPartitionProcessor_FailWithCancelledContext: a callback that completes
// successfully has already emitted its messages and written its table updates,
// so its offset must be committed even if the partition context was cancelled
// meanwhile. Withholding the commit would turn completed work into a guaranteed
// reprocessing by the next owner of the partition.
func TestPartitionProcessor_SuccessWithCancelledContext(t *testing.T) {
	callbackEntered := make(chan struct{})

	cb := func(ctx Context, msg interface{}) {
		close(callbackEntered)
		// the partition is revoked while the callback runs, but the callback does
		// not depend on the context and completes successfully
		<-ctx.Context().Done()
	}

	pp, committed := newTestPartitionProcessor(t, cb)

	ctx, cancel := context.WithCancel(context.Background())
	waitRun := runPartitionProcessor(t, pp, ctx)

	pp.input <- &message{topic: "input", partition: 0, offset: 7, key: "key", value: []byte("1")}

	<-callbackEntered
	cancel()
	waitRun()

	require.Equal(t, []int64{7}, committed(), "successfully processed message must be committed")
}

// TestPartitionProcessor_CommitOrder_PendingBlocksLater verifies that a message
// which finishes processing does not commit while an *earlier* message of the
// same topic is still in flight.
//
// A commit acknowledges the offset to read next, so committing message N
// implicitly acknowledges every message before it. Completion is out of order
// whenever a callback finishes asynchronously (an emit, or DeferCommit), because
// the run loop moves on to the next message immediately. Since sarama's
// MarkOffset only ever moves forward, a later message used to acknowledge the
// earlier, still pending one.
func TestPartitionProcessor_CommitOrder_PendingBlocksLater(t *testing.T) {
	var (
		deferred = make(chan func(error), 1)
		consumed = make(chan int64, 2)
	)

	cb := func(ctx Context, msg interface{}) {
		// the first message completes asynchronously, the second one returns
		// right away and would otherwise commit immediately
		if ctx.Offset() == 0 {
			deferred <- ctx.DeferCommit()
		}
		consumed <- ctx.Offset()
	}

	pp, committed := newTestPartitionProcessor(t, cb)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitRun := runPartitionProcessor(t, pp, ctx)

	pp.input <- &message{topic: "input", partition: 0, offset: 0, key: "k0", value: []byte("1")}
	pp.input <- &message{topic: "input", partition: 0, offset: 1, key: "k1", value: []byte("1")}

	require.Equal(t, int64(0), <-consumed)
	require.Equal(t, int64(1), <-consumed)

	// offset 1 is fully processed, but offset 0 is not. Committing offset 1 here
	// would acknowledge offset 0 as well.
	requireCommittedStable(t, committed, nil,
		"no offset may be committed while an earlier message is still in flight")

	// completing offset 0 releases both, in offset order
	(<-deferred)(nil)

	requireCommittedEventually(t, committed, []int64{0, 1},
		"completing the pending message must commit it and the messages behind it")

	cancel()
	require.NoError(t, waitRun())
}

// TestPartitionProcessor_CommitOrder_FailedMessageNotSkipped covers the message
// loss this ordering protects against: a message that fails asynchronously must
// not have its offset acknowledged by a later message that succeeded, otherwise
// it is never redelivered.
func TestPartitionProcessor_CommitOrder_FailedMessageNotSkipped(t *testing.T) {
	var (
		deferred = make(chan func(error), 1)
		consumed = make(chan int64, 2)
	)

	cb := func(ctx Context, msg interface{}) {
		if ctx.Offset() == 0 {
			deferred <- ctx.DeferCommit()
		}
		consumed <- ctx.Offset()
	}

	pp, committed := newTestPartitionProcessor(t, cb)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitRun := runPartitionProcessor(t, pp, ctx)

	pp.input <- &message{topic: "input", partition: 0, offset: 0, key: "k0", value: []byte("1")}
	pp.input <- &message{topic: "input", partition: 0, offset: 1, key: "k1", value: []byte("1")}

	require.Equal(t, int64(0), <-consumed)
	require.Equal(t, int64(1), <-consumed)

	// offset 0 fails after offset 1 has already been processed successfully
	(<-deferred)(errors.New("emit failed"))

	require.Error(t, waitRun(), "an asynchronously failed message must shut down the processor")
	requireCommittedStable(t, committed, nil,
		"neither the failed offset nor the offset behind it may be committed")
}

// TestPartitionProcessor_CommitOrder_PerTopic verifies that commits are ordered
// per input topic and not globally. Each topic has its own offset sequence and
// its own committed offset, so a message pending on one topic must not hold back
// commits of another.
func TestPartitionProcessor_CommitOrder_PerTopic(t *testing.T) {
	var (
		deferred = make(chan func(error), 1)
		consumed = make(chan string, 2)
	)

	cb := func(ctx Context, msg interface{}) {
		if ctx.Topic() == "blocked" {
			deferred <- ctx.DeferCommit()
		}
		consumed <- string(ctx.Topic())
	}

	pp, committed := newTestPartitionProcessor(t, cb, Input("blocked", new(codec.Int64), cb))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitRun := runPartitionProcessor(t, pp, ctx)

	pp.input <- &message{topic: "blocked", partition: 0, offset: 5, key: "k0", value: []byte("1")}
	pp.input <- &message{topic: "input", partition: 0, offset: 9, key: "k1", value: []byte("1")}

	require.Equal(t, "blocked", <-consumed)
	require.Equal(t, "input", <-consumed)

	requireCommittedEventually(t, committed, []int64{9},
		"a message pending on one topic must not block commits of another topic")

	(<-deferred)(nil)

	requireCommittedEventually(t, committed, []int64{9, 5},
		"completing the pending message must commit its own topic")

	cancel()
	require.NoError(t, waitRun())
}

// TestPartitionProcessor_CommitOrder_IgnoredNilMessage verifies that the
// NilIgnore shortcut, which commits a nil message without running a callback,
// also respects the ordering. It commits directly from the run loop and would
// otherwise acknowledge an earlier in-flight message.
func TestPartitionProcessor_CommitOrder_IgnoredNilMessage(t *testing.T) {
	var (
		deferred = make(chan func(error), 1)
		consumed = make(chan int64, 1)
	)

	cb := func(ctx Context, msg interface{}) {
		deferred <- ctx.DeferCommit()
		consumed <- ctx.Offset()
	}

	pp, committed := newTestPartitionProcessor(t, cb)
	pp.opts.nilHandling = NilIgnore

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waitRun := runPartitionProcessor(t, pp, ctx)

	pp.input <- &message{topic: "input", partition: 0, offset: 0, key: "k0", value: []byte("1")}
	require.Equal(t, int64(0), <-consumed)

	// a nil message right behind the pending one is dropped and committed
	// without a callback
	pp.input <- &message{topic: "input", partition: 0, offset: 1, key: "k1", value: nil}

	requireCommittedStable(t, committed, nil,
		"an ignored nil message must not commit past an earlier in-flight message")

	(<-deferred)(nil)

	requireCommittedEventually(t, committed, []int64{0, 1},
		"the ignored nil message must be committed once the message before it completes")

	cancel()
	require.NoError(t, waitRun())
}
