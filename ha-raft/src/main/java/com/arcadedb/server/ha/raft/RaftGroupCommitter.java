/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.server.ha.raft;

import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.network.binary.ReplicatedEntryTooLargeException;
import com.arcadedb.network.binary.ReplicationQueueFullException;
import com.arcadedb.server.ha.raft.ratis.RatisRefusedEntryErrorFilter;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.retry.ClientRetryEvent;
import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.exceptions.AlreadyClosedException;
import org.apache.ratis.protocol.exceptions.LeaderNotReadyException;
import org.apache.ratis.protocol.exceptions.LeaderSteppingDownException;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.thirdparty.com.google.protobuf.UnsafeByteOperations;
import org.apache.ratis.util.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * Groups multiple Raft entries into batched submissions to amortize gRPC round-trip cost.
 * Each transaction enqueues its entry and blocks; a background flusher collects all pending
 * entries and sends them via pipelined async calls, then notifies all waiting threads.
 */
class RaftGroupCommitter {

  /**
   * Default cap if no explicit value is provided. Matches {@code GlobalConfiguration.HA_GRPC_MESSAGE_SIZE_MAX}.
   */
  static final long DEFAULT_MESSAGE_SIZE_MAX = 128L * 1024 * 1024;

  /** Default total-bytes backpressure budget for pending entries when none is provided. */
  static final long DEFAULT_MAX_QUEUED_BYTES = 256L * 1024 * 1024;

  /** Throttle for the "approaching cap" warning: at most one log line per minute. */
  private static final long WARN_THROTTLE_MS = 60_000;

  /**
   * Test-only fault injection (issue #4790). When non-null and the predicate accepts an entry,
   * {@link #submitAndWait(byte[])} still enqueues that entry (so the flusher dispatches it to Ratis
   * for real and it commits on the followers) but then immediately throws a
   * {@link ReplicationDispatchedTimeoutException} instead of waiting for the quorum result. This
   * deterministically reproduces the "entry dispatched, quorum wait timed out" window without having
   * to stall real followers. Always {@code null} in production.
   */
  static volatile Predicate<byte[]> TEST_FORCE_DISPATCHED_TIMEOUT = null;

  private final    RaftClient                                   raftClient;
  private final    Quorum                                       quorum;
  private final    long                                         quorumTimeout;
  private final    int                                          maxBatchSize;
  private final    int                                          offerTimeoutMs;
  private final    long                                         messageSizeMax;
  private final    long                                         maxQueuedBytes;
  private final    Runnable                                     onClientClosed;
  private final    LinkedBlockingQueue<CancellablePendingEntry> queue;
  private final    Thread                                       flusher;
  private final    AtomicLong                                   lastApproachingCapWarnAt = new AtomicLong();
  // Total bytes of entries currently sitting in the queue (reserved at enqueue, released at dequeue).
  // Backs the byte-bounded backpressure so a flood of large transactions cannot exhaust the heap
  // before the entry-count bound engages.
  private final    AtomicLong                                   queuedBytes              = new AtomicLong();
  private volatile boolean                                      running                  = true;

  RaftGroupCommitter(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout) {
    this(raftClient, quorum, quorumTimeout, 500, 10_000, 100, DEFAULT_MESSAGE_SIZE_MAX, null);
  }

  RaftGroupCommitter(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize) {
    this(raftClient, quorum, quorumTimeout, maxBatchSize, 10_000, 100, DEFAULT_MESSAGE_SIZE_MAX, null);
  }

  RaftGroupCommitter(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize, final int maxQueueSize, final int offerTimeoutMs) {
    this(raftClient, quorum, quorumTimeout, maxBatchSize, maxQueueSize, offerTimeoutMs,
        DEFAULT_MESSAGE_SIZE_MAX, null);
  }

  /**
   * @param messageSizeMax maximum size of the payload of a single replicated entry: the smaller of
   *                       {@code arcadedb.ha.grpcMessageSizeMax} and {@code arcadedb.ha.appendBufferSize},
   *                       less the framing Ratis wraps around the payload
   *                       (see {@code RaftPropertiesBuilder.maxReplicatedEntrySize}). Entries above it are
   *                       rejected synchronously in {@link #submitAndWait(byte[])} with a clear,
   *                       non-retryable {@link ReplicatedEntryTooLargeException}, instead of being
   *                       dispatched and either leaving the Ratis {@code SlidingWindow} CLOSED for the
   *                       lifetime of the {@link RaftClient} or making the leader step down (issue #4743).
   * @param onClientClosed invoked once when {@link #flushBatch} observes that the underlying Ratis
   *                       client has entered a permanent {@code CLOSED} state. The caller is expected
   *                       to rebuild the {@link RaftClient} (and this committer) so subsequent batches
   *                       use a fresh client. May be {@code null} for tests.
   */
  RaftGroupCommitter(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize, final int maxQueueSize, final int offerTimeoutMs,
      final long messageSizeMax, final Runnable onClientClosed) {
    this(raftClient, quorum, quorumTimeout, maxBatchSize, maxQueueSize, offerTimeoutMs, messageSizeMax,
        DEFAULT_MAX_QUEUED_BYTES, onClientClosed);
  }

  /**
   * @param messageSizeMax maximum size of the payload of a single replicated entry: the smaller of
   *                       {@code arcadedb.ha.grpcMessageSizeMax} and {@code arcadedb.ha.appendBufferSize},
   *                       less the framing Ratis wraps around the payload
   *                       (see {@code RaftPropertiesBuilder.maxReplicatedEntrySize}). Entries above it are
   *                       rejected synchronously in {@link #submitAndWait(byte[])} with a clear,
   *                       non-retryable {@link ReplicatedEntryTooLargeException}, instead of being
   *                       dispatched and either leaving the Ratis {@code SlidingWindow} CLOSED for the
   *                       lifetime of the {@link RaftClient} or making the leader step down (issue #4743).
   * @param maxQueuedBytes total-bytes backpressure budget for pending (not-yet-dispatched) entries.
   *                       Complements {@code maxQueueSize} (an entry-count bound): since a single
   *                       entry can be up to {@code messageSizeMax}, a count-only bound would let a
   *                       flood of large transactions exhaust the heap before backpressure engages.
   *                       Clamped up to {@code messageSizeMax} so one maximum-size entry always fits.
   * @param onClientClosed invoked once when {@link #flushBatch} observes that the underlying Ratis
   *                       client has entered a permanent {@code CLOSED} state. The caller is expected
   *                       to rebuild the {@link RaftClient} (and this committer) so subsequent batches
   *                       use a fresh client. May be {@code null} for tests.
   */
  RaftGroupCommitter(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize, final int maxQueueSize, final int offerTimeoutMs,
      final long messageSizeMax, final long maxQueuedBytes, final Runnable onClientClosed) {
    this.raftClient = raftClient;
    this.quorum = quorum;
    this.quorumTimeout = quorumTimeout;
    this.maxBatchSize = maxBatchSize;
    this.offerTimeoutMs = offerTimeoutMs;
    this.messageSizeMax = messageSizeMax;
    // Never set the byte budget below the single-message cap, or a legitimate maximum-size entry could
    // never be enqueued (permanent backpressure deadlock for that transaction).
    this.maxQueuedBytes = Math.max(maxQueuedBytes, messageSizeMax);
    this.onClientClosed = onClientClosed;
    this.queue = new LinkedBlockingQueue<>(maxQueueSize);
    this.flusher = new Thread(this::flushLoop, "arcadedb-raft-group-committer");
    this.flusher.setDaemon(true);
    this.flusher.start();
  }

  /**
   * Maximum size of a single replicated entry. Producers that can split their payload (index
   * compaction replication, DDL schema entries) chunk against this value so they never hand
   * {@link #submitAndWait(byte[])} an entry it must reject.
   */
  long maxEntrySize() {
    return messageSizeMax;
  }

  /**
   * The array is not copied: the caller must not change it after this call, not even once the call returned or failed, since the
   * Raft client can still be sending it.
   *
   * @return the Raft log index the entry committed at, or -1 when it is not known. Callers that must
   * observe their own write locally (a replica, whose pages are written asynchronously by the state
   * machine) wait for this index; see {@code RaftReplicatedDatabase} and issue #5503.
   */
  long submitAndWait(final byte[] entry) {
    return submitAndWait(UnsafeByteOperations.unsafeWrap(entry));
  }

  /** As {@link #submitAndWait(byte[])}. The entry goes to the Raft client as it is, without a copy. */
  long submitAndWait(final ByteString entry) {
    return submitAndWaitForEntry(entry).logIndex;
  }

  /**
   * {@link #submitAndWait(ByteString)}, returning what the LEADER's state machine answered for the entry instead of
   * the log index (issue #7509). Null when the reply carried no message.
   */
  String submitAndWaitForReply(final ByteString entry) {
    return submitAndWaitForEntry(entry).applyReply;
  }

  private CancellablePendingEntry submitAndWaitForEntry(final ByteString entry) {
    // Pre-check the entry against the maximum size the cluster can actually replicate - the SMALLER
    // of arcadedb.ha.grpcMessageSizeMax and arcadedb.ha.appendBufferSize, less the framing Ratis wraps
    // around the payload (see RaftPropertiesBuilder.maxReplicatedEntrySize): the log measures the
    // WRAPPED entry, so a payload equal to the bare limit is already above it. Dispatching an
    // oversized entry is far worse than a rejected request:
    //   - above the gRPC frame cap, Ratis leaves the client SlidingWindow CLOSED for the lifetime of
    //     this RaftClient (every subsequent flush logs "is closed" and never lands a write);
    //   - above the appender byte limit, RaftLogBase.append throws a StateMachineException whose
    //     leaderShouldStepDown() is true, so the LEADER STEPS DOWN. The caller retries the same
    //     oversized entry against the next leader and topples it too: unbounded election churn while
    //     the write never lands (issue #4743).
    // So fail fast, non-retryably, naming the knob that actually binds.
    final int entrySize = entry.size();
    if (entrySize > messageSizeMax) {
      throw new ReplicatedEntryTooLargeException(String.format(
          """
          Replicated entry size %d bytes exceeds the maximum replicated Raft entry size of %d bytes \
          (the smaller of arcadedb.ha.appendBufferSize and arcadedb.ha.grpcMessageSizeMax). \
          Reduce the batch size (e.g. fewer rows per GraphBatch / SQL transaction, or smaller records), \
          or raise arcadedb.ha.appendBufferSize - and with it arcadedb.ha.writeBufferSize, which must stay \
          >= appendBufferSize + 8 bytes. Bigger entries also raise leader heartbeat latency and risk \
          election churn under load.""",
          entrySize, messageSizeMax));
    }

    // One-shot warning when we cross 80% of the cap, throttled to once per minute. The intent is
    // to help operators tune their batch size before they hit the hard cap.
    if (entrySize * 5L > messageSizeMax * 4L) {
      final long now = System.currentTimeMillis();
      final long last = lastApproachingCapWarnAt.get();
      if (now - last >= WARN_THROTTLE_MS && lastApproachingCapWarnAt.compareAndSet(last, now)) {
        LogManager.instance().log(this, Level.WARNING,
            """
            Replicated entry size %d bytes is approaching the maximum replicated Raft entry size of %d bytes \
            (>%d%%). Consider reducing the batch size, or raise arcadedb.ha.appendBufferSize (and \
            arcadedb.ha.writeBufferSize with it). Large entries also raise leader heartbeat latency and risk \
            election churn under load.""",
            entrySize, messageSizeMax, (int) (entrySize * 100L / messageSizeMax));
      }
    }

    // Byte-bounded backpressure: reserve this entry's bytes against the queued-bytes budget BEFORE
    // enqueuing. Because a single entry can be up to messageSizeMax, the entry-count bound alone can
    // let a flood of large transactions exhaust the heap; this reservation makes the leader throw a
    // retryable ReplicationQueueFullException instead of running out of memory under heavy ingest.
    if (!reserveQueuedBytes(entrySize))
      throw new ReplicationQueueFullException(
          "Replication queue byte budget exhausted (" + queuedBytes.get() + " of " + maxQueuedBytes
              + " bytes pending, entry=" + entrySize + " bytes). Leader is overloaded, retry later");

    final long timeoutMs = 2 * quorumTimeout;
    final CancellablePendingEntry pending = new CancellablePendingEntry(entry);
    try {
      if (!queue.offer(pending, offerTimeoutMs, TimeUnit.MILLISECONDS)) {
        queuedBytes.addAndGet(-entrySize); // release the reservation: the entry never entered the queue
        throw new ReplicationQueueFullException(
            "Replication queue is full (" + queue.remainingCapacity() + " remaining of " + (queue.size()
                + queue.remainingCapacity()) + " max). Server is overloaded, retry later");
      }
    } catch (final InterruptedException e) {
      queuedBytes.addAndGet(-entrySize); // release the reservation on interrupt
      Thread.currentThread().interrupt();
      throw new ReplicationQueueFullException("Interrupted while waiting for replication queue space");
    }

    // Close the strand-after-stop window: a concurrent stop()/transferPendingTo() may have halted the
    // flusher and drained the queue AFTER we reserved bytes but BEFORE our offer landed (a caller can
    // still hold the old volatile broker reference across a leader refresh). Such an entry would sit in
    // a queue nothing polls, blocking this caller for the whole 2*quorumTimeout grace window. Re-check
    // running now that the entry is enqueued: if the committer has stopped and the entry is still ours
    // to reclaim, fail fast with a retryable error so the caller re-submits against the fresh broker.
    // The queue lock orders offer/drain, so if the drain already finished this read observes running=
    // false and remove() succeeds; if remove() fails a concurrent flusher/transfer already took the
    // entry and will complete its future, so we fall through to the normal wait.
    if (!running && queue.remove(pending)) {
      queuedBytes.addAndGet(-entrySize); // release the reservation: we reclaimed the un-dispatched entry
      throw new QuorumNotReachedException("Group committer stopped before dispatch; retry");
    }

    // Test-only: simulate "entry dispatched, then quorum wait timed out" deterministically. The
    // entry stays on the queue (PENDING), so the flusher still dispatches and commits it for real;
    // we just abandon the wait here with the same exception the production grace-expiry path uses.
    final Predicate<byte[]> forceTimeout = TEST_FORCE_DISPATCHED_TIMEOUT;
    if (forceTimeout != null && forceTimeout.test(entry.toByteArray()))
      throw new ReplicationDispatchedTimeoutException(
          "TEST: forced dispatched-timeout simulation (entry was dispatched to Raft)");

    try {
      final Exception error = pending.future.get(timeoutMs, TimeUnit.MILLISECONDS);
      if (error != null)
        throw error instanceof RuntimeException re ? re : dispatchAware(pending, error.getMessage());
    } catch (final TimeoutException e) {
      if (pending.tryCancel())
        throw new QuorumNotReachedException("Group commit timed out after " + timeoutMs + "ms (cancelled before dispatch)");

      try {
        final Exception error = pending.future.get(quorumTimeout, TimeUnit.MILLISECONDS);
        if (error != null)
          throw error instanceof RuntimeException re ? re : dispatchAware(pending, error.getMessage());
      } catch (final TimeoutException e2) {
        // The entry was dispatched to Ratis and may still reach quorum and commit on the followers
        // (and on this leader's state machine with the origin-skip). The outcome is INDETERMINATE,
        // not a clean failure: surface a dedicated exception so the caller reconciles instead of
        // rolling back and silently dropping the write on the leader (issue #4790).
        throw new ReplicationDispatchedTimeoutException(
            "Group commit timed out after " + timeoutMs + "ms + " + quorumTimeout + "ms grace (entry was dispatched to Raft)");
      } catch (final RuntimeException re) {
        throw re;
      } catch (final Exception ex) {
        throw dispatchAware(pending, "Group commit failed during grace wait: " + ex.getMessage());
      }
    } catch (final RuntimeException e) {
      throw e;
    } catch (final InterruptedException e) {
      // an entry that is still queued must not be sent after the caller was told it is not replicated; when it is already
      // dispatched the cancel fails and dispatchAware says so (issue #15999).
      // The interrupt flag is deliberately NOT restored: a compaction reconciles a dispatched entry by waiting for its
      // outcome (RaftReplicatedDatabase.awaitPublicationOutcome), and a set flag would end that wait at once, as unknown
      pending.tryCancel();
      throw dispatchAware(pending, "Group commit interrupted");
    } catch (final Exception e) {
      throw dispatchAware(pending, "Group commit failed: " + e.getMessage());
    }

    return pending;
  }

  /**
   * Builds the right exception for a failed wait depending on whether the entry was already
   * dispatched to Ratis. A {@code DISPATCHED} entry may still commit on the followers (and on this
   * leader's state machine), so its outcome is indeterminate and must be surfaced as a
   * {@link ReplicationDispatchedTimeoutException} so the caller reconciles instead of rolling back
   * and skipping its local apply (issue #4790). A {@code PENDING}/{@code CANCELLED} entry never left
   * this node, so a plain {@link QuorumNotReachedException} (safe to roll back) is correct.
   */
  private static ArcadeDBException dispatchAware(final CancellablePendingEntry pending, final String message) {
    if (pending.state.get() == CancellablePendingEntry.DISPATCHED)
      return new ReplicationDispatchedTimeoutException(message + " (entry was dispatched to Raft)");
    return new QuorumNotReachedException(message);
  }

  /**
   * Reserves {@code entrySize} bytes against the queued-bytes budget, waiting up to
   * {@code offerTimeoutMs} for the flusher to drain and free space. Returns {@code false} if the
   * budget stays exhausted for the whole window (the caller then surfaces a retryable backpressure
   * error). The reservation is released by {@link #releaseQueuedBytes} once the entry is dequeued,
   * or directly by the caller if the subsequent {@code queue.offer} fails.
   */
  boolean reserveQueuedBytes(final int entrySize) {
    final long deadline = System.currentTimeMillis() + offerTimeoutMs;
    while (true) {
      final long current = queuedBytes.get();
      if (current + entrySize <= maxQueuedBytes) {
        if (queuedBytes.compareAndSet(current, current + entrySize))
          return true;
        continue; // lost the CAS race; re-read and retry without backing off
      }
      if (System.currentTimeMillis() >= deadline)
        return false;
      try {
        Thread.sleep(Math.min(5L, Math.max(1L, offerTimeoutMs / 10L)));
      } catch (final InterruptedException ie) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
  }

  /** Bytes of entries currently reserved in the queue (for backpressure metrics and tests). */
  long getQueuedBytes() {
    return queuedBytes.get();
  }

  /** Releases the byte reservations of entries that have just left the queue. */
  private void releaseQueuedBytes(final List<CancellablePendingEntry> entries) {
    long total = 0;
    for (final CancellablePendingEntry e : entries)
      total += e.entry.size();
    if (total > 0)
      queuedBytes.addAndGet(-total);
  }

  void stop() {
    running = false;
    flusher.interrupt();
    CancellablePendingEntry pending;
    while ((pending = queue.poll()) != null) {
      queuedBytes.addAndGet(-pending.entry.size()); // released: entry left the queue
      pending.future.complete(new QuorumNotReachedException("Group committer shutting down"));
    }
  }

  /**
   * Stops the flusher and transfers undispatched (still {@code PENDING}) entries from this
   * committer's queue into {@code target}'s queue, preserving their original futures so the
   * original {@link #submitAndWait} caller blocks until the entry is replicated through the
   * fresh client. Used during {@code RaftHAServer.refreshRaftClient} so a brief leader hiccup
   * does not surface as "Group committer shutting down" errors to in-flight callers.
   * <p>
   * Entries that have already been dispatched to the old {@link RaftClient} stay attached to
   * that client and are completed with the usual error path; we cannot safely re-send them on
   * the new client because Ratis may have committed them on the old one.
   *
   * @return number of entries transferred
   */
  int transferPendingTo(final RaftGroupCommitter target) {
    running = false;
    flusher.interrupt();
    try {
      flusher.join(1_000);
    } catch (final InterruptedException ie) {
      Thread.currentThread().interrupt();
    }

    int transferred = 0;
    int dropped = 0;
    CancellablePendingEntry pending;
    while ((pending = queue.poll()) != null) {
      // Entry left this committer's queue: release its byte reservation here. Transferred entries are
      // re-reserved on the target below so the byte budget stays accurate across the handoff.
      queuedBytes.addAndGet(-pending.entry.size());
      // Only PENDING entries can be safely re-sent. DISPATCHED ones are already tied to the
      // old RaftClient's SlidingWindow; CANCELLED ones already had their futures completed.
      if (pending.state.get() != CancellablePendingEntry.PENDING) {
        // Already dispatched or cancelled: complete with the standard shutdown error so the
        // caller sees a NeedRetryException and retries against the new broker on its own.
        if (!pending.future.isDone())
          pending.future.complete(new QuorumNotReachedException("Group committer shutting down"));
        dropped++;
        continue;
      }
      // Re-queue on the new committer's queue. offer() may fail if the new queue is already
      // full; in that case we surface a retryable error rather than blocking the refresh path.
      if (!target.queue.offer(pending)) {
        pending.future.complete(new ReplicationQueueFullException(
            "Replication queue full after RaftClient refresh; retry"));
        dropped++;
        continue;
      }
      target.queuedBytes.addAndGet(pending.entry.size()); // account the transferred entry on the target
      transferred++;
    }
    if (transferred > 0 || dropped > 0)
      LogManager.instance().log(this, Level.INFO,
          "Transferred %d pending entries to fresh committer (%d dropped)", transferred, dropped);
    return transferred;
  }

  private void flushLoop() {
    final List<CancellablePendingEntry> batch = new ArrayList<>(maxBatchSize);

    while (running) {
      try {
        final CancellablePendingEntry first = queue.poll(100, TimeUnit.MILLISECONDS);
        if (first == null)
          continue;

        batch.clear();
        batch.add(first);
        queue.drainTo(batch, maxBatchSize - 1);

        // Entries have left the queue: release their byte reservations now (they are about to be
        // dispatched and held by Ratis, no longer pending in our backpressure budget).
        releaseQueuedBytes(batch);

        flushBatch(batch);

      } catch (final InterruptedException e) { // noopengrep: interrupted-exception-swallowed - see below
        if (!running)
          break;
        // Interrupted while still running (e.g. the flag restored by flushBatch's interrupt
        // handling made poll() throw): swallow it and keep flushing. The interrupt protocol for
        // this thread is stop()/transferPendingTo(), which set running=false BEFORE interrupting;
        // re-asserting the flag here would make the next poll() throw immediately and busy-spin.
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING, "Error in group commit flusher: %s", e.getMessage());
        for (final CancellablePendingEntry p : batch)
          p.future.complete(e);
        batch.clear();
      }
    }
  }

  @SuppressWarnings("unchecked")
  private void flushBatch(final List<CancellablePendingEntry> batch) {
    if (raftClient == null) {
      final Exception err = new QuorumNotReachedException("RaftClient not available");
      for (final CancellablePendingEntry p : batch)
        p.future.complete(err);
      return;
    }

    boolean clientClosedDetected = false;

    final CompletableFuture<RaftClientReply>[] futures = new CompletableFuture[batch.size()];
    final EntryMessage[] messages = new EntryMessage[batch.size()];
    for (int i = 0; i < batch.size(); i++) {
      final CancellablePendingEntry p = batch.get(i);
      if (!p.tryDispatch()) {
        p.future.complete(new QuorumNotReachedException("cancelled before dispatch"));
        futures[i] = null;
        continue;
      }
      final EntryMessage msg = new EntryMessage(p.entry);
      messages[i] = msg;
      try {
        futures[i] = raftClient.async().send(msg);
      } catch (final Throwable t) {
        // Synchronous failure (e.g. SlidingWindow already CLOSED). Surface to the caller and
        // remember to ask the host to refresh the client.
        if (isClientClosed(t))
          clientClosedDetected = true;
        p.future.complete(new QuorumNotReachedException(
            "Group commit dispatch failed: " + (t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName())));
        futures[i] = null;
      }
    }

    // From here every remaining entry has been DISPATCHED: the request entered the Ratis client and
    // may have reached the leader's Raft log even when the wait below fails (lost reply, interrupt,
    // timeout, negative reply after internal Ratis retries). Such an entry can still commit on the
    // followers AND on this node's state machine, so its failure must surface as a
    // ReplicationDispatchedTimeoutException (indeterminate outcome, issue #4790): the originator then
    // marks the transaction for local apply instead of rolling back and origin-skipping a write the
    // rest of the cluster keeps - the silent leader divergence behind issue #4743's bulk-load churn.
    //
    // quorumTimeout is a deadline for the WHOLE batch, not a fresh budget per entry: every future was
    // already dispatched above, concurrently, before this loop starts. Awaiting each one with its own
    // full quorumTimeout turns a stalled quorum into a batch.size() x quorumTimeout stall on this
    // single flusher thread instead of the intended quorumTimeout (issue #5848). Take one deadline
    // before the loop and derive each wait from what remains of it. A negative/zero remaining budget
    // is safe to pass straight through: CompletableFuture#get(timeout, unit) checks completion BEFORE
    // looking at the timeout, so an already-replied entry still completes instantly instead of being
    // punished for sharing a batch with slower entries; only a not-yet-done future turns that into an
    // immediate TimeoutException.
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(quorumTimeout);
    for (int i = 0; i < batch.size(); i++) {
      if (futures[i] == null)
        continue;

      try {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        final RaftClientReply reply = futures[i].get(remainingNanos, TimeUnit.NANOSECONDS);
        if (!reply.isSuccess()) {
          // The leader refused the entry BEFORE appending it (a page-version conflict detected in
          // ArcadeStateMachine.preAppendTransaction, issue #6965, or a leadership transfer in progress, issue #11951):
          // a definite outcome, and a retryable one, unless the Ratis client re-sent the entry. Ratis rebuilds the cause
          // on the client side from its class name and message, so a conflict arrives as the same
          // ConcurrentModificationException the leader threw.
          final ReplicatedEntryTooLargeException tooLarge = refusedAsTooLarge(reply.getException());
          if (tooLarge != null && !messages[i].earlierAttemptMayHaveLanded) {
            // The leader measured the entry against its own limit and turned it away before appending it: as definite
            // as the pre-check in submitAndWait, and just as final, since the same entry is too large for it again.
            // Not for a call the Ratis client re-sent after an attempt that may have reached another leader's log.
            batch.get(i).future.complete(tooLarge);
            continue;
          }
          final NeedRetryException refused = refusedBeforeAppend(reply.getException(), messages[i]);
          if (refused != null) {
            batch.get(i).future.complete(refused);
            continue;
          }
          final String err = reply.getException() != null ? reply.getException().getMessage() : "replication failed";
          if (isClientClosed(reply.getException()))
            clientClosedDetected = true;
          batch.get(i).future.complete(new ReplicationDispatchedTimeoutException(
              "Raft replication failed: " + err + " (entry was dispatched to Raft; outcome unknown)"));
          continue;
        }

        if (quorum == Quorum.ALL) {
          final long logIndex = reply.getLogIndex();
          try {
            // Same shared-deadline pattern as the get() above (issue #6373, a surviving sibling of
            // #5848): the blocking io().watch() overload has no timeout parameter at all, so it must
            // not be used here - it would turn a stalled ALL confirmation into an unbounded per-entry
            // wait on this single flusher thread, the exact bug the deadline above already fixed for
            // the MAJORITY leg. The async overload's future gives the same bound the get() loop uses.
            final long remainingWatchNanos = deadlineNanos - System.nanoTime();
            final RaftClientReply watchReply = raftClient.async()
                .watch(logIndex, RaftProtos.ReplicationLevel.ALL_COMMITTED)
                .get(remainingWatchNanos, TimeUnit.NANOSECONDS);
            if (!watchReply.isSuccess()) {
              batch.get(i).future.complete(new MajorityCommittedAllFailedException(
                  "ALL quorum not reached after MAJORITY commit at logIndex=" + logIndex, null, logIndex));
              continue;
            }
          } catch (final TimeoutException te) {
            batch.get(i).future.complete(new MajorityCommittedAllFailedException(
                "ALL quorum not reached within batch deadline after MAJORITY commit at logIndex=" + logIndex, te, logIndex));
            continue;
          } catch (final InterruptedException ie) {
            // Rethrow instead of swallowing: this must reach the outer catch (final InterruptedException)
            // below so the whole remaining batch gets fast-aborted, not just this one entry. Swallowing it
            // here would clear the interrupt flag and let every later entry in the batch fall through to a
            // fresh full-length wait - the same unbounded-stall shape issue #6373 fixed for the get() above,
            // just relocated to the interrupt path.
            Thread.currentThread().interrupt();
            throw ie;
          } catch (final Exception e) {
            if (isClientClosed(e))
              clientClosedDetected = true;
            batch.get(i).future.complete(new MajorityCommittedAllFailedException(
                "ALL quorum watch failed after MAJORITY commit at logIndex=" + logIndex + ": " + e.getMessage(), e, logIndex));
            continue;
          }
        }

        batch.get(i).logIndex = reply.getLogIndex();
        // What the LEADER's state machine answered for this entry. Normally "OK"; a security entry whose
        // compare-and-set precondition no longer held answers SECURITY_ENTRY_SUPERSEDED, and the submitter
        // retries against the fresh document rather than believing its change landed (issue #7509).
        //
        // Decoded for EVERY entry rather than only for the three security types, which this class cannot tell
        // apart without parsing the payload it is deliberately opaque to. The reply content is a short constant
        // - "OK" today - so the cost is one small String per committed entry, against a per-type dispatch that
        // would push entry-format knowledge down into the committer.
        batch.get(i).applyReply = reply.getMessage() != null ?
            reply.getMessage().getContent().toStringUtf8() :
            null;
        batch.get(i).future.complete(null); // success - after ALL check
      } catch (final InterruptedException ie) {
        // The flusher was interrupted (client refresh after leader churn, or shutdown) while
        // awaiting quorum results. This entry and every remaining one were already dispatched, so
        // complete them all as indeterminate and stop waiting: lingering here for quorumTimeout per
        // entry would stall the refresh path that interrupted us.
        Thread.currentThread().interrupt();
        for (int j = i; j < batch.size(); j++)
          if (futures[j] != null && !batch.get(j).future.isDone())
            batch.get(j).future.complete(new ReplicationDispatchedTimeoutException(
                "Group commit interrupted while awaiting quorum result (entry was dispatched to Raft; outcome unknown)"));
        break;
      } catch (final Exception e) {
        // The Ratis client turns a refusal reply into an exceptional completion rather than a failed reply
        // (RaftClientImpl.handleRaftException), so the leader's pre-append refusals (issues #6965, #11951) arrive here.
        final ReplicatedEntryTooLargeException tooLarge = refusedAsTooLarge(e);
        if (tooLarge != null && !messages[i].earlierAttemptMayHaveLanded) {
          batch.get(i).future.complete(tooLarge);
          continue;
        }
        final NeedRetryException refused = refusedBeforeAppend(e, messages[i]);
        if (refused != null) {
          batch.get(i).future.complete(refused);
          continue;
        }
        if (isClientClosed(e))
          clientClosedDetected = true;
        final String detail = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        batch.get(i).future.complete(new ReplicationDispatchedTimeoutException(
            "Group commit entry failed: " + detail
                + (messages[i].earlierAttemptMayHaveLanded ? " (re-sent after an attempt that may have reached a log)" : "")
                + " (entry was dispatched to Raft; outcome unknown)"));
      }
    }

    HALog.log(this, HALog.DETAILED, "Group commit flushed %d entries in one batch", batch.size());

    // The Ratis SlidingWindow client never recovers from AlreadyClosedException; any future send on
    // it fails the same way. Hand off to the host so it can rebuild the RaftClient (see
    // RaftHAServer.refreshRaftClient). We invoke off the flush loop to avoid deadlock with the
    // synchronized refresh path.
    if (clientClosedDetected && onClientClosed != null) {
      LogManager.instance().log(this, Level.WARNING,
          "Detected permanently CLOSED Raft client during group commit; requesting client refresh");
      final Runnable cb = onClientClosed;
      Thread.ofVirtual().name("arcadedb-raft-client-refresh").start(() -> {
        try {
          cb.run();
        } catch (final Throwable t) {
          LogManager.instance().log(this, Level.WARNING, "RaftClient refresh callback failed: %s", t.getMessage());
        }
      });
    }
  }

  /**
   * The retryable refusal the leader turned the entry away with BEFORE appending it, or {@code null} when the failure is
   * something else or the outcome is not definite. Such an entry never reached the log, so the caller rolls back and
   * retries, exactly as for a single-node conflict. Two refusals qualify: the page-version conflict of issue #6965 and
   * the {@code LeaderSteppingDownException} a leader answers every write with while a leadership transfer is pending
   * (issue #11951). One walk, shared with the log filter that mutes the same refusals.
   * <p>
   * The stepping-down refusal counts only for an entry no earlier attempt of which may have reached a leader's log
   * ({@link EntryMessage#earlierAttemptMayHaveLanded}). It describes the attempt it answers, and the Ratis client sends a
   * call again after a failed attempt: a reply lost or late past the request timeout, a stream reset, or a
   * {@code NotLeaderException} a deposed leader gives the entries it HAD appended. A leader stepping down - the same one
   * that holds the first copy included, since Ratis checks the leader state before its retry cache - then refuses the
   * new copy while the first one commits. Such an outcome stays the unknown one it always was.
   * <p>
   * The page conflict keeps the verdict it has had since #6965 whatever the attempt. The same reasoning reaches a conflict
   * on a re-sent copy, which the call's own first copy can have caused, but treating every such conflict as unknown
   * would turn the ordinary conflicts of a leadership change into "outcome unknown" answers: a separate decision.
   */
  static NeedRetryException refusedBeforeAppend(final Throwable thrown, final EntryMessage message) {
    final NeedRetryException refused = RatisRefusedEntryErrorFilter.refusedBeforeAppend(thrown);
    if (refused != null && message.earlierAttemptMayHaveLanded && CauseChain.contains(thrown, LeaderSteppingDownException.class))
      return null;
    return refused;
  }

  /**
   * The size refusal a leader answered an entry with BEFORE appending it (see {@code ArcadeStateMachine.startTransaction}),
   * or {@code null} when the failure is something else. Ratis carries it as the cause of a {@code StateMachineException}
   * and rebuilds it on this side from its class name and message.
   */
  static ReplicatedEntryTooLargeException refusedAsTooLarge(final Throwable thrown) {
    return CauseChain.find(thrown, ReplicatedEntryTooLargeException.class);
  }

  /**
   * The retry policy of a Raft client the group committer sends through: {@code policy}, recording on each
   * {@link EntryMessage} whose attempt failed in a way that leaves open whether a leader appended it (issue #11951).
   * <p>
   * {@code OrderedAsync} sends a call again only after a failed attempt (a transport error, or a
   * {@code NotLeaderException} / {@code LeaderNotReadyException} reply, which the gRPC client turns into one), and it asks
   * the retry policy about every failed attempt before it does; any other reply, a refusal included, ends the call. Each
   * attempt is rebuilt around the same {@link Message} instance, so the entry is marked before any copy a leader could
   * refuse goes out. Marked whatever the verdict: an attempt that failed and is not retried ends the call with that
   * failure, never with a refusal.
   */
  static RetryPolicy recordingResends(final RetryPolicy policy) {
    return new ResendRecordingRetryPolicy(policy);
  }

  /**
   * Whether an attempt that failed with {@code failure} may have been appended to a leader's log. Two failures prove it was
   * not, and both are what a leadership change answers most of its writes with. Ratis 3.3 raises
   * {@link LeaderNotReadyException} only in {@code RaftServerImpl.checkLeaderState}, which runs before the append, while a
   * new leader has not committed its first entry. A {@link NotLeaderException} naming a suggested leader comes from a server
   * that knows another leader, refusing in {@code checkLeaderState} or {@code appendTransaction} before the append; the
   * deposed leader's answer to the entries it had appended ({@code LeaderStateImpl.stop}) is built while the server still
   * names itself the leader, and so names none. Everything else - a timeout, a closed stream or client, a refusal naming no
   * leader - leaves the question open.
   */
  static boolean mayHaveBeenAppended(final Throwable failure) {
    final Throwable cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
    if (cause instanceof LeaderNotReadyException)
      return false;
    if (cause instanceof NotLeaderException notLeader)
      return notLeader.getSuggestedLeader() == null;
    return true;
  }

  /** See {@link #recordingResends(RetryPolicy)}. */
  static final class ResendRecordingRetryPolicy implements RetryPolicy {
    private final RetryPolicy delegate;

    private ResendRecordingRetryPolicy(final RetryPolicy delegate) {
      this.delegate = delegate;
    }

    @Override
    public Action handleAttemptFailure(final Event event) {
      if (event instanceof ClientRetryEvent clientEvent) {
        final RaftClientRequest request = clientEvent.getRequest();
        if (request != null && request.getMessage() instanceof EntryMessage entry && mayHaveBeenAppended(clientEvent.getCause()))
          entry.earlierAttemptMayHaveLanded = true;
      }
      return delegate.handleAttemptFailure(event);
    }

    @Override
    public String toString() {
      return delegate.toString();
    }
  }

  /**
   * The payload of one group-commit entry as the Ratis client sends it, and whether an attempt of it failed in a way that
   * leaves open whether a leader appended it (set by {@link #recordingResends(RetryPolicy)}). The same string form as
   * {@link Message#valueOf(ByteString)}.
   */
  static final class EntryMessage implements Message {
    private final    ByteString content;
    /** Written by the Ratis client's retry path, read by the flusher once the send future completed. */
    volatile boolean            earlierAttemptMayHaveLanded;

    EntryMessage(final ByteString content) {
      this.content = content;
    }

    @Override
    public ByteString getContent() {
      return content;
    }

    @Override
    public String toString() {
      return "Message:" + StringUtils.bytes2ShortString(content);
    }
  }

  /**
   * Recognizes the Ratis "client/SlidingWindow is CLOSED" failure mode by walking the cause chain.
   * Once it triggers, the only way to make progress is to rebuild the {@link RaftClient}.
   * Package-private for unit testing.
   */
  static boolean isClientClosed(final Throwable t) {
    if (t == null)
      return false;
    Throwable cur = t;
    for (int depth = 0; depth < 8 && cur != null; depth++) {
      if (cur instanceof AlreadyClosedException)
        return true;
      final String msg = cur.getMessage();
      if (msg != null && (msg.contains("is closed") || msg.contains("is already CLOSED")))
        return true;
      cur = cur.getCause();
    }
    return false;
  }

  private static class CancellablePendingEntry {
    static final int PENDING    = 0;
    static final int DISPATCHED = 1;
    static final int CANCELLED  = 2;

    final ByteString                   entry;
    final CompletableFuture<Exception> future = new CompletableFuture<>();
    final AtomicInteger                state  = new AtomicInteger(PENDING);

    // Raft log index this entry landed at, published by the flusher before it completes the future so
    // the submitting thread can wait for its OWN entry to be applied locally (#5503). Stays -1 on every
    // failure path, where there is no committed index to wait for.
    volatile long logIndex = -1;

    // The leader state machine's reply for this entry, published beside logIndex (issue #7509). Null on
    // every failure path and on any Ratis reply that carried no message.
    volatile String applyReply = null;

    CancellablePendingEntry(final ByteString entry) {
      this.entry = entry;
    }

    boolean tryDispatch() {
      return state.compareAndSet(PENDING, DISPATCHED);
    }

    boolean tryCancel() {
      return state.compareAndSet(PENDING, CANCELLED);
    }

  }
}
