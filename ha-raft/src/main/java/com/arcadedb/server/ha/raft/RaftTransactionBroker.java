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

import com.arcadedb.index.fulltext.FullTextCorpusDeltas;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.network.binary.ReplicatedEntryTooLargeException;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;

/**
 * Centralized broker for all Raft entry submission. Owns the {@link RaftGroupCommitter}
 * and exposes typed methods for each entry type. Encoding is handled internally via
 * {@link RaftLogEntryCodec}, so callers never touch the codec directly.
 *
 * <p>The broker delegates to {@link RaftGroupCommitter#submitAndWait} which provides
 * batching and cancellation (preventing phantom commits).
 */
public class RaftTransactionBroker {

  private final RaftGroupCommitter groupCommitter;

  public RaftTransactionBroker(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout) {
    this(raftClient, quorum, quorumTimeout, 500, 10_000, 100);
  }

  public RaftTransactionBroker(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize) {
    this(raftClient, quorum, quorumTimeout, maxBatchSize, 10_000, 100);
  }

  public RaftTransactionBroker(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize, final int maxQueueSize, final int offerTimeoutMs) {
    this(raftClient, quorum, quorumTimeout, maxBatchSize, maxQueueSize, offerTimeoutMs,
        RaftGroupCommitter.DEFAULT_MESSAGE_SIZE_MAX, null);
  }

  /**
   * @param messageSizeMax  per-entry size cap matching {@code raft.grpc.message.size.max}. Entries
   *                        larger than this are rejected synchronously instead of being dispatched
   *                        and rejected by the Ratis gRPC client (which corrupts the SlidingWindow).
   * @param onClientClosed  invoked when the underlying Ratis client is detected to be permanently
   *                        CLOSED. Production code wires this to {@code RaftHAServer.refreshRaftClient}
   *                        so a fresh client takes over; tests may pass {@code null}.
   */
  public RaftTransactionBroker(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize, final int maxQueueSize, final int offerTimeoutMs,
      final long messageSizeMax, final Runnable onClientClosed) {
    this(raftClient, quorum, quorumTimeout, maxBatchSize, maxQueueSize, offerTimeoutMs, messageSizeMax,
        RaftGroupCommitter.DEFAULT_MAX_QUEUED_BYTES, onClientClosed);
  }

  /**
   * @param maxQueuedBytes total-bytes backpressure budget for pending (not-yet-dispatched) entries,
   *                       complementing the entry-count bound so heavy ingest backpressures with a
   *                       retryable error instead of exhausting the leader's heap.
   */
  public RaftTransactionBroker(final RaftClient raftClient, final Quorum quorum, final long quorumTimeout,
      final int maxBatchSize, final int maxQueueSize, final int offerTimeoutMs,
      final long messageSizeMax, final long maxQueuedBytes, final Runnable onClientClosed) {
    this.groupCommitter = new RaftGroupCommitter(raftClient, quorum, quorumTimeout, maxBatchSize, maxQueueSize,
        offerTimeoutMs, messageSizeMax, maxQueuedBytes, onClientClosed);
  }

  /**
   * Replicates a transaction (WAL data + bucket deltas) via Raft consensus.
   *
   * @return the Raft log index the entry committed at, or -1 when it is not known
   */
  public long replicateTransaction(final String dbName, final byte[] walData,
      final Map<Integer, Integer> bucketDeltas) {
    return replicateTransaction(dbName, walData, bucketDeltas, -1L);
  }

  /**
   * As {@link #replicateTransaction(String, byte[], Map)}, stating the Raft log index the originator had applied when it
   * prepared the transaction (issue #8686), or a negative value to state none.
   */
  public long replicateTransaction(final String dbName, final byte[] walData,
      final Map<Integer, Integer> bucketDeltas, final long preparedAtIndex) {
    return replicateTransaction(dbName, walData, bucketDeltas, preparedAtIndex, Collections.emptyList());
  }

  /**
   * As {@link #replicateTransaction(String, byte[], Map, long)}, also carrying what the transaction did to the BM25 corpus
   * counters of the full-text indexes it wrote (issue #10018), so every node moves them together.
   */
  public long replicateTransaction(final String dbName, final byte[] walData,
      final Map<Integer, Integer> bucketDeltas, final long preparedAtIndex,
      final List<FullTextCorpusDeltas.CorpusDelta> corpusDeltas) {
    final ByteString entry = RaftLogEntryCodec.encodeTxEntry(dbName, walData, bucketDeltas, preparedAtIndex, corpusDeltas);
    return groupCommitter.submitAndWait(entry);
  }

  /**
   * Replicates schema changes (file additions/removals, schema JSON, embedded WAL entries).
   * <p>
   * Every {@code SCHEMA_ENTRY} - this method, the instalments and the sealed slices - must be submitted by the LEADER, from
   * inside a schema session {@code RaftReplicatedDatabase} has bound to the current Raft term ({@code recordFileChanges} or
   * {@code runWithCompactionReplication}). The leader refuses any other before appending it (issue #9547, see
   * {@code ArcadeStateMachine.staleSchemaProposalRefusal}): one from another node's client, or one of its own outside a
   * session bound to the current term. A new producer that does not fit has to be designed against that rule, not around it.
   */
  public void replicateSchema(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas) {
    replicateSchema(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, Collections.emptyList());
  }

  /**
   * Replicates schema changes, additionally embedding TimeSeries sealed-store blobs (issue #4382)
   * so followers install the rewritten sealed files atomically with the mutable-bucket clear WAL.
   */
  public void replicateSchema(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs) {
    replicateSchema(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs,
        Collections.emptyList());
  }

  /**
   * @param sealedFileChunks the FINAL slice of every sealed store shipped sliced (issue #4416). The earlier slices
   *                         went out ahead of this call through {@link #replicateSealedChunk}; the last one rides
   *                         the publishing entry so that installing the sealed file and applying the
   *                         mutable-bucket clear WAL stay in the same entry, which is what keeps a follower from
   *                         ever observing a cleared mutable bucket beside a stale sealed store.
   */
  public void replicateSchema(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks) {
    replicateSchema(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs,
        sealedFileChunks, null);
  }

  /**
   * @param schemaDelta the schema change as a delta against the document the followers hold (issue #6989), or
   *                    null to carry the whole document in {@code schemaJson}. It publishes, exactly like the
   *                    schema JSON it replaces, so on a split it rides the LAST chunk.
   */
  public void replicateSchema(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks, final SchemaDelta.Payload schemaDelta) {
    replicateSchema(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs,
        sealedFileChunks, schemaDelta, Collections.emptyMap());
  }

  /**
   * @param filesToRename the component files the change renamed, file id to new component name (issue #9762). They
   *                      publish, like the schema they make readable, so on a split they ride the LAST chunk.
   */
  public void replicateSchema(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks, final SchemaDelta.Payload schemaDelta,
      final Map<Integer, String> filesToRename) {
    replicateSchema(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs, sealedFileChunks,
        schemaDelta, filesToRename, null);
  }

  /**
   * @param onEntryCommitted run after each Raft entry the change is sent as has committed, or {@code null}. A change over the
   *                         entry cap is several entries, and a refusal of a later one finds the earlier ones on the followers:
   *                         the caller learns from this whether anything of its change reached the cluster (issue #13437).
   *                         Also run for a chunk that may have committed, when the change is refused because of it.
   */
  public void replicateSchema(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks, final SchemaDelta.Payload schemaDelta,
      final Map<Integer, String> filesToRename, final Runnable onEntryCommitted) {
    final ByteString entry = RaftLogEntryCodec.encodeSchemaEntry(dbName, schemaJson,
        filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs, false, sealedFileChunks, schemaDelta,
        filesToRename);

    final long cap = maxEntrySize();
    if (entry.size() <= cap) {
      submitAndWait(entry, onEntryCommitted);
      return;
    }

    final List<ByteString> chunks = splitSchemaEntry(dbName, schemaJson, filesToAdd, filesToRemove, walEntries,
        bucketDeltas, sealedFileBlobs, sealedFileChunks, cap, entry.size(), false, schemaDelta, filesToRename);
    final int last = chunks.size() - 1;
    for (int i = 0; i < last; i++)
      submitDeliveryChunk(dbName, chunks.get(i), i + 1, chunks.size(), onEntryCommitted);
    submitAndWait(chunks.get(last), onEntryCommitted);
  }

  /**
   * Submits a chunk of a split schema change ahead of the one that publishes it (issue #15890). When its outcome is unknown, or it
   * committed without its ALL quorum, the publishing chunk is not sent, so the CHANGE is known to be unpublished whatever became of
   * the chunk: reported as it is, the failure would read as one of the publishing entry, whose outcome the log still tells, and
   * the caller would wait for an entry that does not exist, or take the change for a committed one. It is a definite refusal
   * instead. The original failure is suppressed and not the cause, because the callers classify a failure by its cause chain.
   */
  private void submitDeliveryChunk(final String dbName, final ByteString chunk, final int position, final int total,
      final Runnable onEntryCommitted) {
    try {
      submitAndWait(chunk, onEntryCommitted);
    } catch (final ReplicationDispatchedTimeoutException | MajorityCommittedAllFailedException e) {
      // It may be on the followers: the change is not one that reached nobody (issue #13437)
      if (onEntryCommitted != null)
        onEntryCommitted.run();
      final QuorumNotReachedException refusal = new QuorumNotReachedException(
          "The schema change of database '" + dbName + "' was not published: entry " + position + " of the " + total
              + " it was split into was not confirmed, and the one that publishes it was not sent (" + e.getMessage() + ")");
      refusal.addSuppressed(e);
      throw refusal;
    }
  }

  private void submitAndWait(final ByteString entry, final Runnable onEntryCommitted) {
    submitEntry(entry);
    if (onEntryCommitted != null)
      onEntryCommitted.run();
  }

  /** Hands one encoded schema entry to the log and waits for its outcome. */
  // @VisibleForTesting
  void submitEntry(final ByteString entry) {
    groupCommitter.submitAndWait(entry);
  }

  /**
   * Ships ONE delivery-only slice of a sealed store that does not fit a single Raft entry (issue #4416).
   * <p>
   * Marked {@code moreChunksFollow} and carrying nothing else - no schema JSON, no file maps, no WAL - so the
   * follower stages the bytes and does nothing that publishes: same ordered-prefix contract as
   * {@link #replicateSchemaInstalment}, applied to a payload that is a file rather than a WAL stream. The slice is
   * sized by the producer against {@code GlobalConfiguration.replicatedSealedChunkBudget}, so it fits by
   * construction; the check below is the guard that says so out loud rather than toppling the leader when the
   * arithmetic and the transport ever disagree (#4743).
   *
   * @throws ReplicatedEntryTooLargeException when the encoded slice still exceeds the entry cap
   */
  public void replicateSealedChunk(final String dbName, final RaftLogEntryCodec.TsSealedChunk chunk) {
    final ByteString entry = RaftLogEntryCodec.encodeSchemaEntry(dbName, "", Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyList(), Collections.emptyList(), Collections.emptyList(), true,
        List.of(chunk));

    final long cap = groupCommitter.maxEntrySize();
    if (entry.size() > cap)
      throw new ReplicatedEntryTooLargeException(String.format(
          """
          Sealed TimeSeries store slice for '%s' of database '%s' at offset %d is %d bytes encoded, above the \
          maximum replicated entry size of %d bytes. Lower arcadedb.ha.tsMaxSealedInlineSize, or raise \
          arcadedb.ha.appendBufferSize - and with it arcadedb.ha.writeBufferSize, which must stay >= \
          appendBufferSize + 8 bytes.""",
          chunk.fileName(), dbName, chunk.offset(), entry.size(), cap));

    groupCommitter.submitAndWait(entry);
  }

  /**
   * Ships ONE intermediate instalment of a schema change that is still being produced (issue #6136).
   * <p>
   * {@link #splitSchemaEntry} splits a payload that has already been built in full; this is the same ordered-prefix
   * contract applied to a payload that is still growing. The producer is
   * {@code RaftReplicatedDatabase.flushSchemaWalBufferIfFull}: an index rebuild inside a {@code recordFileChanges}
   * callback commits once per build batch, and every one of those commits used to sit in leader heap until the
   * callback returned, so peak heap was the whole rebuilt index.
   * <p>
   * The instalment carries the newly created files (so they exist before any page lands in them) and WAL, and
   * NOTHING that publishes: no schema JSON, no {@code filesToRemove}, no sealed blobs. Every chunk it produces is
   * marked {@code moreChunksFollow}, INCLUDING the last one - the session's own final entry is the only thing that
   * publishes, and a follower that reloaded its schema here would do it from a half-delivered state, which #5443
   * showed to be sticky rather than merely wasteful. A leader that dies between instalments therefore leaves its
   * followers holding unreferenced bytes, which is the same state a failure part-way through
   * {@link #splitSchemaEntry} leaves.
   */
  public void replicateSchemaInstalment(final String dbName, final Map<Integer, String> filesToAdd,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas) {
    replicateSchemaInstalment(dbName, filesToAdd, walEntries, bucketDeltas, null);
  }

  /**
   * @param onEntryCommitted run after each Raft entry the instalment is sent as has committed, or {@code null}: see the same
   *                         parameter of {@link #replicateSchema(String, String, Map, Map, List, List, List, List, SchemaDelta.Payload, Map, Runnable)}
   */
  public void replicateSchemaInstalment(final String dbName, final Map<Integer, String> filesToAdd,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas, final Runnable onEntryCommitted) {
    final ByteString entry = RaftLogEntryCodec.encodeSchemaEntry(dbName, "", filesToAdd, Collections.emptyMap(),
        walEntries, bucketDeltas, Collections.emptyList(), true);

    final long cap = groupCommitter.maxEntrySize();
    if (entry.size() <= cap) {
      submitAndWait(entry, onEntryCommitted);
      return;
    }

    // The instalment threshold is a soft one - it is tested BETWEEN buffered commits, so one very large batch can
    // overshoot it - and the cap is hard, so the splitter still has to be reachable from here.
    for (final ByteString chunk : splitSchemaEntry(dbName, "", filesToAdd, Collections.emptyMap(), walEntries,
        bucketDeltas, Collections.emptyList(), cap, entry.size(), true))
      submitAndWait(chunk, onEntryCommitted);
  }

  /**
   * Splits a schema change that does not fit one Raft entry into an ordered sequence of
   * {@code SCHEMA_ENTRY} entries (issue #4743).
   * <p>
   * Splitting is required because the embedded WAL of an index compaction grows with the index: past
   * a few hundred thousand keys the single entry exceeds {@code arcadedb.ha.appendBufferSize}, Ratis
   * throws a {@code StateMachineException} whose {@code leaderShouldStepDown()} is true, and the
   * leader steps down. The caller retries, topples the next leader too, and the cluster churns
   * elections forever without the write ever landing.
   * <p>
   * Ordering makes every prefix of the sequence self-consistent, so a leader failure part-way through
   * leaves no follower in a broken state (it is not atomic, but it is monotonic):
   * <ul>
   *   <li>the FIRST entry carries {@code filesToAdd}, so the files exist before any page lands in
   *       them;</li>
   *   <li>intermediate entries carry WAL only - the follower's schema still describes the
   *       pre-change state, so the partially written new files are simply unreferenced bytes;</li>
   *   <li>the LAST entry carries the remaining WAL plus {@code schemaJson}, {@code filesToRemove} and
   *       the sealed blobs, which is what publishes the change.</li>
   * </ul>
   * Raft applies entries in index order on every node, so followers see exactly that sequence.
   *
   * @return the chunks, in the order they must be submitted
   *
   * @throws ReplicatedEntryTooLargeException when the payload cannot be split small enough
   */
  // @VisibleForTesting
  static List<ByteString> splitSchemaEntry(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs, final long cap, final int singleEntrySize) {
    return splitSchemaEntry(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs,
        cap, singleEntrySize, false);
  }

  /**
   * @param moreAfterLast when true the LAST chunk is marked {@code moreChunksFollow} as well, because these chunks
   *                      are one instalment of a change that is still being produced and nothing here publishes it -
   *                      see {@link #replicateSchemaInstalment}.
   */
  // @VisibleForTesting
  static List<ByteString> splitSchemaEntry(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs, final long cap, final int singleEntrySize,
      final boolean moreAfterLast) {
    return splitSchemaEntry(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas,
        sealedFileBlobs, Collections.emptyList(), cap, singleEntrySize, moreAfterLast);
  }

  /**
   * @param sealedFileChunks the final sealed-store slices (issue #4416). They publish, exactly like the sealed
   *                         blobs and {@code filesToRemove} beside them, so they ride the LAST chunk and are
   *                         measured into its header budget.
   */
  // @VisibleForTesting
  static List<ByteString> splitSchemaEntry(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks, final long cap, final int singleEntrySize,
      final boolean moreAfterLast) {
    return splitSchemaEntry(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas,
        sealedFileBlobs, sealedFileChunks, cap, singleEntrySize, moreAfterLast, null);
  }

  /**
   * @param schemaDelta the delta the change is carried by (issue #6989), or null when the whole document rides
   *                    {@code schemaJson}. It publishes, so it goes on the LAST chunk and is measured into that
   *                    chunk's header budget.
   */
  // @VisibleForTesting
  static List<ByteString> splitSchemaEntry(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks, final long cap, final int singleEntrySize,
      final boolean moreAfterLast, final SchemaDelta.Payload schemaDelta) {
    return splitSchemaEntry(dbName, schemaJson, filesToAdd, filesToRemove, walEntries, bucketDeltas, sealedFileBlobs,
        sealedFileChunks, cap, singleEntrySize, moreAfterLast, schemaDelta, Collections.emptyMap());
  }

  /**
   * @param filesToRename the renamed component files (issue #9762). They make the published schema readable, so they go
   *                      on the LAST chunk with it and are measured into that chunk's header budget.
   */
  // @VisibleForTesting
  static List<ByteString> splitSchemaEntry(final String dbName, final String schemaJson,
      final Map<Integer, String> filesToAdd, final Map<Integer, String> filesToRemove,
      final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas,
      final List<RaftLogEntryCodec.TsSealedBlob> sealedFileBlobs,
      final List<RaftLogEntryCodec.TsSealedChunk> sealedFileChunks, final long cap, final int singleEntrySize,
      final boolean moreAfterLast, final SchemaDelta.Payload schemaDelta, final Map<Integer, String> filesToRename) {

    // Worst-case non-WAL payload: the first entry carries filesToAdd, the last one the schema JSON,
    // filesToRemove, the sealed blobs and the final sealed slices. Measured by encoding both headers with no
    // WAL at all.
    final int firstHeaderSize = RaftLogEntryCodec.encodeSchemaEntry(dbName, "", filesToAdd,
        Collections.emptyMap(), Collections.emptyList(), Collections.emptyList(), Collections.emptyList()).size();
    final int lastHeaderSize = RaftLogEntryCodec.encodeSchemaEntry(dbName, schemaJson, Collections.emptyMap(),
        filesToRemove, Collections.emptyList(), Collections.emptyList(), sealedFileBlobs, moreAfterLast,
        sealedFileChunks, schemaDelta, filesToRename).size();
    final long sharedWalBudget = cap - Math.max(firstHeaderSize, lastHeaderSize);
    // A WAL entry too large to share an entry with the schema document leaves it an entry of its own, the last one. Not with sealed
    // stores to install, which stay with the WAL they were compacted from
    final boolean schemaAlone = walEntries != null && lastHeaderSize <= cap && (sealedFileBlobs == null || sealedFileBlobs.isEmpty())
        && (sealedFileChunks == null || sealedFileChunks.isEmpty()) && !fitEach(walEntries, bucketDeltas, sharedWalBudget);
    final long walBudget = schemaAlone ? cap - firstHeaderSize : sharedWalBudget;

    if (walEntries == null || walEntries.isEmpty() || walBudget <= 0)
      // Nothing splittable: the schema JSON, the file maps or the sealed blobs alone blow the cap.
      throw new ReplicatedEntryTooLargeException(String.format(
          """
          Schema change for database '%s' needs a %d bytes Raft entry, above the maximum replicated entry \
          size of %d bytes, and cannot be split (schema JSON %d bytes, schema delta %d bytes, %d file(s) to \
          add, %d file(s) to remove, %d WAL entry/entries, %d sealed blob(s)). Raise \
          arcadedb.ha.appendBufferSize - and with it arcadedb.ha.writeBufferSize, which must stay >= \
          appendBufferSize + 8 bytes.""",
          dbName, singleEntrySize, cap, schemaJson != null ? schemaJson.length() : 0,
          schemaDelta != null ? schemaDelta.deltaJson().length() : 0,
          filesToAdd != null ? filesToAdd.size() : 0, filesToRemove != null ? filesToRemove.size() : 0,
          walEntries != null ? walEntries.size() : 0,
          (sealedFileBlobs != null ? sealedFileBlobs.size() : 0)
              + (sealedFileChunks != null ? sealedFileChunks.size() : 0)));

    // Group the WAL entries by their RAW size: the codec compresses them, so a group that fits the
    // budget uncompressed always fits it encoded. Each group keeps its index-aligned bucket delta.
    final List<List<byte[]>> walGroups = new ArrayList<>();
    final List<List<Map<Integer, Integer>>> deltaGroups = new ArrayList<>();
    List<byte[]> currentWal = new ArrayList<>();
    List<Map<Integer, Integer>> currentDeltas = new ArrayList<>();
    long currentBytes = 0;
    for (int i = 0; i < walEntries.size(); i++) {
      final byte[] wal = walEntries.get(i);
      final Map<Integer, Integer> delta = bucketDeltas != null && i < bucketDeltas.size()
          ? bucketDeltas.get(i)
          : Collections.emptyMap();
      final long cost = walCost(wal, delta);
      if (!currentWal.isEmpty() && currentBytes + cost > walBudget) {
        walGroups.add(currentWal);
        deltaGroups.add(currentDeltas);
        currentWal = new ArrayList<>();
        currentDeltas = new ArrayList<>();
        currentBytes = 0;
      }
      currentWal.add(wal);
      currentDeltas.add(delta);
      currentBytes += cost;
    }
    walGroups.add(currentWal);
    deltaGroups.add(currentDeltas);
    if (schemaAlone) {
      walGroups.add(Collections.emptyList());
      deltaGroups.add(Collections.emptyList());
    }

    final int groups = walGroups.size();
    LogManager.instance().log(RaftTransactionBroker.class, Level.INFO,
        "Schema change for database '%s' does not fit one Raft entry (%d bytes > %d): shipping it as %d ordered entries",
        dbName, singleEntrySize, cap, groups);

    final List<ByteString> chunks = new ArrayList<>(groups);

    for (int g = 0; g < groups; g++) {
      final boolean first = g == 0;
      final boolean last = g == groups - 1;
      final ByteString chunk = RaftLogEntryCodec.encodeSchemaEntry(dbName,
          last ? schemaJson : "",
          first ? filesToAdd : Collections.emptyMap(),
          last ? filesToRemove : Collections.emptyMap(),
          walGroups.get(g), deltaGroups.get(g),
          last ? sealedFileBlobs : Collections.emptyList(),
          !last || moreAfterLast,
          last ? sealedFileChunks : Collections.emptyList(),
          last ? schemaDelta : null,
          last ? filesToRename : Collections.emptyMap());

      if (chunk.size() > cap)
        // A single WAL entry (or the header plus one WAL entry) still does not fit. Fail loudly rather
        // than dispatching an entry that would topple the leader.
        throw new ReplicatedEntryTooLargeException(String.format(
            """
            Schema change chunk %d/%d for database '%s' is %d bytes, above the maximum replicated entry size \
            of %d bytes, and contains a single indivisible WAL entry. Raise arcadedb.ha.appendBufferSize - and \
            with it arcadedb.ha.writeBufferSize, which must stay >= appendBufferSize + 8 bytes.""",
            g + 1, groups, dbName, chunk.size(), cap));

      chunks.add(chunk);
    }

    return chunks;
  }

  private static boolean fitEach(final List<byte[]> walEntries, final List<Map<Integer, Integer>> bucketDeltas, final long budget) {
    for (int i = 0; i < walEntries.size(); i++)
      if (walCost(walEntries.get(i), bucketDeltas != null && i < bucketDeltas.size() ? bucketDeltas.get(i) : Collections.emptyMap())
          > budget)
        return false;
    return true;
  }

  /** Per-WAL framing in the codec: uncompressed length(4) + compressed length(4) + delta count(4) + 8 bytes per delta pair. */
  private static long walCost(final byte[] wal, final Map<Integer, Integer> bucketDelta) {
    return wal.length + 3L * Integer.BYTES + 2L * Integer.BYTES * bucketDelta.size();
  }

  /**
   * Maximum size of a single replicated Raft entry, for producers that can split their payload.
   */
  long maxEntrySize() {
    return groupCommitter.maxEntrySize();
  }

  /**
   * How much RAW payload a producer should accumulate before shipping it, for the two that build their WAL
   * incrementally: {@code runWithCompactionReplication}, which chunks a compacted file as it serializes it, and
   * {@code flushSchemaWalBufferIfFull}, which ships a schema session's buffered WAL in instalments (#6136).
   * <p>
   * Half the entry cap, so a chunk still fits after the per-WAL framing and the header the codec adds, with the
   * floor keeping it usable when the cap is configured very small in a test. Shared rather than written twice
   * because the two producers must not drift apart if the policy is ever retuned.
   */
  long walChunkBudget() {
    return Math.max(1024L, maxEntrySize() / 2);
  }

  /**
   * Replicates an install-database entry so replicas create or snapshot-sync the database.
   *
   * @return the Raft log index the entry committed at, for a caller that waits for its local apply: the cluster-wide create
   * (issue #11848), whose database is created on this node by that apply
   */
  public long replicateInstallDatabase(final String dbName, final boolean forceSnapshot) {
    return replicateInstallDatabase(dbName, forceSnapshot, -1L);
  }

  /**
   * As {@link #replicateInstallDatabase(String, boolean)}, fenced to the term of the restore hold (issue #10974) when
   * {@code restoreFenceTerm} is not negative, see {@link RaftLogEntryCodec#encodeInstallDatabaseEntry(String, boolean, long)}.
   */
  public long replicateInstallDatabase(final String dbName, final boolean forceSnapshot, final long restoreFenceTerm) {
    final ByteString entry = RaftLogEntryCodec.encodeInstallDatabaseEntry(dbName, forceSnapshot, restoreFenceTerm);
    return groupCommitter.submitAndWait(entry);
  }

  /**
   * Replicates a drop-database entry so replicas remove the database.
   *
   * @return the Raft log index the entry committed at, for {@link RaftReplicatedDatabase#dropInReplicas()} to
   * wait on before returning - see {@link #submitAndWait} on why the caller, not this method, is the one that
   * knows whether waiting for the local apply is required (issue #7641, review of PR #7649).
   */
  public long replicateDropDatabase(final String dbName) {
    return replicateDropDatabase(dbName, -1L);
  }

  /**
   * As {@link #replicateDropDatabase(String)}, fenced to the term of the restore hold (issue #10974) when {@code restoreFenceTerm}
   * is not negative, see {@link RaftLogEntryCodec#encodeDropDatabaseEntry(String, long)}.
   */
  public long replicateDropDatabase(final String dbName, final long restoreFenceTerm) {
    final ByteString entry = RaftLogEntryCodec.encodeDropDatabaseEntry(dbName, restoreFenceTerm);
    return groupCommitter.submitAndWait(entry);
  }

  /**
   * Replicates the settings changed in the {@code configuration.json} of {@code dbName}, as
   * {@code LocalDatabase.pendingConfigurationChanges()} produced them, so every node holds them
   * (issue #9763).
   *
   * @return the Raft log index the entry committed at, for the caller to wait on its local apply
   */
  public long replicateDatabaseConfiguration(final String dbName, final String changesJson) {
    final ByteString entry = RaftLogEntryCodec.encodeDatabaseConfigurationEntry(dbName, changesJson);
    return groupCommitter.submitAndWait(entry);
  }

  /**
   * Replicates the {@code BOOTSTRAP_FINGERPRINT_ENTRY} that names the peer chosen as the
   * bootstrap source for {@code dbName} at first cluster formation. Issue #4147 phase 4.
   */
  public void replicateBootstrapFingerprint(final String dbName, final String fingerprint, final long lastTxId) {
    final ByteString entry = RaftLogEntryCodec.encodeBootstrapFingerprintEntry(dbName, fingerprint, lastTxId);
    groupCommitter.submitAndWait(entry);
  }

  /**
   * Replicates a security users entry so all nodes update their user files.
   *
   * @param expectedFingerprint the fingerprint of the user list the submitter read, or null to install
   *                            unconditionally (a seed). See {@link #wasApplied} (issue #7509)
   *
   * @return false when the entry was refused because the document had changed since it was read
   */
  public boolean replicateSecurityUsers(final String usersJson, final String expectedFingerprint) {
    final ByteString entry = RaftLogEntryCodec.encodeSecurityUsersEntry(usersJson, expectedFingerprint);
    return wasApplied(groupCommitter.submitAndWaitForReply(entry));
  }

  /**
   * Replicates a security-groups entry so all nodes update their group document (issue #7373). See
   * {@link #replicateSecurityUsers} for {@code expectedFingerprint} and the return value.
   */
  public boolean replicateSecurityGroups(final String groupsJson, final String expectedFingerprint) {
    final ByteString entry = RaftLogEntryCodec.encodeSecurityGroupsEntry(groupsJson, expectedFingerprint);
    return wasApplied(groupCommitter.submitAndWaitForReply(entry));
  }

  /**
   * Replicates a security API-tokens entry so all nodes update their token store (issue #7373). See
   * {@link #replicateSecurityUsers} for {@code expectedFingerprint} and the return value.
   */
  public boolean replicateSecurityApiTokens(final String apiTokensJson, final String expectedFingerprint) {
    final ByteString entry = RaftLogEntryCodec.encodeSecurityApiTokensEntry(apiTokensJson, expectedFingerprint);
    return wasApplied(groupCommitter.submitAndWaitForReply(entry));
  }

  /**
   * Reads the leader state machine's answer for a security entry (issue #7509). Anything that is not the
   * explicit "superseded" marker counts as applied: a leader that predates the marker answers "OK", and a reply
   * that carried no message at all is indistinguishable from that, so the conservative reading is the one that
   * preserves the pre-#7509 behaviour rather than one that reports a phantom conflict.
   */
  private static boolean wasApplied(final String applyReply) {
    return !ArcadeStateMachine.SECURITY_ENTRY_SUPERSEDED_REPLY.equals(applyReply);
  }

  /**
   * Stops the underlying group committer, draining pending entries.
   */
  public void stop() {
    groupCommitter.stop();
  }

  /**
   * Transfers undispatched (still-queued) entries from this broker to {@code target} and stops
   * the local flusher. Used by {@code RaftHAServer.refreshRaftClient} so a brief leader hiccup
   * does not surface "Group committer shutting down" errors to in-flight callers; the entries
   * are re-dispatched on the fresh client and the original {@code submitAndWait} callers stay
   * blocked until they replicate successfully (or fail through the normal error path).
   *
   * @return number of entries transferred
   */
  public int transferPendingTo(final RaftTransactionBroker target) {
    return groupCommitter.transferPendingTo(target.groupCommitter);
  }
}
