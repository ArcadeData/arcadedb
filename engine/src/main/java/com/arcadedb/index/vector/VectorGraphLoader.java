/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.index.vector;

import com.arcadedb.database.Document;
import com.arcadedb.database.IndexMaintenanceReads;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.index.vector.LSMVectorIndex.DeltaVectorEntry;
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.IntHashSet;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.logging.Level;

/**
 * Decides whether the graph of one {@link LSMVectorIndex} on disk can be used: loads it, compares it with the live vectors, and has
 * the index publish it whole or as a prefix of them, or answers that it has to be rebuilt.
 * <p>
 * It reaches the index only through methods. {@code graphBuildLock} is held by the caller, and the index lock is taken only by the
 * methods of the index that publish something or read the delta buffer, so every write to the resident graph stays there and no
 * vector is read under that lock. Its logs go to the index's logger. Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorGraphLoader {
  private final LSMVectorIndex index;

  // Run by the load of a persisted graph between its "nothing was deleted" check and the walk that derives the ordinal map, so a
  // test can commit a re-embed in between (issue #13343)
  private volatile Runnable beforeOrdinalWalkForTest;
  // Run by the same load right after that walk, before the publish, so a test can undo what it did before the walk (issue #13343)
  private volatile Runnable afterOrdinalWalkForTest;

  VectorGraphLoader(final LSMVectorIndex index) {
    this.index = index;
  }

  /**
   * A persisted graph {@link LSMVectorIndex#ensureGraphAvailable()} decided is eligible for reuse as a prefix (issue #6655),
   * carrying exactly what {@link LSMVectorIndex#reuseStalePrefixGraph} needs to act on that decision after the write lock
   * detecting it has been released.
   *
   * @param loadedGraph              the graph loaded from disk, already verified against the manifest
   * @param ordinalToVectorId        the ids the graph's ordinals resolve to, followed by every live vector the
   *                                 graph does not cover. NOT "every live id": since issue #7842 the leading
   *                                 {@code graphSize} entries are what the graph was BUILT over, which may include
   *                                 ids that have since been tombstoned (PR #7844 review)
   * @param graphSize                how many of {@code ordinalToVectorId}'s leading entries the graph covers
   * @param vectorProp               the vector property name, for reading the gap vectors back
   * @param unreachableOrdinals      ordinals of the loaded graph its own build could not link, from the manifest
   *                                 (issue #7190) - never {@code null}
   * @param tombstonedOrdinals       how many of those leading entries answer for a vector that has since been
   *                                 deleted, charged to the rebuild schedule by {@link LSMVectorIndex#reuseStalePrefixGraph}
   * @param graphFingerprint         the fingerprint the manifest certifies for the graph's own ordinals, which is the
   *                                 identity the PQ codes paired with it must record (issue #10698)
   */
  record ReuseCandidate(ImmutableGraphIndex loadedGraph, int[] ordinalToVectorId, int graphSize,
                                 String vectorProp, int[] unreachableOrdinals, int tombstonedOrdinals,
                                 long graphFingerprint) {
  }

  /**
   * A graph read from the pages, ready to be published together with what completes it.
   *
   * @param ordinalToVectorId  the ids the graph's ordinals resolve to
   * @param unreachableOrdinals ordinals its own build could not link (issue #7190)
   * @param unreachableEntries the vectors of those ordinals, to be queued into the delta buffer
   * @param checkedCodes       the PQ codes that were compared with the graph; adopted when {@code pqMismatch} is {@code null}
   * @param pqMismatch         why those codes are not the graph's, or {@code null} when they are or there is no PQ
   */
  record GraphToPublish(ImmutableGraphIndex loadedGraph, int[] ordinalToVectorId, int[] unreachableOrdinals,
                        List<DeltaVectorEntry> unreachableEntries, boolean productQuantized,
                        VectorProductQuantization.PQCodes checkedCodes, String pqMismatch) {
  }

  /** How many entries a prefix publish appended to the delta buffer: the gap, and what the graph leaves unreachable. */
  record QueuedEntries(int gap, int unreachable) {
  }

  /**
   * Outcome of {@link #loadPersistedGraphOrDecidePrefix()}: either the persisted graph was already fully
   * up to date and has been published (nothing more for the caller to do), a stale-but-verified prefix is
   * available for the caller to reuse via {@link LSMVectorIndex#reuseStalePrefixGraph}, or neither and the caller must
   * build from scratch.
   */
  record PersistedGraphCheck(boolean fullyLoaded, ReuseCandidate prefix) {
    private static final PersistedGraphCheck LOADED   = new PersistedGraphCheck(true, null);
    private static final PersistedGraphCheck UNUSABLE = new PersistedGraphCheck(false, null);
  }

  /**
   * The persisted-graph-on-disk decision shared by {@link LSMVectorIndex#ensureGraphAvailable()} and the async-rebuild path
   * (issue #6859): load it, validate it against the live vector set, and either publish it outright (up to
   * date), hand back a {@link ReuseCandidate} for the caller to reuse as a prefix (stale only because more
   * vectors were added - issue #6655), or say neither is possible.
   * <p>
   * Must be called while holding {@link LSMVectorIndex#graphBuildLock} - it publishes {@link LSMVectorIndex#graphIndex} directly in the
   * "up to date" case, and both callers already serialize their own decision under that lock for exactly this
   * reason. Does no I/O beyond the graph load and the live-set validation scan; the prefix reuse's own gap read
   * happens later, unlocked, in {@link LSMVectorIndex#reuseStalePrefixGraph}.
   */
  PersistedGraphCheck loadPersistedGraphOrDecidePrefix() {
    // THE GRAPH IS SHARED BY EVERY READER: ITS VALIDATION READS THE STORED RECORDS, NOT WHAT THE READER THAT TRIGGERED IT MAY SEE
    final boolean previous = SecurityHelper.suspendReadPolicy(index.getDatabase());
    try {
      return IndexMaintenanceReads.call(index.getDatabase(), this::checkPersistedGraph);
    } finally {
      SecurityHelper.restoreReadPolicy(index.getDatabase(), previous);
    }
  }

  private PersistedGraphCheck checkPersistedGraph() {
    // Try to load persisted graph from disk
    // IMPORTANT: If PRODUCT quantization is enabled but there is no PQ data to use, we need to rebuild
    // the graph from scratch so that ordinalToVectorId is consistent between graph and PQ.
    // Loading graph from disk and then building PQ separately causes ordinal mismatch.
    //
    // "No PQ data to use" is asked of hasUsableData(), not exists() (issue #9796): a file that is on disk but cannot be
    // read is no PQ data, and exists() answers it the opposite way from isPQReady(), which sent the open down the route
    // this comment warns against.
    //
    // hasUsableData() only learns that a file is unreadable once a load has been tried, and the PQ is loaded together
    // with the locations (see materializeLocations). ensureGraphAvailable() has done that by the time it gets here, but
    // the async rebuild path has not: so the locations are materialised first, here, rather than assuming the caller did.
    // Only for a PRODUCT-quantized index, and the walk below needs them anyway.
    final boolean productQuantized = index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT
        && index.productQuantization().pqFile() != null;
    if (productQuantized)
      index.vectorIndex();
    final boolean needsGraphRebuildForPQ = productQuantized && !index.productQuantization().pqFile().hasUsableData()
        && !index.isDatabaseReadOnly();
    if (needsGraphRebuildForPQ) {
      LogManager.instance().log(index, Level.INFO,
          """
              PRODUCT quantization enabled but there is no usable PQ file (missing, or present and unreadable) - \
              rebuilding graph from scratch for ordinal consistency: %s""",
          index.getName());
    }

    final LSMVectorIndexGraphFile gf = index.getGraphFile();
    if (gf == null || !gf.hasPersistedGraph() || needsGraphRebuildForPQ)
      return PersistedGraphCheck.UNUSABLE;

    // FIX FOR #3135, NARROWED BY #7842: what a graph ordinal means is not in the graph, and the walk below
    // re-derives it as "the live vector ids, ascending". That derivation is only the array the graph was built
    // with while the live set has not lost a member: tombstone one vector and every ordinal past it slides down
    // by one, so the graph and the array describe different records - which is why #3135 refused such a graph
    // outright. The refusal is an O(N) rebuild for a single tombstone, and it fires on reopen, on the calling
    // search thread, for every index at once (issue #7814).
    //
    // Since #7842 the array is RECORDED next to the graph instead of re-derived, and when that recording is
    // present and still describes these records there is nothing to re-derive and nothing to rebuild: an ordinal
    // whose vector id has been tombstoned is a dead node, and LiveVectorBitsFilter already refuses to return one
    // from a search while the beam keeps walking through it (issue #5558). Only an index whose graph predates the
    // recording - or whose recording no longer matches - still pays the rebuild.
    //
    // The recording is consulted only once something HAS been deleted, and the walk below is left exactly as it
    // was otherwise. That is not caution for its own sake: the walk does not merely rebuild the array, it also
    // re-reads and re-validates every vector, and drops the ones that no longer read back as a vector of the right
    // arity. The recording cannot answer that question, so replacing the walk with it wholesale would trade a
    // check this index has always made for a faster reopen. Deletions are the case where the walk's answer is
    // WRONG rather than merely slower, and that is the case taken here.
    //
    // ISSUE #13343: the generation is read BEFORE the deleted count, and both before the walk below, which runs without the
    // index lock. Compared again under the publish lock, it is what proves that no id left the live set while the walk
    // derived the ordinal map - which the deleted count alone cannot, since a replay that tombstones an id and is undone
    // brings it back to zero.
    final VectorLocationIndex locationsBeforeWalk = index.vectorIndex();
    final long removalGenerationBeforeWalk = locationsBeforeWalk.getRemovalGeneration();
    if (locationsBeforeWalk.getDeletedCount() > 0) {
      final PersistedGraphCheck viaOrdinalMap = reusePersistedGraphDespiteDeletions(gf, false);
      if (viaOrdinalMap != null)
        return viaOrdinalMap;

      final int liveVectors = index.vectorIndex().size();
      LogManager.instance().log(index, Level.INFO,
          """
              Deleted vectors detected in index %s of database %s (%d deleted, %d live) and no usable ordinal map \
              is recorded next to its graph - rebuilding it from scratch over those %d vectors to ensure ordinal \
              consistency (issues #3135, #7842)""",
          index.getName(), index.getDatabase().getName(), index.vectorIndex().getDeletedCount(), liveVectors, liveVectors);
      return PersistedGraphCheck.UNUSABLE;
    }

    // ISSUE #8852: nothing deleted, so the ordinal map recorded next to the graph (issue #7842) is still the array
    // the graph was built with, and the location index can vouch for it without the per-vector document read the
    // walk below performs. That read was the whole cost of the first search after a reopen: O(N) document
    // deserializations on the calling thread (2.8 s at 1M vectors, 17.9 s at 10M). Only an exact cover is taken
    // here - a live set the map does not cover completely (vectors added since, or ones the build dropped as
    // unusable) still goes through the walk, which is the one that knows how to tell those apart. PRODUCT included:
    // with nothing deleted its PQ codes are on the same dense ordinal space as the recorded map.
    final PersistedGraphCheck viaOrdinalMap = reusePersistedGraphDespiteDeletions(gf, true);
    if (viaOrdinalMap != null)
      return viaOrdinalMap;

    final Runnable beforeOrdinalWalk = beforeOrdinalWalkForTest;
    if (beforeOrdinalWalk != null)
      beforeOrdinalWalk.run();

    try {
      final var loadedGraph = gf.loadGraph();

      // Rebuild ordinalToVectorId from vectorIndex
      // IMPORTANT: Must match the validation logic used during graph building
      final String vectorProp =
          index.vectorPropertyName();

      // One read of the location index for the whole walk, both because a per-element accessor call would
      // re-check the materialisation flag on every live vector and because a compaction swaps the instance
      // (issue #5568) - a filter that straddled the swap would mix two generations of offsets.
      final VectorLocationIndex validationLocations = index.vectorIndex();
      final int[] rebuiltOrdinalToVectorId = validationLocations.getAllVectorIds().filter(id -> {
        final long offsetAndFlag = validationLocations.getOffsetAndFlag(id);
        if (offsetAndFlag == VectorLocationIndex.ABSENT) {
          return false;
        }

        // Re-validate vectors to match graph building logic
        // NOTE: PRODUCT quantization does NOT store vectors in pages - must read from documents like NONE
        final boolean hasInlineQuantization = index.getMetadata().quantizationType == VectorQuantizationType.INT8 ||
            index.getMetadata().quantizationType == VectorQuantizationType.BINARY;
        if (hasInlineQuantization) {
          // With INT8/BINARY quantization: verify we can read the quantized vector from pages
          try {
            final float[] vector = index.readVectorFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag),
                VectorLocationIndex.isCompactedOf(offsetAndFlag));
            return vector != null && vector.length == index.getMetadata().dimensions && !index.isUnscorable(vector);
          } catch (final Exception e) {
            return false;
          }
        } else {
          // Without quantization: validate by reading from document.
          try {
            final RID rid = validationLocations.getRid(id);
            if (rid == null)
              return false;
            final Record record = IndexMaintenanceReads.lookupByRID(index.getDatabase(), rid);
            if (record == null)
              return false;
            final Document doc = (Document) record;
            final Object vectorObj = doc.get(vectorProp);
            if (vectorObj == null)
              return false;
            final float[] vector = VectorUtils.toFloatArray(vectorObj, index.getMetadata().encoding);
            return vector.length == index.getMetadata().dimensions && !index.isUnscorable(vector);
          } catch (final Exception e) {
            return false;
          }
        }
      }).sorted().toArray();

      final Runnable afterOrdinalWalk = afterOrdinalWalkForTest;
      if (afterOrdinalWalk != null)
        afterOrdinalWalk.run();

      final int graphSize = loadedGraph != null ? loadedGraph.size() : 0;
      LogManager.instance().log(index, Level.INFO,
          "Loaded graph from disk for index: %s, graphSize=%d, ordinalToVectorIdLength=%d, vectorIndexSize=%d",
          index.getName(), graphSize, rebuiltOrdinalToVectorId.length, validationLocations.size());

      // CRITICAL FIX FOR #3722: a persisted graph with fewer nodes than there are active vectors is stale -
      // vectors were added after it was last built and persisted. On database restart deltaVectors (volatile)
      // are lost and graphState is set to IMMUTABLE, so rebuildGraphBeforeSearch() never triggers and search
      // can only find nodes in the stale graph.
      //
      // ISSUE #6106: that comparison is about how MANY vectors there are, and reusing the graph needs to know
      // WHICH ones. The graph is addressed by ordinal, and ordinal i means a record only through the array
      // rebuilt just above; pair a graph with an array from another generation of the live set and every node
      // answers for a record it was never built from - a wrong-but-plausible result, not a failure. Counts
      // cannot separate the two: since the renumbering compaction of issue #5870 every generation's ids are
      // densely [0, N), so two generations holding different records routinely produce arrays of identical
      // length. The manifest written next to the graph records the correspondence itself, and comparing
      // against it is what makes the reuse safe rather than merely plausible.
      final LSMVectorIndexGraphManifest.Content persistedManifest = gf.getManifest().read();

      final String staleReason;
      if (persistedManifest == null) {
        // No manifest: a graph persisted by a version older than this check, or one whose persist was
        // interrupted before it could write one. Judge it the historical way, by node count, rather than
        // forcing every existing index to rebuild on the first open after an upgrade - but widen the
        // comparison to ANY difference, because a graph larger than the live set lines its ordinals up no
        // better than a smaller one: everything past the end of the rebuilt array is dropped as out of
        // bounds, and everything before it can still address the wrong record.
        staleReason = graphSize != rebuiltOrdinalToVectorId.length ?
            "it has no manifest and holds %d nodes against %d active vectors".formatted(graphSize,
                rebuiltOrdinalToVectorId.length) :
            null;
        if (staleReason == null) {
          // Also counted, not only logged: a WARNING is easy to miss, and "is this index still on the weaker
          // comparison?" is a question an operator should be able to ask the stats rather than the log file.
          index.metrics().incrementUnverifiedGraphReuses();
          LogManager.instance().log(index, Level.WARNING,
              "Vector index %s is reusing a persisted graph that carries no manifest: its %d nodes match the "
                  + "live vector count, but nothing on disk says they describe these records (issue #6106). "
                  + "The next graph persist writes one; REBUILD INDEX forces it now",
              index.getName(), graphSize);
        }
      } else if (persistedManifest.vectorCount() != rebuiltOrdinalToVectorId.length
          || persistedManifest.fingerprint() != LSMVectorIndexGraphManifest.fingerprintOf(
          rebuiltOrdinalToVectorId, validationLocations::getRid)) {
        staleReason = "it was built over %d records the manifest fingerprints as %s, not over the %d now live".formatted(
            persistedManifest.vectorCount(), Long.toHexString(persistedManifest.fingerprint()),
            rebuiltOrdinalToVectorId.length);
      } else if (graphSize != rebuiltOrdinalToVectorId.length) {
        // The manifest agrees with the live set but the pages do not: a truncated or otherwise damaged
        // persist. Nothing here can repair it, so rebuild.
        staleReason = "the pages hold %d nodes while its manifest and the live set both say %d".formatted(
            graphSize, rebuiltOrdinalToVectorId.length);
      } else
        staleReason = null;

      if (staleReason != null) {
        // ISSUE #6655: a graph stale ONLY because more vectors were added since it was built - no deletions
        // (guaranteed by the getDeletedCount() guard above, which sends an index with tombstones down
        // reusePersistedGraphDespiteDeletions instead) and, when a manifest is present, its fingerprint
        // proves the graph's own ordinals [0, graphSize) still resolve to exactly the records they were built
        // from - is not wrong, only behind. That is the identical staleness rebuildGraphBeforeSearch()'s async
        // policy already tolerates mid-session (a graph missing the newest vectors, not one describing the
        // wrong ones), so it is reused immediately instead of paying a synchronous full rebuild on the calling
        // search thread for however large the WHOLE index has become - the reopen-time counterpart of #6067's
        // close-time deferral, reached through the general stale-persisted-graph path rather than only the
        // deferred-close one. A missing manifest cannot support this: the weak node-count comparison above
        // proves nothing about WHICH records a same-sized graph describes, and a prefix of it proves even
        // less. Below the async-rebuild threshold a synchronous rebuild is already cheap, so it is left alone.
        // vectorIndex.size(), not graphIndex.size() as rebuildGraphBeforeSearch()'s analogous check uses:
        // graphIndex is not yet set on this path (that is the whole point - the persisted graph has not been
        // published to it yet), so the only live-vector count available here is the index's, which is also
        // the more conservative of the two whenever they would differ (rebuiltOrdinalToVectorId.length can
        // be smaller after validation filtering, never larger) - "is this worth deferring" errs towards yes.
        final int[] prefix = persistedManifest != null && graphSize == persistedManifest.vectorCount()
            && graphSize < rebuiltOrdinalToVectorId.length && graphSize > 0
            && validationLocations.size() >= LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE
            && persistedManifest.fingerprint() == LSMVectorIndexGraphManifest.fingerprintOf(
            Arrays.copyOf(rebuiltOrdinalToVectorId, graphSize), validationLocations::getRid) ?
            rebuiltOrdinalToVectorId : null;

        if (prefix != null) {
          // Deliberately not done here: reuseStalePrefixGraph() does real I/O for the gap and must run
          // unlocked (see the field javadoc above). Only the decision - not the read - belongs under this
          // lock, same as every other branch in this method.
          return new PersistedGraphCheck(false,
              // Zero by construction: this branch is only reached with no tombstones at all (issue #7842).
              new ReuseCandidate(loadedGraph, prefix, graphSize, vectorProp, persistedManifest.unreachableOrdinals(),
                  0, persistedManifest.fingerprint()));
        }
        LogManager.instance().log(index, Level.INFO,
            "Persisted graph is not usable for index %s: %s - rebuilding from scratch (issues #3722, #6106)",
            index.getName(), staleReason);
        // Don't use the stale graph as IMMUTABLE - fall through to buildGraphFromScratch() below unless the
        // prefix reuse above already queued a deferred reuse
        return PersistedGraphCheck.UNUSABLE;
      }

      // Graph is up to date - publish it under a brief write lock (issue #6713), then finish PQ
      // (if needed) unlocked, mirroring buildGraphFromScratchExclusively's own publish step.
      final int[] unreachableOrdinals = persistedManifest != null ?
          persistedManifest.unreachableOrdinals() : LSMVectorIndex.EMPTY_ORDINALS;

      // Nodes the build that produced this graph could not link are physically in it and unreachable to every beam
      // search, at any efSearch. The session that built it served them from the delta scan; this one has to do the
      // same or they are simply gone while totalVectors still counts them (issue #7190). Read here, BEFORE the
      // publish below and unlocked because it is real I/O, so the graph and the entries that complete it become
      // visible in the same write lock: publishing first and queueing afterwards would leave a window in which a
      // search sees the graph without them, which is the very thing this fix exists to stop. Same order as the
      // stale-prefix path, which reads its gap before publishing for the identical reason.
      final List<DeltaVectorEntry> unreachableEntries = readUnreachableEntries(unreachableOrdinals,
          rebuiltOrdinalToVectorId, rebuiltOrdinalToVectorId.length, vectorProp);

      // ISSUE #10698: the PQ codes were published with the locations, before any graph was chosen, so this is where
      // they are adopted for THIS graph - and they are only if they record it. The exact-cover reopen asks the same
      // question, but its "no" only sends the open here, and without asking again the walk paired that same graph with
      // the very codes the question had refused. The identity is the one the manifest certifies for the array just
      // rebuilt (the comparison above proved them equal), or, for a graph persisted without a manifest, the fingerprint
      // of that array computed here: the same value a manifest would carry for it. That computation is one location
      // lookup per ordinal, O(N), paid only by a PRODUCT index persisted without a manifest, on top of the walk above
      // that already read every vector's document.
      final long graphFingerprint = productQuantized ?
          persistedManifest != null ? persistedManifest.fingerprint() :
              LSMVectorIndexGraphManifest.fingerprintOf(rebuiltOrdinalToVectorId, validationLocations::getRid) : 0L;
      final VectorProductQuantization.PQCodes checkedCodes = index.productQuantization().heldCodes();
      final String pqMismatch = productQuantized ?
          index.productQuantization().pqCodesMismatch(checkedCodes != null ? checkedCodes.codes() : null, rebuiltOrdinalToVectorId.length,
              graphFingerprint) : null;

      final int queuedUnreachable = index.publishGraphAfterWalk(
          new GraphToPublish(loadedGraph, rebuiltOrdinalToVectorId, unreachableOrdinals, unreachableEntries, productQuantized, checkedCodes,
              pqMismatch), validationLocations, locationsBeforeWalk, removalGenerationBeforeWalk, persistedManifest != null);
      if (queuedUnreachable == LSMVectorIndex.NOT_PUBLISHED)
        return PersistedGraphCheck.UNUSABLE;

      if (queuedUnreachable > 0)
        LogManager.instance().log(index, Level.INFO,
            "Queued %d of the %d vector(s) the persisted graph of index %s leaves unreachable into the delta scan, "
                + "which is the only way a search can return them (issue #7190)", queuedUnreachable,
            unreachableOrdinals.length, index.getName());

      // Build PQ when there are no codes for this graph: no PQ data at all (a graph built before PRODUCT quantization
      // was added), or codes that were discarded just above because they were built for another graph (issue #10698)
      if (pqMismatch != null) {
        LogManager.instance().log(index, Level.INFO,
            "PQ codes of index %s %s: building PQ for the persisted graph (issue #10698)", index.getName(), pqMismatch);
        // One read of the array: the codes are laid out by it, and they are recorded as built for the persisted graph
        // only while it is still the very array that graph was validated against above (issue #10584)
        final int[] pqOrdinals = index.ordinalToVectorId();
        index.rebuildProductQuantizationFor(pqOrdinals, vectorProp,
            pqOrdinals == rebuiltOrdinalToVectorId ? Long.valueOf(graphFingerprint) : null);
      }

      return PersistedGraphCheck.LOADED;
    } catch (final Exception e) {
      LogManager.instance()
          .log(index, Level.WARNING, "Failed to load graph for %s, will rebuild: %s", index.getName(), e.getMessage());
      return PersistedGraphCheck.UNUSABLE;
    }
  }

  /**
   * The deletion counterpart of {@link #loadPersistedGraphOrDecidePrefix()}'s recompute walk: decide what to do with
   * a persisted graph some of whose nodes now answer for tombstoned vectors, using the ordinal map recorded next to
   * it instead of re-deriving one from a live set the deletions have shifted (issue #7842).
   * <p>
   * Called from {@link #loadPersistedGraphOrDecidePrefix()} and therefore under {@link LSMVectorIndex#graphBuildLock}, with the
   * same contract: it may publish {@link LSMVectorIndex#graphIndex} itself, or hand back a {@link ReuseCandidate} for the caller
   * to reuse unlocked, and it does no I/O beyond the graph load and the validation walk.
   * <p>
   * Validation is what separates "this graph is behind" from "this graph describes something else", and a vector id
   * alone cannot answer it: a compaction renumbers the whole live set densely from 0 (issue #5870), so an id that
   * survives a crash between the renumbering and the graph persist is live, in range, and means a different record.
   * Every ordinal is therefore checked against the RID recorded with it - live ids must still hold exactly that
   * location, and an id that is neither live nor tombstoned is one this index never issued, which says the id space
   * moved underneath the graph. Either failure gives the graph up to the rebuild, which is what this path replaces
   * rather than weakens.
   * <p>
   * The dead ordinals left behind are charged to {@link LSMVectorIndex#mutationsSinceSerialize} rather than compacted here. That
   * is deliberate: a tombstoned node IS pending work, and counting it as such puts it under every policy the engine
   * already has for pending work - the ratio-scaled threshold, the inactivity timer, the JVM-wide
   * {@code REBUILD_SEMAPHORE} and the heap admission check - instead of under a second, parallel schedule. It is
   * also what keeps a reopened index from silently accumulating tombstones forever: the counter starts each session
   * at what the graph actually owes, not at zero.
   *
   * <b>The validation walk is O(N) on the calling thread, and that is the accepted trade, not an oversight</b> (PR
   * #7844 review). It is one location-index lookup per ordinal - no vector read, no distance computation, no graph
   * construction - against the full rebuild it replaces, which is O(N) beam searches AND serializes on the JVM-wide
   * {@code REBUILD_SEMAPHORE}. Putting the walk itself under admission control would gate the cheap thing on the
   * machinery built for the expensive one; the rebuild path's own gap is issue #7814 and stays there.
   *
   * Also the no-deletions fast path of issue #8852: with {@code exactCoverOnly} it answers only when the map covers
   * the live set exactly and every ordinal is live, which is the common restart, and returns {@code null} for
   * anything else so the caller's own walk decides. A PRODUCT-quantized index takes that fast path as well, because
   * while nothing is deleted the recorded map is exactly the array its PQ codes were built with; it is refused for
   * PRODUCT whenever something was deleted ({@code exactCoverOnly} false), and an index persisted without a map, or
   * whose PQ codes are not one per mapped ordinal, is left to the walk.
   *
   * @param gf             the component holding the persisted graph, already known to have one
   * @param exactCoverOnly refuse (return {@code null}) when live vectors exist that the map does not cover, instead
   *                       of reusing the graph as a prefix
   *
   * @return the decision, or {@code null} when this path cannot make one and the caller should rebuild
   */
  PersistedGraphCheck reusePersistedGraphDespiteDeletions(final LSMVectorIndexGraphFile gf,
      final boolean exactCoverOnly) {
    final boolean productQuantized = index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT;
    if (productQuantized && !exactCoverOnly) {
      // PQ codes are addressed by the same ordinal and are produced, wholesale, by the rebuild this path avoids.
      // Reusing a graph whose ordinal space has holes would pair it with a codebook built over a dense one, so
      // PRODUCT keeps the rebuild until the PQ format learns to carry holes of its own.
      //
      // Logged here rather than left to the caller's fallback line, which would say "no usable ordinal map is
      // recorded" - true but beside the point for an index that would refuse one however good it was, and
      // misleading to whoever is reading these logs to find out why a PQ index keeps rebuilding (PR #7844 review).
      // Only this call says it: the exact-cover call below runs with nothing deleted, and reaching it is not a
      // deletion.
      LogManager.instance().log(index, Level.INFO,
          "Deleted vectors detected in index %s, which uses PRODUCT quantization: its PQ codes are addressed by the "
              + "same ordinals the rebuild reassigns, so the graph is rebuilt from scratch rather than reused "
              + "(issue #7842)", index.getName());
      return null;
    }

    // The exact-cover reuse of a PRODUCT index (no deletions): the recorded map is then the very array the PQ codes
    // were built with, so the pair stays consistent without a rebuild. It needs both halves of that pair in hand -
    // codes loaded, one per mapped ordinal, and recorded as built for the graph the manifest certifies - and
    // otherwise leaves the decision to the caller's walk, which also builds a missing PQ.
    //
    // "codes" is a snapshot taken once, here, before the map is read, and every PQ check below is made against it and
    // against the identity pqFile recorded for that same instance. That is deliberate: a concurrent swap of pqCodes
    // (a rebuild publishing new codes) leaves these checks answering for the old codes, never for a mixture of old and
    // new, and a wrong answer in either direction is safe - the only outcome a stale snapshot can reach is "no reuse"
    // (the count or the identity no longer matches what the manifest and the map say), and the caller's walk decides.
    final VectorProductQuantization.PQCodes checkedCodes = index.productQuantization().heldCodes();
    final PQVectors codes = checkedCodes != null ? checkedCodes.codes() : null;
    if (productQuantized && (index.productQuantization().pqFile() == null || !index.productQuantization().pqFile().isPQReady()
        || codes == null))
      return null;

    final LSMVectorIndexGraphManifest.Content manifest = gf.getManifest().read();
    if (manifest == null || manifest.vectorCount() <= 0)
      // No manifest, or one that refuses these pages outright: nothing here can second-guess that (issue #6106).
      return null;

    final LSMVectorIndexOrdinalMapFile.Content persistedMap = gf.getManifest().readOrdinalMap();
    if (persistedMap == null || persistedMap.size() != manifest.vectorCount())
      // Written by a build older than issue #7842, lost with a backup that did not carry the sidecar, or not the
      // map of the generation the manifest describes.
      return null;

    final VectorLocationIndex locations = index.vectorIndex();
    final int[] mapVectorIds = persistedMap.vectorIds();
    if (productQuantized) {
      if (codes.count() != mapVectorIds.length) {
        // Codes that are not one per ordinal of the map were not built with it (a PQ file of another generation of the
        // graph), and an ordinal without a code would score the wrong vector or none
        LogManager.instance().log(index, Level.INFO,
            "PQ codes of index %s number %d but its persisted graph has %d ordinals: they were not built for it, so the "
                + "ordinal map is not used to reopen it", index.getName(), codes.count(), mapVectorIds.length);
        return null;
      }
      // A count says how many, not which. A rebuild can keep the count and reassign the ordinals, and codes of the
      // old assignment would then be paired with the new graph's vectors without anything failing. The fingerprint of
      // the ordinal -> (vector id, RID) map the codes were built for is recorded with them, and it has to be the one
      // the manifest certifies for this graph. A file written before it was recorded carries none and takes the walk.
      final Long codesBuiltFor = index.productQuantization().pqFile().graphFingerprintOf(codes);
      if (codesBuiltFor == null || codesBuiltFor != manifest.fingerprint()) {
        LogManager.instance().log(index, Level.INFO,
            "PQ codes of index %s %s, so the ordinal map is not used to reopen it", index.getName(),
            codesBuiltFor == null ? "record no graph they were built for" :
                "were built for another graph than the persisted one");
        return null;
      }
    }
    if (exactCoverOnly) {
      // The two sidecars are written as a pair, but they are separate files: a map that is not the one the manifest
      // certifies (a restored or swapped graph, issue #6106) must not vouch for these pages. Recomputing the
      // fingerprint from the map's own words costs no location read and no allocation.
      long fingerprint = LSMVectorIndexGraphManifest.fingerprintSeed(mapVectorIds.length);
      for (int ordinal = 0; ordinal < mapVectorIds.length; ordinal++)
        fingerprint = persistedMap.hasRid(ordinal) ?
            LSMVectorIndexGraphManifest.fingerprintAccumulate(fingerprint, mapVectorIds[ordinal],
                persistedMap.bucketIds()[ordinal], persistedMap.positions()[ordinal]) :
            LSMVectorIndexGraphManifest.fingerprintAccumulate(fingerprint, mapVectorIds[ordinal], null);
      if (fingerprint != manifest.fingerprint())
        return null;
    }
    int liveOrdinals = 0;
    for (int ordinal = 0; ordinal < mapVectorIds.length; ordinal++) {
      final int vectorId = mapVectorIds[ordinal];
      // Ascending is not a nicety: the gap computation below finds the vectors missing from this array with a
      // binary search over it, and reuseStalePrefixGraph()/snapshotOf() read the result the same way.
      if (ordinal > 0 && vectorId <= mapVectorIds[ordinal - 1]) {
        LogManager.instance().log(index, Level.WARNING,
            "Vector graph ordinal map of index %s is not ascending at ordinal %d: rebuilding instead of reusing it",
            index.getName(), ordinal);
        return null;
      }

      if (locations.isLive(vectorId)) {
        if (!persistedMap.hasRid(ordinal)
            || !locations.isLocationOf(vectorId, persistedMap.bucketIds()[ordinal], persistedMap.positions()[ordinal])) {
          LogManager.instance().log(index, Level.INFO,
              "Vector id %d of index %s no longer holds the location its persisted graph was built over - the id "
                  + "space was reissued under that graph (issue #5870), so it is rebuilt from scratch",
              vectorId, index.getName());
          return null;
        }
        ++liveOrdinals;
      } else if (!locations.isDeleted(vectorId)) {
        LogManager.instance().log(index, Level.INFO,
            "Vector id %d of its persisted graph is unknown to index %s - neither live nor tombstoned - so the "
                + "graph is rebuilt from scratch rather than reused",
            vectorId, index.getName());
        return null;
      }
    }

    if (productQuantized && liveOrdinals != mapVectorIds.length) {
      // A vector deleted while this ran, since the caller read the count: the dense PQ ordinal space the exact-cover
      // reuse relies on has a hole after all, so the caller's walk decides, as it did before the map was recorded
      LogManager.instance().log(index, Level.INFO,
          "A vector of index %s was deleted while its persisted graph was being validated: its PQ codes need a dense "
              + "ordinal space, so the ordinal map is not used to reopen it", index.getName());
      return null;
    }

    final ImmutableGraphIndex loadedGraph;
    try {
      loadedGraph = gf.loadGraph();
    } catch (final Exception e) {
      LogManager.instance().log(index, Level.WARNING,
          "Failed to load the persisted graph of index %s alongside its ordinal map, will rebuild: %s", index.getName(),
          e.getMessage());
      return null;
    }
    if (loadedGraph == null || loadedGraph.size() != mapVectorIds.length) {
      LogManager.instance().log(index, Level.INFO,
          "Persisted graph of index %s holds %d nodes while its ordinal map describes %d: rebuilding from scratch",
          index.getName(), loadedGraph != null ? loadedGraph.size() : 0, mapVectorIds.length);
      return null;
    }

    final int deadOrdinals = mapVectorIds.length - liveOrdinals;
    // Live vectors the graph does not cover at all - written after it was persisted. size() is the live count
    // (a tombstoned id keeps no location since issue #5516) and every live id in the map was just counted, so
    // whatever is left over is exactly the gap.
    final int gap = locations.size() - liveOrdinals;
    final String vectorProp = index.vectorPropertyName();

    if (gap > 0 && exactCoverOnly)
      return null;

    if (gap > 0) {
      // Deletions AND later insertions: the stale-prefix reuse of issue #6655, which until now could not be
      // reached at all once anything had been deleted. Below the async-rebuild floor a full rebuild is already
      // cheap, and that is the same line #6655 draws for the no-deletions case.
      if (locations.size() < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE)
        return null;

      final int[] extended = appendVectorsMissingFrom(mapVectorIds, locations, gap);
      if (extended == null)
        return null;

      // The merge's own count, not the estimate that sized it: gap was read off locations.size() before the walk,
      // so a write landing in between makes the two differ, and the one that describes what was actually queued is
      // the one worth logging (PR #7844 review).
      LogManager.instance().log(index, Level.INFO,
          "Reusing the persisted graph of index %s as a prefix although %d of its %d nodes are now tombstoned: %d "
              + "live vectors are not in it yet (issues #6655, #7842)",
          index.getName(), deadOrdinals, mapVectorIds.length, extended.length - mapVectorIds.length);
      return new PersistedGraphCheck(false,
          new ReuseCandidate(loadedGraph, extended, mapVectorIds.length, vectorProp, manifest.unreachableOrdinals(),
              deadOrdinals, manifest.fingerprint()));
    }

    // The graph covers every live vector. Read what its own build left unreachable before publishing, for the same
    // reason the up-to-date branch of loadPersistedGraphOrDecidePrefix() does: the graph and the entries that
    // complete it have to become visible in the same write lock (issue #7190).
    final int[] unreachableOrdinals = manifest.unreachableOrdinals();
    final List<DeltaVectorEntry> unreachableEntries = readUnreachableEntries(unreachableOrdinals, mapVectorIds,
        mapVectorIds.length, vectorProp);

    final int queuedUnreachable = index.publishGraphThroughOrdinalMap(
        new GraphToPublish(loadedGraph, mapVectorIds, unreachableOrdinals, unreachableEntries, productQuantized, checkedCodes, null),
        deadOrdinals);

    if (deadOrdinals == 0 && exactCoverOnly) {
      index.metrics().incrementGraphLoadsFromOrdinalMap();
      LogManager.instance().log(index, Level.FINE,
          "Loaded the persisted graph of index %s through its ordinal map: %d nodes validated against the location "
              + "index, no vector document read (issue #8852)", index.getName(), mapVectorIds.length);
      return PersistedGraphCheck.LOADED;
    }
    if (deadOrdinals > 0)
      index.metrics().incrementGraphReusesWithTombstonedNodes();
    LogManager.instance().log(index, Level.INFO,
        "Reusing the persisted graph of index %s with %d of its %d nodes tombstoned, instead of rebuilding it from "
            + "scratch (issue #7842). Searches skip those nodes already; a rebuild folds them out once the ordinary "
            + "mutation threshold (%d) is crossed%s",
        index.getName(), deadOrdinals, mapVectorIds.length, index.rebuildPolicy().getEffectiveMutationsBeforeRebuild(),
        queuedUnreachable > 0 ?
            ", plus %d vector(s) its build left unreachable and queued into the delta scan".formatted(
                queuedUnreachable) : "");

    return PersistedGraphCheck.LOADED;
  }

  /**
   * The ordinal map, extended with the live vector ids it does not cover, so
   * {@link LSMVectorIndex#reuseStalePrefixGraph(ReuseCandidate)} can read them as its gap.
   * <p>
   * A linear merge rather than a binary search per live id: both sequences are ascending - the map by construction
   * (the validation walk above has just proved it) and {@code getAllVectorIds()} by contract - so the set difference
   * costs O(live + map) instead of O(live log map), and this runs on the search thread that reopened the index with
   * nothing bounding how large either side is (PR #7844 review).
   *
   * @param expectedMissing how many ids the caller already knows are missing, as the initial capacity
   *
   * @return the extended array, or {@code null} when the missing ids are not all past the end of the map - which
   * cannot happen while ids are handed out monotonically, and means the array cannot be used as a prefix if it does
   */
  private int[] appendVectorsMissingFrom(final int[] mapVectorIds, final VectorLocationIndex locations,
      final int expectedMissing) {
    int[] missing = new int[Math.max(16, expectedMissing)];
    int missingCount = 0;
    int mapCursor = 0;
    final PrimitiveIterator.OfInt live = locations.getAllVectorIds().iterator();
    while (live.hasNext()) {
      final int vectorId = live.nextInt();
      // Both cursors only ever advance, which is what makes this one pass over each sequence.
      while (mapCursor < mapVectorIds.length && mapVectorIds[mapCursor] < vectorId)
        ++mapCursor;
      if (mapCursor < mapVectorIds.length && mapVectorIds[mapCursor] == vectorId)
        continue;

      if (missingCount == missing.length)
        missing = Arrays.copyOf(missing, missingCount * 2);
      missing[missingCount++] = vectorId;
    }

    if (missingCount == 0)
      return mapVectorIds;

    if (mapVectorIds.length > 0 && missing[0] <= mapVectorIds[mapVectorIds.length - 1]) {
      LogManager.instance().log(index, Level.INFO,
          "Vector id %d of index %s is live, missing from the persisted graph and below its highest ordinal: the "
              + "graph cannot be reused as a prefix, rebuilding instead",
          missing[0], index.getName());
      return null;
    }

    final int[] extended = new int[mapVectorIds.length + missingCount];
    System.arraycopy(mapVectorIds, 0, extended, 0, mapVectorIds.length);
    System.arraycopy(missing, 0, extended, mapVectorIds.length, missingCount);
    return extended;
  }

  /**
   * The unlocked half of {@link LSMVectorIndex#reuseStalePrefixGraph}: reads what the prefix does not cover, checks the
   * PQ codes against it, has it published and rebuilds the codes when they were not its own. Called under
   * {@link LSMVectorIndex#graphBuildLock}, without {@link LSMVectorIndex#lock}.
   *
   * @return how many vectors of the gap were queued into the delta buffer
   */
  int reusePrefix(final ReuseCandidate candidate) {
    // SHARED GRAPH: THE GAP IS READ FROM THE STORED RECORDS, WHOEVER'S SEARCH TRIGGERED IT
    final boolean previous = SecurityHelper.suspendReadPolicy(index.getDatabase());
    try {
      return IndexMaintenanceReads.call(index.getDatabase(), () -> queueGapAndPublishPrefix(candidate));
    } finally {
      SecurityHelper.restoreReadPolicy(index.getDatabase(), previous);
    }
  }

  private int queueGapAndPublishPrefix(final ReuseCandidate candidate) {
    final ImmutableGraphIndex loadedGraph = candidate.loadedGraph();
    final int[] rebuiltOrdinalToVectorId = candidate.ordinalToVectorId();
    final int graphSize = candidate.graphSize();
    final String vectorProp = candidate.vectorProp();

    // Vector ids the caller's own session already queued into the delta buffer (issue #6772). The ordinary
    // ingest-then-query shape reaches this method with its own writes sitting in deltaVectors AND, because
    // those writes went into the location index too, sitting inside the gap past graphSize - so queuing the
    // gap wholesale would duplicate every one of them in the delta scan and double-count them in
    // mutationsSinceSerialize. Excluded BEFORE the read rather than filtered after it, because skipping the
    // read is most of the point: a session that inserted a million vectors before its first query would
    // otherwise pay a page lookup per vector to fetch back what is already in memory beside it.
    final IntHashSet alreadyQueued = index.queuedDeltaVectorIds();

    // Trimmed to the gap before it is handed anywhere else: snapshotOf() and computeGraphBuildCacheCapacity()
    // both size their work off whatever array they are given, and only ordinals [graphSize, length) are ever
    // read below. Handing them the full live-vector array (as an earlier version of this fix did) made the
    // snapshot and the build reader's cache scale with the WHOLE index - exactly the O(index size) cost this
    // fix exists to avoid - rather than with how much is actually missing from the graph (PR #6712 review).
    // Ascending order is preserved by the filter, which is what snapshotOf() and the ordinal mapping below
    // both assume.
    int gapCount = 0;
    final int[] gapCandidates = new int[rebuiltOrdinalToVectorId.length - graphSize];
    for (int i = graphSize; i < rebuiltOrdinalToVectorId.length; i++) {
      final int vectorId = rebuiltOrdinalToVectorId[i];
      if (!alreadyQueued.contains(vectorId))
        gapCandidates[gapCount++] = vectorId;
    }
    final int[] gapOrdinalToVectorId = gapCount == gapCandidates.length ? gapCandidates :
        Arrays.copyOf(gapCandidates, gapCount);

    // Collected into a local list first, exactly the way buildGraphFromScratchExclusively collects its own
    // unreachable-node re-queue before its publish step: appended into the shared deltaVectors only once this
    // method holds lock.writeLock() below, never while unlocked.
    final List<DeltaVectorEntry> gapEntries = readDeltaEntriesFor(gapOrdinalToVectorId, vectorProp);

    // The graph being reused is a prefix of the live set, so the nodes ITS build could not link are ordinals
    // below graphSize and are covered by neither the gap above nor anything in memory (issue #7190). Read them
    // here, with the gap, so one reopen produces one complete delta buffer.
    final List<DeltaVectorEntry> unreachableEntries = readDeltaEntriesFor(
        unreachableVectorIdsOf(candidate.unreachableOrdinals(), rebuiltOrdinalToVectorId, graphSize, alreadyQueued),
        vectorProp);

    // ISSUE #10698: the PQ codes are adopted for this graph here, the way the up-to-date branch of
    // loadPersistedGraphOrDecidePrefix() adopts them for its own: only if they are one per ordinal of the prefix and
    // record the graph the manifest certifies for it. Otherwise they are dropped in the publish below and rebuilt
    // for the prefix right after it.
    final boolean productQuantized = index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT
        && index.productQuantization().pqFile() != null;
    final VectorProductQuantization.PQCodes checkedCodes = index.productQuantization().heldCodes();
    final String pqMismatch = productQuantized ?
        index.productQuantization().pqCodesMismatch(checkedCodes != null ? checkedCodes.codes() : null, graphSize,
            candidate.graphFingerprint()) : null;
    final int[] graphOrdinalToVectorId = Arrays.copyOf(rebuiltOrdinalToVectorId, graphSize);

    // Publish. The graph is not published for the whole unlocked read above - insert() does not wait on it -
    // so a concurrent write could have landed on this index in the meantime and already appended its own
    // entries to deltaVectors and its own count to mutationsSinceSerialize. Appending to the buffer rather
    // than replacing it, and addAndGet() rather than a plain set(), is what keeps those instead of silently
    // dropping them.
    final QueuedEntries queued = index.publishGraphAsPrefix(
        new GraphToPublish(loadedGraph, graphOrdinalToVectorId, candidate.unreachableOrdinals(), unreachableEntries, productQuantized,
            checkedCodes, pqMismatch), gapEntries, candidate.tombstonedOrdinals());

    index.metrics().incrementStalePrefixGraphReuses();
    if (candidate.tombstonedOrdinals() > 0)
      index.metrics().incrementGraphReusesWithTombstonedNodes();
    LogManager.instance().log(index, Level.INFO,
        "Reusing persisted graph for index %s as a stale prefix: %d of %d live vectors are already in the "
            + "graph, %d queued into the delta buffer pending an async rebuild (issues #6655, #6772)%s",
        index.getName(), graphSize, rebuiltOrdinalToVectorId.length, queued.gap(),
        queued.unreachable() > 0 ?
            ", plus %d its build left unreachable and which the delta scan has to serve (issue #7190)".formatted(
                queued.unreachable()) : "");

    // Still under graphBuildLock, which every writer of the PQ file holds. The gap is served by the delta scan and
    // needs no code: the codes cover exactly the ordinals of the graph just published.
    if (pqMismatch != null) {
      LogManager.instance().log(index, Level.INFO,
          "PQ codes of index %s %s: building PQ for the reused graph prefix (issue #10698)", index.getName(), pqMismatch);
      index.rebuildProductQuantizationFor(graphOrdinalToVectorId, vectorProp, candidate.graphFingerprint());
    }
    return queued.gap();
  }

  /**
   * Reads the vectors behind {@code vectorIdsAscending} and wraps them as delta-buffer entries, skipping anything
   * that cannot be read back as a real vector.
   * <p>
   * Does real per-vector I/O (a page read, or a document lookup for the non-quantized case) and so must be called
   * WITHOUT {@link LSMVectorIndex#lock}'s write lock, exactly like the gap read it was extracted from - holding it here would
   * stall every reader and writer of this index for the duration. The entries are returned rather than appended for
   * the same reason: the append is the only part that needs the lock, and it is
   * {@link VectorDeltaBuffer#appendToDeltaBuffer(List)}'s job.
   *
   * @param vectorIdsAscending vector ids to read, ascending - the order {@link LSMVectorIndex#snapshotOf} assumes
   * @param vectorProp         the vector property name, for the document-read fallback
   *
   * @return the readable entries, in the same order; empty when there was nothing to read
   */
  private List<DeltaVectorEntry> readDeltaEntriesFor(final int[] vectorIdsAscending, final String vectorProp) {
    if (vectorIdsAscending == null || vectorIdsAscending.length == 0)
      return List.of();

    // Sized off the ids actually being read, never off the whole index: snapshotOf() and
    // computeGraphBuildCacheCapacity() both scale their work with whatever array they are handed (PR #6712 review).
    final RandomAccessVectorValues vectors = ArcadePageVectorValues.forGraphBuild(index.getDatabase(),
        index.getMetadata().dimensions, vectorProp,
        LSMVectorIndex.snapshotOf(index.vectorIndex(), vectorIdsAscending), vectorIdsAscending, index,
        index.computeGraphBuildCacheCapacity(vectorIdsAscending.length));

    final List<DeltaVectorEntry> entries = new ArrayList<>(vectorIdsAscending.length);
    for (int ordinal = 0; ordinal < vectorIdsAscending.length; ordinal++) {
      final int vectorId = vectorIdsAscending[ordinal];
      final RID rid = index.vectorIndex().getRid(vectorId);
      if (rid == null)
        continue; // gone since the array above was built; the next mutation or rebuild picks it up
      // getVector() resolves the location through the snapshot and never returns null: an unreadable ordinal comes
      // back as the sentinel, which would pair a genuine RID with a meaningless distance in the delta scan.
      final VectorFloat<?> vector = vectors.getVector(ordinal);
      if (vector == null || (vectors instanceof final ArcadePageVectorValues pageValues
          && pageValues.isDeletedSentinel(vector)))
        continue;
      entries.add(new DeltaVectorEntry(vectorId, rid, vector));
    }
    return entries;
  }

  /**
   * Reads the vectors of a loaded graph's unreachable ordinals, ready to be queued into the delta buffer so this
   * session serves them exactly the way the session that built the graph did (issue #7190).
   * <p>
   * Returned rather than appended, and therefore called BEFORE the caller publishes the graph: appending is the only
   * part that needs {@link LSMVectorIndex#lock}'s write lock, and doing it in the same write lock that publishes the graph is what
   * keeps a search from ever seeing that graph without the entries which complete it.
   * <p>
   * The caller must append these with {@link VectorDeltaBuffer#appendToDeltaBuffer(List)} and touch neither
   * {@code mutationsSinceSerialize} nor {@link LSMVectorIndex#graphState} on their account: those nodes are not pending work. They
   * are already in the graph on disk, a rebuild does not remove them - a Vamana build orphans a fresh set - and
   * treating them as mutations would make an index whose last build orphaned one node rebuild itself on every open,
   * and {@code flush()} rebuild on every close. The identical reasoning, and the identical pair of consequences, is
   * spelled out where {@code buildGraphFromScratchExclusively} makes the same re-queue at the end of a build. The
   * cost of leaving the state alone is that these entries are scanned by every query until some real mutation
   * triggers a rebuild, which is the same cost the building session paid.
   * <p>
   * Called while holding {@link LSMVectorIndex#graphBuildLock} (both call sites do) and NOT
   * {@link LSMVectorIndex#lock}'s write lock, which the per-vector read it performs must not run under.
   *
   * @param unreachableOrdinals ordinals from the graph's manifest, ascending
   * @param ordinalToVectorId   the ordinal &rarr; vector id array those ordinals index into
   * @param graphNodes          how many leading entries of that array the graph covers
   * @param vectorProp          the vector property name, for the document-read fallback
   *
   * @return the entries to append; empty when there is nothing to re-queue
   */
  private List<DeltaVectorEntry> readUnreachableEntries(final int[] unreachableOrdinals,
      final int[] ordinalToVectorId, final int graphNodes, final String vectorProp) {
    if (unreachableOrdinals == null || unreachableOrdinals.length == 0)
      return List.of();

    final IntHashSet alreadyQueued = index.queuedDeltaVectorIds();

    return readDeltaEntriesFor(
        unreachableVectorIdsOf(unreachableOrdinals, ordinalToVectorId, graphNodes, alreadyQueued), vectorProp);
  }

  /**
   * Vector ids of the ordinals a persisted graph's own build could not link (issue #7190), ready for
   * {@link #readDeltaEntriesFor}.
   * <p>
   * An ordinal at or past {@code graphNodes} is dropped rather than trusted: the manifest is verified against the
   * live set before this runs, so it should not happen, but resolving an out-of-range ordinal through that array
   * would pair a delta entry with a record the graph never held.
   *
   * @param unreachableOrdinals ordinals recorded in the manifest, ascending
   * @param ordinalToVectorId   the ordinal &rarr; vector id array the graph's ordinals index into
   * @param graphNodes          how many leading entries of that array the graph covers
   * @param alreadyQueued       vector ids the delta buffer already holds, skipped before any read is paid for
   *
   * @return the ids to read, ascending; empty when there is nothing to re-queue
   */
  private static int[] unreachableVectorIdsOf(final int[] unreachableOrdinals, final int[] ordinalToVectorId,
      final int graphNodes, final IntHashSet alreadyQueued) {
    if (unreachableOrdinals == null || unreachableOrdinals.length == 0)
      return LSMVectorIndex.EMPTY_ORDINALS;

    int count = 0;
    final int[] candidates = new int[unreachableOrdinals.length];
    for (final int ordinal : unreachableOrdinals) {
      if (ordinal < 0 || ordinal >= graphNodes || ordinal >= ordinalToVectorId.length)
        continue;
      final int vectorId = ordinalToVectorId[ordinal];
      // -1: the vector is gone (a map translated by a compaction)
      if (vectorId >= 0 && !alreadyQueued.contains(vectorId))
        candidates[count++] = vectorId;
    }
    return count == candidates.length ? candidates : Arrays.copyOf(candidates, count);
  }

  void setBeforeOrdinalWalkForTest(final Runnable hook) {
    beforeOrdinalWalkForTest = hook;
  }

  void setAfterOrdinalWalkForTest(final Runnable hook) {
    afterOrdinalWalkForTest = hook;
  }
}
