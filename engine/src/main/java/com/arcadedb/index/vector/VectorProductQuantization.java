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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.FileManager;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.quantization.ImmutablePQVectors;
import io.github.jbellis.jvector.quantization.KMeansPlusPlusClusterer;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.IntStream;

/**
 * The Product Quantization (PQ) of a {@link LSMVectorIndex}: its PQ file, the codes in hand with the codebook and the
 * ordinal map they are laid out by, and the training and encoding of new ones. Moved out of the index unchanged (issue
 * #15592). It reaches the index only through its methods, takes no lock of its own, and logs under the index's name.
 */
final class VectorProductQuantization {
  private static final VectorTypeSupport vts = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  // Product Quantization (PQ) for zero-disk-I/O approximate search
  // PQ file stores codebooks and encoded vectors; pqCodes holds them in memory
  private final    LSMVectorIndexPQFile pqFile;
  /**
   * Set when a PQ file known to describe an earlier graph could not be deleted (issue #9917): the drop before a graph
   * persist failed, or the drop after a failed PQ write did. Cleared once the file is replaced or gone. While it is set
   * the file on disk cannot vouch for the graph next to it, and {@link LSMVectorIndexGraphSideFiles} refuses to archive
   * the pair. Session-local: a restart forgets it, which the SEVERE log line written when it is set already warns about.
   */
  private volatile boolean             persistedPQKnownStale;
  /**
   * The PQ codes in hand, with the codebook that encoded them and the ordinal map they are laid out by (issue #10786).
   * Published as one reference, so a reader never pairs the codes of one build with the codebook or the map of another.
   * A search reads them only through {@link #pqCodesFor(int[])}, with the ordinal map it pinned beside the graph.
   */
  private volatile PQCodes              pqCodes;
  /** How many vectors the last codebook was trained on; -1 until one has been. */
  private volatile int                  lastPqTrainingSampleSize = -1;
  // How many PQ codes the most recent build carried over from the previous one instead of encoding (issue #10847)
  private volatile int                  lastPqReusedCodes        = -1;
  private static final long             PQ_TRAINING_SAMPLE_SEED  = 0x10514L;

  private final LSMVectorIndex index;

  VectorProductQuantization(final LSMVectorIndex index, final String filePath) {
    this.index = index;
    this.pqFile = createPQFileWithFallback(filePath);
  }

  private LSMVectorIndexPQFile createPQFileWithFallback(final String primaryBasePath) {
    // Use the component file path as canonical. If legacy PQ exists at a shorter base name, migrate it once.
    final LSMVectorIndexPQFile pq = new LSMVectorIndexPQFile(primaryBasePath);

    // Derive a legacy base path by stripping the first extension (e.g., drop .4.262144.v0.lsmvecidx) of the FILE NAME: a dot in a
    // directory of the path is not an extension (#15616)
    String legacyBasePath = null;
    final int fileNameStart = Math.max(primaryBasePath.lastIndexOf('/'), primaryBasePath.lastIndexOf(File.separatorChar)) + 1;
    final int dot = primaryBasePath.indexOf('.', fileNameStart);
    if (dot > fileNameStart) {
      legacyBasePath = primaryBasePath.substring(0, dot);
    }

    if (!pq.exists() && legacyBasePath != null) {
      final LSMVectorIndexPQFile legacyPQ = new LSMVectorIndexPQFile(legacyBasePath);
      if (legacyPQ.exists()) {
        if (index.getDatabase().getMode() == ComponentFile.MODE.READ_ONLY)
          return legacyPQ;
        try {
          final var targetParent = pq.getFilePath().getParent();
          if (targetParent != null && !Files.exists(targetParent)) {
            Files.createDirectories(targetParent);
          }
          Files.move(legacyPQ.getFilePath(), pq.getFilePath(), StandardCopyOption.REPLACE_EXISTING);
          LogManager.instance().log(index, Level.INFO,
              "Migrated PQ file from legacy path %s to canonical %s", legacyPQ.getFilePath(), pq.getFilePath());
        } catch (final Exception e) {
          LogManager.instance().log(index, Level.WARNING,
              "Failed to migrate PQ file from legacy path %s to canonical %s: %s", legacyPQ.getFilePath(),
              pq.getFilePath(),
              e.getMessage());
        }
      }
    }

    return pq;
  }

  /**
   * @return where this index keeps its product quantization, or {@code null} when it is not PRODUCT-quantized - the
   * same condition {@code loadPersistedGraphOrDecidePrefix()} uses to decide that a graph without usable PQ data must
   * be rebuilt. For {@link LSMVectorIndexGraphSideFiles}, which has to archive the file with the graph it belongs to.
   */
  Path getProductQuantizationFilePath() {
    final LSMVectorIndexPQFile pq = pqFile;
    return index.getMetadata().quantizationType == VectorQuantizationType.PRODUCT && pq != null ? pq.getFilePath() : null;
  }

  /** @return whether the PQ file on disk is known to describe an earlier graph than the one persisted next to it */
  boolean isPersistedPQKnownStale() {
    return persistedPQKnownStale;
  }

  /** The PQ file of this index: never {@code null} once the index is constructed. */
  LSMVectorIndexPQFile pqFile() {
    return pqFile;
  }

  /**
   * The PQ codes in hand, whatever map they are bound to, in one volatile read: the snapshot a reopen route checks against
   * the graph it publishes. Never for scoring a graph, which is {@link #pqCodesFor(int[])}.
   */
  PQCodes heldCodes() {
    return pqCodes;
  }

  /**
   * Every ordinal keeps its vector, only the id naming it changes: codes laid out by the old map are the new one's (issue
   * #10786). For the renumbering of a compaction, under the index write lock.
   */
  void carryCodesOverRenumbering(final int[] oldOrdinalMap, final int[] renumbered) {
    final PQCodes held = pqCodes;
    if (held != null && held.ordinalMap() == oldOrdinalMap)
      pqCodes = held.boundTo(renumbered);
  }

  /**
   * Codes bound to any other map than {@code ordinalMap} name their vectors by ids that were just reissued to other vectors:
   * unbound, so neither a search nor the next build, which carries codes over by vector id (issue #10847), reads them by the
   * new ids. For the renumbering of a compaction, under the index write lock.
   */
  void unbindCodesNotLaidOutBy(final int[] ordinalMap) {
    final PQCodes stale = pqCodes;
    if (stale != null && stale.ordinalMap() != null && stale.ordinalMap() != ordinalMap)
      pqCodes = stale.boundTo(null);
  }

  /**
   * Loads the PQ file into memory with the locations, when there is one. Throws what the load throws: the caller decides
   * what a failure means for the index.
   */
  void loadPersistedCodes() {
    if (pqFile.loadPQ()) {
      final PQVectors loaded = pqFile.getPQVectors();
      // Bound to no map yet: no graph is chosen, and the reopen route that chooses one adopts them only for the
      // graph their recorded fingerprint names (issues #10698, #10786)
      this.pqCodes = loaded != null ?
          new PQCodes(pqFile.getProductQuantization(), loaded, null, pqFile.codebookStatsOf(loaded)) :
          null;
      LogManager.instance().log(index, Level.INFO,
          "PQ data loaded for index %s: %d vectors ready for zero-disk-I/O search",
          index.getName(), loaded != null ? loaded.count() : 0);
    }
  }

  /**
   * Product Quantization can only be trained when the training set holds at least as many vectors as clusters per subspace:
   * JVector's k-means++ rejects a cluster count larger than the number of points. A freshly created index, a test fixture or
   * the first seconds of an ingest therefore cannot train a codebook at all (issue #5417).
   * <p>
   * Instead of clamping K down to the vector count, the index simply runs without PQ while it is that small. Clamping would
   * persist a degenerate codebook (one centroid per vector), lose the FusedPQ inline optimization (which requires exactly 256
   * clusters) and pin the index to that codebook until the next rebuild, all to compress a data set that is trivially small.
   * Running without PQ costs nothing at this size: graph construction uses exact scores and searches fall back to an exact
   * scan. The next rebuild from scratch upgrades the index to full PQ as soon as enough vectors are present.
   *
   * @param vectorCount number of vectors available for training
   *
   * @return true when the training set is large enough to compute the configured codebook
   */
  boolean isPQTrainable(final int vectorCount) {
    return vectorCount >= index.getMetadata().pqClusters;
  }

  /**
   * Trains the PQ codebook of this index on at most {@code pqTrainingLimit} vectors (issue #10514).
   * <p>
   * The sample is a fixed-seed random subset of the ordinals, so the same data always trains on the same vectors, and it
   * never has fewer vectors than there are clusters, which JVector's k-means++ refuses. The codebook itself is NOT a
   * function of the data: JVector seeds k-means++ from {@code ThreadLocalRandom} and runs it in parallel, so two trainings
   * of one sample give different centroids, and an approximate search over near-ties may rank them differently (#11035). JVector caps whatever it is given at
   * {@link ProductQuantization#MAX_PQ_TRAINING_SET_SIZE} on its own, so the effective size is capped at that too and
   * {@link #getLastPqTrainingSampleSize()} reports what the codebook really saw.
   */
  private ProductQuantization trainProductQuantization(final RandomAccessVectorValues vectors, final int pqSubspaces,
      final ForkJoinPool pool) {
    final int total = vectors.size();
    final int sample = Math.min(total, Math.min(Math.max(index.getMetadata().pqTrainingLimit, index.getMetadata().pqClusters),
        ProductQuantization.MAX_PQ_TRAINING_SET_SIZE));
    lastPqTrainingSampleSize = sample;
    final RandomAccessVectorValues training = sample >= total ? vectors : new SampledVectorValues(vectors, sampleOrdinals(total, sample));
    // On the graph-build pool, not on JVector's default executors, so arcadedb.vectorIndex.graphBuildParallelism bounds the
    // CPU of the whole rebuild and nothing of it lands on the common pool (issue #10847)
    return ProductQuantization.compute(training, pqSubspaces, index.getMetadata().pqClusters, index.getMetadata().pqCenterGlobally,
        KMeansPlusPlusClusterer.UNWEIGHTED, pool, pool);
  }

  // How many vectors the reconstruction error of a codebook is measured on: enough for a stable mean, few enough that the
  // measure costs nothing next to the build (issue #10847)
  private static final int PQ_ERROR_SAMPLE_SIZE = 1024;
  // Below this many vectors added since the codebook was trained, their error says nothing yet: the growth factor decides
  private static final int PQ_ERROR_MIN_NEW_VECTORS = 32;
  // One chunk of codes is one byte array: below the array limit, with room to spare
  private static final int PQ_CODES_CHUNK_BYTES = 1 << 30;

  /**
   * The codebook and the codes a build publishes: the codes of {@code vectors}, one per ordinal of {@code ordinalMap}.
   *
   * @param reused how many codes were carried over from the previous build rather than encoded
   */
  record PQEncoding(ProductQuantization quantization, PQVectors codes, LSMVectorIndexPQFile.CodebookStats stats, int reused) {
  }

  /**
   * Encodes {@code vectors} with Product Quantization, keeping the codebook of the previous build while it still fits the
   * data (issue #10847). Every rebuild used to train a new codebook and encode every vector again, also when a few percent
   * of them had changed: at 1M vectors the PQ step alone took 26-37 s of every rebuild.
   * <p>
   * The codebook in hand is kept when it was built with the same configuration, it encoded vectors this build still has
   * (its codes are bound to the ordinal map they were encoded by), and it passes the two tests of
   * {@link GlobalConfiguration#VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR} and
   * {@link GlobalConfiguration#VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO}: the index has not outgrown it, and the vectors added
   * since are not encoded measurably worse than the ones it was trained on. A kept codebook keeps the code of every vector
   * it already encoded: a vector id is never reissued for another vector (an update of a record mints a new id, and the
   * renumbering of a compaction carries the codes over to the new ids), so the same id is the same vector. Only the vectors
   * added since are encoded. Anything else trains a new codebook, as {@code REBUILD INDEX} does by building a new index.
   * <p>
   * Training and encoding run on the graph-build pool.
   *
   * @param ordinalMap the ordinal map {@code vectors} is laid out by, or {@code null} when it is laid out by none: then no
   *                   code can be carried over
   */
  PQEncoding encodeProductQuantization(final RandomAccessVectorValues vectors, final int[] ordinalMap) {
    final ForkJoinPool pool = index.graphBuilder().getOrCreateGraphBuildPool();
    final int pqSubspaces = resolvePQSubspaces();
    final int count = vectors.size();

    final PQCodes held = pqCodes;
    final String keptBecause = reusableCodebookVerdict(held, pqSubspaces, count, ordinalMap);
    if (keptBecause == null) {
      final int[] previousOrdinals = previousOrdinalsOf(held.ordinalMap(), ordinalMap);
      final int[] reused = new int[1];
      final PQVectors codes = encodeVectors(held.quantization(), vectors, previousOrdinals, held.codes(), pool, reused);
      final double ratio = index.getDatabase().getConfiguration().getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO);
      final double error = ratio > 0 ? meanErrorOfNewVectors(held.quantization(), vectors, previousOrdinals) : Double.NaN;
      final double baseline = held.stats().baselineError();
      if (Double.isNaN(error) || error <= Math.max(baseline, Double.MIN_NORMAL) * ratio) {
        lastPqReusedCodes = reused[0];
        LogManager.instance().log(index, Level.INFO,
            "PQ codebook of index %s kept (trained at %d vectors, now %d): %d codes carried over, %d vectors encoded%s",
            index.getName(), held.stats().trainedAtCount(), count, reused[0], count - reused[0],
            Double.isNaN(error) ? "" : String.format(Locale.ENGLISH, ", reconstruction error %.4g against %.4g", error, baseline));
        return new PQEncoding(held.quantization(), codes, held.stats(), reused[0]);
      }
      LogManager.instance().log(index, Level.INFO,
          "PQ codebook of index %s trained again: the vectors added since it was trained are encoded with a reconstruction error of "
              + "%.4g against %.4g, past the ratio %.2f of %s", index.getName(), error, baseline, ratio,
          GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_ERROR_RATIO.getKey());
    } else
      LogManager.instance().log(index, Level.FINE, "PQ codebook of index %s trained: %s", index.getName(), keptBecause);

    final ProductQuantization quantization = trainProductQuantization(vectors, pqSubspaces, pool);
    final PQVectors codes = encodeVectors(quantization, vectors, null, null, pool, new int[1]);
    lastPqReusedCodes = 0;
    final double baseline = meanRelativeError(quantization, vectors, sampleOrdinals(count, Math.min(count, PQ_ERROR_SAMPLE_SIZE)));
    return new PQEncoding(quantization, codes,
        new LSMVectorIndexPQFile.CodebookStats(count, Double.isNaN(baseline) ? 0D : baseline), 0);
  }

  /**
   * {@code null} when the codebook of {@code held} may be kept for a build of {@code count} vectors laid out by
   * {@code ordinalMap}, else why it may not.
   */
  private String reusableCodebookVerdict(final PQCodes held, final int pqSubspaces, final int count, final int[] ordinalMap) {
    if (held == null || held.quantization() == null || held.codes() == null)
      return "no codebook in hand";
    if (held.stats() == null)
      return "the codebook in hand carries no statistics (written by an older build)";
    if (held.ordinalMap() == null || ordinalMap == null || held.ordinalMap().length != held.codes().count()
        || ordinalMap.length != count)
      return "the codes in hand, or the vectors to encode, are not laid out by an ordinal map";
    final ProductQuantization quantization = held.quantization();
    if (quantization.getSubspaceCount() != pqSubspaces || quantization.getClusterCount() != index.getMetadata().pqClusters
        || quantization.getOriginalDimension() != index.getMetadata().dimensions
        || (quantization.getGlobalCentroid() != null) != index.getMetadata().pqCenterGlobally)
      return "the PQ configuration changed";
    final float growth = index.getDatabase().getConfiguration().getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR);
    if (growth <= 0)
      return GlobalConfiguration.VECTOR_INDEX_PQ_RETRAIN_GROWTH_FACTOR.getKey() + " retrains on every rebuild";
    if (count > held.stats().trainedAtCount() * (double) growth)
      return "the index grew from " + held.stats().trainedAtCount() + " to " + count + " vectors, past the factor " + growth;
    if (!isAscending(held.ordinalMap()) || !isAscending(ordinalMap))
      return "an ordinal map is not in vector id order";
    return null;
  }

  /**
   * For each ordinal of {@code current}, the ordinal of {@code previous} holding the same vector id, or -1 when the vector
   * is new. Both maps list vector ids in ascending order (a dead id of a renumbered map is -1, and matches nothing), so one
   * merge pass answers, without a lookup structure.
   */
  static int[] previousOrdinalsOf(final int[] previous, final int[] current) {
    final int[] result = new int[current.length];
    int p = 0;
    for (int i = 0; i < current.length; i++) {
      final int id = current[i];
      while (p < previous.length && previous[p] < id)
        p++;
      result[i] = id >= 0 && p < previous.length && previous[p] == id ? p : -1;
    }
    return result;
  }

  private static boolean isAscending(final int[] map) {
    int last = Integer.MIN_VALUE;
    for (final int id : map) {
      // A dead entry of a renumbered map (-1) is skipped: it sorts nowhere and matches nothing
      if (id < 0)
        continue;
      if (id <= last)
        return false;
      last = id;
    }
    return true;
  }

  /**
   * Encodes one code per ordinal of {@code vectors} on {@code pool}, into contiguous chunks rather than one object per code.
   * An ordinal whose {@code previousOrdinals} entry names a code of {@code previousCodes} gets a copy of it; an unreadable
   * vector, or a deleted one, gets the all-zero code that means "no information here" (issue #5558); every other one is
   * encoded. A carried-over all-zero code is encoded again, since it may stand for a vector that could not be read then.
   *
   * @param reused set to the number of codes carried over
   */
  private static PQVectors encodeVectors(final ProductQuantization quantization, final RandomAccessVectorValues vectors,
      final int[] previousOrdinals, final PQVectors previousCodes, final ForkJoinPool pool, final int[] reused) {
    final int count = vectors.size();
    final int codeSize = quantization.compressedVectorSize();
    final int perChunk = Math.max(1, Math.min(count, PQ_CODES_CHUNK_BYTES / codeSize));
    final int chunkCount = (count + perChunk - 1) / perChunk;
    final ByteSequence<?>[] chunks = new ByteSequence<?>[chunkCount];
    for (int c = 0; c < chunkCount; c++)
      chunks[c] = vts.createByteSequence(Math.min(perChunk, count - c * perChunk) * codeSize);

    final Supplier<RandomAccessVectorValues> perThread = vectors.threadLocalSupplier();
    final LongAdder carried = new LongAdder();
    // The parallel stream runs on THIS pool only because it is started from one of its tasks: a stream started anywhere else
    // runs on the common pool, which engine code must not use (see QueryEngineManager). Keep the submit around it.
    // Each ordinal writes only its own codeSize bytes of its chunk, so the threads never touch the same bytes and need no lock
    pool.submit(() -> IntStream.range(0, count).parallel().forEach(ordinal -> {
      final ByteSequence<?> chunk = chunks[ordinal / perChunk];
      final int offset = (ordinal % perChunk) * codeSize;
      final int previous = previousOrdinals != null ? previousOrdinals[ordinal] : -1;
      if (previous >= 0 && copyNonZeroCode(previousCodes.get(previous), chunk, offset, codeSize)) {
        carried.increment();
        return;
      }
      final RandomAccessVectorValues values = perThread.get();
      final VectorFloat<?> vector = values.getVector(ordinal);
      if (vector == null || (values instanceof final ArcadePageVectorValues page && page.isDeletedSentinel(vector)))
        return; // THE CHUNK IS ZEROED: THE ALL-ZERO CODE
      quantization.encodeTo(vector, chunk.slice(offset, codeSize));
    })).join();

    reused[0] = carried.intValue();
    return new ImmutablePQVectors(quantization, chunks, count, perChunk);
  }

  /** Copies {@code code} into {@code chunk} at {@code offset} unless it is the all-zero code, and says whether it did. */
  private static boolean copyNonZeroCode(final ByteSequence<?> code, final ByteSequence<?> chunk, final int offset, final int codeSize) {
    boolean zero = true;
    for (int k = 0; k < codeSize && zero; k++)
      zero = code.get(k) == 0;
    if (zero)
      return false;
    // Element by element: a code read from the codes is a slice, which ByteSequence.copyFrom does not take as a source
    for (int k = 0; k < codeSize; k++)
      chunk.set(offset + k, code.get(k));
    return true;
  }

  /**
   * The mean relative reconstruction error of {@code quantization} on a sample of the vectors that are new since the
   * previous build ({@code previousOrdinals} -1), or {@code NaN} when there are too few of them to say anything.
   */
  private static double meanErrorOfNewVectors(final ProductQuantization quantization, final RandomAccessVectorValues vectors,
      final int[] previousOrdinals) {
    int added = 0;
    for (final int previous : previousOrdinals)
      if (previous < 0)
        added++;
    if (added < PQ_ERROR_MIN_NEW_VECTORS)
      return Double.NaN;

    // Every stride-th new vector, so the sample spans the whole id range rather than its head
    final int sample = Math.min(added, PQ_ERROR_SAMPLE_SIZE);
    final int stride = added / sample;
    final int[] ordinals = new int[sample];
    for (int ordinal = 0, seen = 0, taken = 0; ordinal < previousOrdinals.length && taken < sample; ordinal++)
      if (previousOrdinals[ordinal] < 0 && seen++ % stride == 0)
        ordinals[taken++] = ordinal;
    return meanRelativeError(quantization, vectors, ordinals);
  }

  /**
   * The mean of {@code |v - decode(encode(v))|^2 / |v|^2} over the vectors at {@code ordinals}: relative, so a codebook is
   * judged the same way whatever the magnitude of the vectors. Unreadable, deleted and zero vectors are not counted;
   * {@code NaN} when none is left.
   */
  static double meanRelativeError(final ProductQuantization quantization, final RandomAccessVectorValues vectors, final int[] ordinals) {
    final ArcadePageVectorValues page = vectors instanceof final ArcadePageVectorValues p ? p : null;
    double sum = 0;
    int counted = 0;
    for (final int ordinal : ordinals) {
      final VectorFloat<?> vector = vectors.getVector(ordinal);
      if (vector == null || (page != null && page.isDeletedSentinel(vector)))
        continue;
      final double norm = VectorUtil.dotProduct(vector, vector);
      if (!(norm > 0))
        continue;
      sum += quantization.reconstructionError(vector) / norm;
      counted++;
    }
    return counted > 0 ? sum / counted : Double.NaN;
  }

  /**
   * @return {@code sample} distinct ordinals out of {@code [0, total)}, ascending, the same ones for the same arguments. Floyd's algorithm: O(sample)
   *         memory however large {@code total} is, where shuffling an array of all ordinals costs 4 bytes per vector of the index to train on a few
   *         thousand of them. Membership is tested in a primitive open-addressing table, so no {@code Integer} is allocated per ordinal.
   */
  static int[] sampleOrdinals(final int total, final int sample) {
    final Random random = new Random(PQ_TRAINING_SAMPLE_SEED);
    // A power of two of at least twice the sample, so the load factor stays at or below one half; ordinals are never negative, so -1 marks a free slot
    final int capacity = Integer.highestOneBit(Math.max(sample, 1) * 2 - 1) << 1;
    final int mask = capacity - 1;
    final int[] table = new int[capacity];
    Arrays.fill(table, -1);
    for (int j = total - sample; j < total; j++) {
      int candidate = random.nextInt(j + 1);
      int slot = candidate & mask;
      boolean seen = false;
      while (table[slot] != -1) {
        if (table[slot] == candidate) {
          seen = true;
          break;
        }
        slot = (slot + 1) & mask;
      }
      if (seen) {
        // Floyd: the ordinal drawn was taken already, so j itself, which no earlier round could have drawn, takes its place
        candidate = j;
        slot = candidate & mask;
        while (table[slot] != -1)
          slot = (slot + 1) & mask;
      }
      table[slot] = candidate;
    }
    final int[] ordinals = new int[sample];
    int i = 0;
    for (final int ordinal : table)
      if (ordinal != -1)
        ordinals[i++] = ordinal;
    Arrays.sort(ordinals);
    return ordinals;
  }

  /** The vectors at the given ordinals of another source, numbered from 0. */
  private record SampledVectorValues(RandomAccessVectorValues delegate, int[] ordinals) implements RandomAccessVectorValues {
    @Override
    public int size() {
      return ordinals.length;
    }

    @Override
    public int dimension() {
      return delegate.dimension();
    }

    @Override
    public VectorFloat<?> getVector(final int ordinal) {
      return delegate.getVector(ordinals[ordinal]);
    }

    @Override
    public boolean isValueShared() {
      return delegate.isValueShared();
    }

    @Override
    public RandomAccessVectorValues copy() {
      return new SampledVectorValues(delegate.copy(), ordinals);
    }
  }

  /**
   * @return how many vectors the most recent PQ codebook of this index was trained on, or -1 when none was trained yet
   */
  int getLastPqTrainingSampleSize() {
    return lastPqTrainingSampleSize;
  }

  /**
   * @return how many PQ codes the most recent build of this index carried over from the previous one, 0 when it trained a
   * new codebook, -1 when no PQ was built yet (issue #10847)
   */
  int getLastPqReusedCodes() {
    return lastPqReusedCodes;
  }

  /**
   * PQ codes, the codebook that encoded them, and the ordinal map they are laid out by: the code of ordinal {@code i}
   * encodes the vector of {@code ordinalMap[i]} (issue #10786). {@code ordinalMap} is {@code null} for codes read from the
   * PQ file before a graph was chosen: those are bound to a map only when a reopen route has checked, against the
   * fingerprint the file records, that they were built for the graph it publishes.
   */
  record PQCodes(ProductQuantization quantization, PQVectors codes, int[] ordinalMap, LSMVectorIndexPQFile.CodebookStats stats) {
    PQCodes boundTo(final int[] map) {
      return new PQCodes(quantization, codes, map, stats);
    }
  }

  /**
   * The PQ codes a search may score the ordinals of {@code ordinalMap} with: the ones laid out by that very array, or
   * {@code null} (issue #10786). The only way a search reaches the codes, so pairing a graph with codes built for another
   * one cannot be written by forgetting to ask.
   * <p>
   * Identity, not content and not a count. Every publish of a new map is a new array, and codes are bound to the array
   * they were encoded with ({@link #persistProductQuantization}), adopted for by a reopen route that checked their
   * fingerprint, or carried over by the renumbering of a compaction that keeps every ordinal's vector. A count is what was
   * asked before, and a rebuild that keeps it while reassigning the ordinals (one delete and one insert) passed it, so the
   * new graph was walked through the previous one's codes for as long as the build took to persist its own. Comparing the
   * content would cost O(N) per search and still say nothing about a vector id reissued by a compaction.
   */
  PQCodes pqCodesFor(final int[] ordinalMap) {
    final PQCodes held = pqCodes;
    return held != null && ordinalMap != null && held.ordinalMap() == ordinalMap ? held : null;
  }

  /**
   * The PQ codes in hand whatever map they are bound to, or {@code null}: for the reopen routes that decide whether to
   * adopt them, and for the statistics. Never for scoring a graph, which is {@link #pqCodesFor(int[])}.
   */
  PQVectors heldPQCodes() {
    final PQCodes held = pqCodes;
    return held != null ? held.codes() : null;
  }

  /**
   * Binds the codes in hand to {@code ordinalMap}, the map of the graph a reopen route publishes, in the same write lock
   * as that publish. Only codes the route checked: {@code checked} is the snapshot it compared against the graph, and a
   * swap since then (which would hold codes it did not check) is left alone.
   */
  void adoptPQCodesFor(final PQCodes checked, final int[] ordinalMap) {
    if (checked != null && pqCodes == checked)
      pqCodes = checked.boundTo(ordinalMap);
    else
      LogManager.instance().log(index, Level.FINE,
          "PQ codes of index %s not adopted for the graph a reopen published: %s, so searches stay exact until a build "
              + "publishes codes for its own map (issue #10786)", index.getName(),
          checked == null ? "there were none to check" : "they were replaced while the reopen checked them");
  }

  /**
   * Forget any Product Quantization data currently associated with this index, both in memory and on disk.
   */
  void discardProductQuantization() {
    this.pqCodes = null;
    if (pqFile != null && pqFile.deletePQFile())
      persistedPQKnownStale = false;
  }

  /** As {@link #discardProductQuantization()}, for an index that is being dropped: see {@link LSMVectorIndexPQFile#drop}. */
  void drop(final FileManager fileManager) throws IOException {
    this.pqCodes = null;
    if (pqFile != null)
      pqFile.drop(fileManager);
  }

  /**
   * Whether {@code codes} can be paired with a graph of {@code graphOrdinals} ordinals whose ordinal map has the
   * fingerprint {@code graphFingerprint}: one code per ordinal, recorded as built for that very map (issues #10584,
   * #10698). A count says how many, not which, so codes that record no graph cannot vouch for this one either.
   * <p>
   * Only for a PRODUCT-quantized index: the caller has already established that {@link #pqFile} is not {@code null}.
   *
   * @return {@code null} when they can, otherwise why not, worded to follow "PQ codes of index X"
   */
  String pqCodesMismatch(final PQVectors codes, final int graphOrdinals, final long graphFingerprint) {
    if (codes == null)
      return "are not available";
    if (codes.count() != graphOrdinals)
      return "number %d but the graph has %d ordinals".formatted(codes.count(), graphOrdinals);
    final Long builtFor = pqFile.graphFingerprintOf(codes);
    if (builtFor == null)
      return "record no graph they were built for";
    if (builtFor.longValue() != graphFingerprint)
      return "were built for another graph than the persisted one";
    return null;
  }

  /**
   * Stops searching with the PQ codes in hand because they were not built for the graph being published (issue #10698).
   * Memory only: the file is left for the PQ rebuild that follows to replace, so a rebuild that cannot run does not turn
   * a graph that is reusable into one the next open has to rebuild from scratch for want of a PQ file. Until it is
   * replaced the file describes another graph, which is what {@link #persistedPQKnownStale} says to a backup.
   */
  void dropProductQuantizationCodes() {
    if (pqCodes != null)
      persistedPQKnownStale = true;
    this.pqCodes = null;
    pqFile.clearPQCache();
  }


  /**
   * Drops the PQ file before a graph persist rewrites the pages it was computed for (issue #9917), the way
   * {@link LSMVectorIndexGraphFile#writeGraph} drops the manifest. The PQ is written only AFTER the new graph is
   * certified ({@link #persistProductQuantization}), so without this the file on disk would keep describing the
   * previous graph's ordinals from the moment the pages start changing until the new PQ replaces it - across a crash
   * too. With it, a PQ file on disk was always written for the graph its index has certified since the last persist
   * began, which is what lets a full backup archive the PQ with the graph's pages without trying to order the two by
   * their modification times (see {@link LSMVectorIndexGraphSideFiles}). This session keeps searching with the codes it
   * holds in memory, which are not touched.
   * <p>
   * Not a durability cost: a persist that fails or is killed after this point leaves no certified graph either (the
   * manifest is dropped or marked unusable), so the next open rebuilds graph and PQ together whether or not the old PQ
   * is still there. Before this, a killed persist left the old PQ beside pages it no longer described.
   * <p>
   * Only on the rebuild-and-persist path, which is the one that also writes the PQ. The {@code build()} path re-writes
   * the pages of the graph that same rebuild has just persisted, and its PQ, so the file stays valid for them.
   */
  void dropPersistedProductQuantizationBeforeGraphWrite() {
    final LSMVectorIndexPQFile pq = pqFile;
    if (pq == null || index.getMetadata().quantizationType != VectorQuantizationType.PRODUCT || !pq.exists())
      return;
    if (!pq.deletePQFile()) {
      // NOT A REASON TO FAIL THE PERSIST: the new PQ, written once the graph is certified, replaces the file by a rename
      // whether or not it could be deleted here. Until then the flag keeps a backup from pairing the two
      persistedPQKnownStale = true;
      LogManager.instance().log(index, Level.SEVERE,
          "The PQ file %s of index %s could not be deleted before its graph is rewritten: until the new PQ replaces it, it "
              + "describes the previous graph. Delete it by hand if the next open pairs it with the new one",
          pq.getFilePath(), index.getName());
    }
  }

  /**
   * Writes the codebook and the codes next to the graph they were built for, and publishes them to searches.
   * <p>
   * {@link LSMVectorIndexPQFile#writePQ} never damages the file it replaces, so a failed write leaves the PREVIOUS file
   * on disk (issue #9796). That file describes the previous graph's ordinals, and this runs after the new graph was
   * certified: pairing the two on the next open would score the wrong vectors, or, when the old codes are smaller,
   * leave every query on the exact path with nothing ever rebuilding them (issue #5417). So a failed write drops the
   * old file, which the next open reads as "no PQ data" and answers by rebuilding graph and PQ together. The codes in
   * hand are right for the graph in memory, so they are published either way: a disk failure does not cost this
   * session its approximate search.
   * <p>
   * Both callers run under {@link LSMVectorIndex#graphBuildLock} (the post-load PQ build inside
   * {@link VectorGraphLoader#loadPersistedGraphOrDecidePrefix()}, and the persist at the end of a build), which is what keeps two
   * writers of the same PQ file from racing on its temporary and its rename.
   *
   * @param ordinalMap       the ordinal map the codes were encoded with, which they are published bound to (issue
   *                         #10786), or {@code null} when they are not laid out by one: searches then never use them
   * @param graphFingerprint the fingerprint certified for the ordinal map the codes were built with, or {@code null}
   * @param stats            what the codebook was trained on, which the next build judges it by (issue #10847)
   */
  void persistProductQuantization(final ProductQuantization pq, final PQVectors codes, final int[] ordinalMap,
      final Long graphFingerprint, final LSMVectorIndexPQFile.CodebookStats stats) {
    // One code per ordinal, or the codes are not that map's: anything else is published bound to no map
    final int[] boundTo = ordinalMap != null && ordinalMap.length == codes.count() ? ordinalMap : null;
    if (boundTo == null)
      LogManager.instance().log(index, Level.FINE,
          "PQ codes of index %s (%d) are not one per ordinal of the map they were built with (%d): published bound to no graph, "
              + "so searches stay exact until a build publishes codes for its own map (issue #10786)", index.getName(), codes.count(),
          ordinalMap != null ? ordinalMap.length : -1);
    try {
      // Which graph these codes were built for, written into the file (issue #10584): the fingerprint certified for the
      // very ordinal map the caller encoded them with, handed over by the caller rather than re-read from the manifest
      // on disk, which would only say which graph is persisted NOW. Recorded only with exactly one code per ordinal: any
      // other pairing is not that graph's, and codes without an identity send the reopen down the walk.
      final Long builtFor = graphFingerprint != null && boundTo != null ? graphFingerprint : null;
      pqFile.writePQ(pq, codes, builtFor, stats);
      persistedPQKnownStale = false;
    } catch (final Throwable e) {
      // Throwable, not IndexException: writePQ wraps every Exception in it, but an Error (an OutOfMemoryError while
      // streaming) passes straight through, and the stale file must be gone whichever way the write failed. An Error
      // is not absorbed: it goes on to the build's own handler, which already takes Throwable.
      LogManager.instance().log(index, Level.WARNING,
          "PQ data of index %s could not be persisted (%s): the previous PQ file belongs to the previous graph and is "
              + "dropped, the next open rebuilds the graph and the PQ together. Approximate search stays available "
              + "until then",
          index.getName(), e.getMessage());
      if (pqFile.deletePQFile())
        persistedPQKnownStale = false;
      else {
        persistedPQKnownStale = true;
        LogManager.instance().log(index, Level.SEVERE,
            "The stale PQ file %s of index %s could not be deleted: it describes the previous graph and the next open will "
                + "pair it with the current one. Delete it by hand to force the PQ to be rebuilt",
            pqFile.getFilePath(), index.getName());
      }
      if (e instanceof Error error)
        throw error;
    }
    // Bound to the map they were encoded with: a search pins the map beside the graph, so a graph published since (a
    // later build, or this build's own graph when the codes are a reopen's) is not walked through them (issue #10786)
    this.pqCodes = new PQCodes(pq, codes, boundTo, stats);
  }

  /**
   * Resolve the number of PQ subspaces (M), auto-calculating it when not configured and always making sure it divides the
   * vector dimensions evenly, as required by {@link ProductQuantization}.
   *
   * @return the number of subspaces to use
   */
  private int resolvePQSubspaces() {
    int pqSubspaces = index.getMetadata().pqSubspaces;
    if (pqSubspaces <= 0) {
      // Auto-calculate: dimensions/4, capped at 512 subspaces
      pqSubspaces = Math.min(index.getMetadata().dimensions / 4, 512);
      // Ensure at least 1 subspace and dimensions are divisible
      pqSubspaces = Math.max(1, pqSubspaces);
      // Ensure dimensions are divisible by subspaces
      while (index.getMetadata().dimensions % pqSubspaces != 0 && pqSubspaces > 1)
        pqSubspaces--;
    }

    if (index.getMetadata().dimensions % pqSubspaces != 0) {
      LogManager.instance().log(index, Level.WARNING,
          "PQ subspaces (%d) does not divide dimensions (%d) evenly for index %s. Adjusting...",
          pqSubspaces, index.getMetadata().dimensions, index.getName());

      // Find the largest divisor <= pqSubspaces
      for (int m = pqSubspaces; m >= 1; m--) {
        if (index.getMetadata().dimensions % m == 0) {
          pqSubspaces = m;
          break;
        }
      }
    }

    return pqSubspaces;
  }

  /**
   * Build and persist Product Quantization (PQ) data for zero-disk-I/O search.
   * <p>
   * PQ compresses vectors by dividing them into M subspaces and quantizing each
   * subspace to K clusters. This enables approximate search using only in-memory
   * compressed vectors, achieving microsecond-level latency.
   *
   * @param vectors          The vector values to encode with PQ
   * @param ordinalMap       the ordinal map {@code vectors} is laid out by, which the codes are published bound to (issue
   *                         #10786); {@code null} when they are not laid out by one
   * @param graphFingerprint the fingerprint certified for the ordinal map {@code vectors} is laid out by, recorded with
   *                         the codes (issue #10584); {@code null} records none
   */
  void buildAndPersistPQ(final RandomAccessVectorValues vectors, final int[] ordinalMap, final Long graphFingerprint) {
    try {
      final int vectorCount = vectors.size();
      if (vectorCount == 0) {
        LogManager.instance().log(index, Level.WARNING, "No vectors to build PQ for index: %s", index.getName());
        return;
      }

      if (!isPQTrainable(vectorCount)) {
        // Drop any codebook left over from a previous, larger build: its ordinals no longer match the graph that was
        // just rebuilt, so keeping it would make approximate search score the wrong vectors (issue #5417).
        discardProductQuantization();
        LogManager.instance().log(index, Level.INFO,
            "Skipping PQ build for index %s: %d vectors are fewer than the %d configured PQ clusters. Searches use exact "
                + "scoring until the index grows and is rebuilt (issue #5417)",
            index.getName(), vectorCount, index.getMetadata().pqClusters);
        return;
      }

      LogManager.instance().log(index, Level.INFO,
          "Building Product Quantization for index %s: %d vectors, %d dimensions",
          index.getName(), vectorCount, index.getMetadata().dimensions);

      final long startTime = System.currentTimeMillis();

      LogManager.instance().log(index, Level.INFO,
          "PQ configuration: M=%d subspaces, K=%d clusters, globalCentering=%b",
          resolvePQSubspaces(), index.getMetadata().pqClusters, index.getMetadata().pqCenterGlobally);

      // The same encoding as the early PQ of a graph build: the codebook in hand is kept while it fits, and only the
      // vectors without a code are encoded (issue #10847). The placeholder of an unreadable vector gets the all-zero code,
      // "no information here", never a code carrying the placeholder's own direction (issue #5558).
      final PQEncoding encoding = encodeProductQuantization(vectors, ordinalMap);
      final ProductQuantization pq = encoding.quantization();
      final int pqSubspaces = pq.getSubspaceCount();

      LogManager.instance().log(index, Level.INFO,
          "PQ encoding completed in %d ms (%d vectors, %d encoded, %d codes carried over)",
          System.currentTimeMillis() - startTime, encoding.codes().count(), encoding.codes().count() - encoding.reused(),
          encoding.reused());

      // Persist PQ data to file and cache it in memory for immediate zero-disk-I/O search
      persistProductQuantization(pq, encoding.codes(), ordinalMap, graphFingerprint, encoding.stats());

      final long totalTime = System.currentTimeMillis() - startTime;
      LogManager.instance().log(index, Level.INFO,
          "Product Quantization built and persisted for index %s: %d vectors, %d subspaces, total time %d ms",
          index.getName(), vectorCount, pqSubspaces, totalTime);

    } catch (final Exception e) {
      LogManager.instance().log(index, Level.SEVERE, "Error building PQ for index %s: %s", index.getName(), e.getMessage());
      // Don't throw - PQ is optional, index can still work with exact search
    }
  }

  /**
   * Visible for tests: the graph fingerprint recorded for the PQ codes this index searches with now, or {@code null} when
   * it has none or they record no graph (issue #10698).
   */
  Long pqCodesGraphFingerprintForTest() {
    final LSMVectorIndexPQFile pq = pqFile;
    return pq != null ? pq.graphFingerprintOf(heldPQCodes()) : null;
  }

  /** Visible for tests: the PQ codes in hand with the codebook and the ordinal map they are bound to (issue #10786). */
  PQCodes pqCodesForTest() {
    return pqCodes;
  }

  /** Visible for tests: installs PQ codes as a build or a reopen would publish them (issue #10786). */
  void setPqCodesForTest(final PQCodes codes) {
    this.pqCodes = codes;
  }
}
