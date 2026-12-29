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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Qdrant-style context-pair Discovery API. Given a list of {@code (positive, negative)} example
 * pairs, ranks candidates by how consistently each one is closer to the positive than to the
 * negative across every pair. Useful when there's no single query target but a notion of "more
 * like the green side of these comparisons, less like the red side" - e.g. exploratory search
 * steered by relative-preference signals.
 * <p>
 * Scoring (soft-margin variant, higher is better):
 * <pre>
 *   score(c) = Σ over (pos_i, neg_i) pairs of (cos(c, pos_i) - cos(c, neg_i))
 * </pre>
 * A candidate fully on the positive side of every pair gets a score in
 * {@code (0, num_pairs * 2.0]}; one fully on the negative side gets a score in
 * {@code [-num_pairs * 2.0, 0)}.
 * <p>
 * Candidate generation: ArcadeDB does not (yet) have a native HNSW exploratory walk that
 * optimises this metric directly, so the function picks a candidate pool by running
 * {@link SQLFunctionVectorNeighbors} against a seed vector built from the pair differences
 * (sum of {@code pos_i - neg_i}), then re-ranks the pool by the discovery score above. When the
 * differences cancel out, the pool is drawn around the positive examples instead.
 * Over-fetch factor 5x bridges the gap between the seed-vector candidates and the actually-best
 * discovery candidates - increase via the {@code overfetch} option for higher recall on
 * pathological pair distributions.
 * <p>
 * Usage:
 * <pre>
 *   SELECT expand(`vector.discover`('Doc[embedding]',
 *       [[#1:1, #1:9], [#1:2, #1:8]],   -- (positive, negative) pairs
 *       10[, options]))
 * </pre>
 * Options: {@code efSearch} (forwarded to the candidate-generation HNSW search),
 * {@code overfetch} (multiplier on {@code k} for the candidate pool, default 5).
 * Example RIDs are excluded from the result automatically, and do not count against the candidate pool.
 * A candidate whose score is not a number (its vector holds a NaN or an infinite element) is dropped.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionVectorDiscover extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.discover";

  private static final Set<String> OPTIONS = Set.of("efSearch", "overfetch");
  private static final int DEFAULT_OVERFETCH = 5;
  private static final int MAX_OVERFETCH_K = 100_000;

  public SQLFunctionVectorDiscover() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    // An index is not a value a row can lack: a NULL one is the caller's mistake, refused rather than a NullPointerException
    validateNotNull(params[0], NAME + " index name");
    final String indexSpec = params[0].toString();
    final List<Pair> pairs = parsePairs(params[1]);
    if (pairs.isEmpty())
      throw new CommandSQLParsingException(NAME + " requires at least one (positive, negative) pair");

    final int k = parseNeighborCount(params[2]);

    // The options are read and checked before the k = 0 answer, so an invalid one is refused whatever k is (#14489)
    Map<?, ?> rawOpts = null;
    if (params.length == 4 && params[3] != null) {
      if (!(params[3] instanceof Map<?, ?> m))
        throw new CommandSQLParsingException(NAME + " 4th argument must be an options map");
      rawOpts = m;
    }
    final FunctionOptions opts = new FunctionOptions(NAME, rawOpts, OPTIONS);
    // -1 is the internal "unset" sentinel, so an explicit value below 1 is refused rather than read as the default (#14489)
    final int efSearch = readEfSearch(opts, NAME);
    final int overfetchFactor = opts.getInt("overfetch", DEFAULT_OVERFETCH);
    if (overfetchFactor < 1)
      throw new CommandSQLParsingException(NAME + " overfetch must be >= 1, got " + overfetchFactor);
    // Defensive ordering: compute in long so the multiplication cannot overflow even with very
    // large k * overfetch combinations, then guard against the int truncation explicitly. The
    // MAX_OVERFETCH_K cap (100k today) is far below Integer.MAX_VALUE so the (int) cast below is
    // safe today, but the explicit guard keeps the safety argument self-documenting and protects
    // against a future bump of MAX_OVERFETCH_K that crosses the 2^31 boundary.
    final long candidatePoolL = (long) k * overfetchFactor;
    if (candidatePoolL > MAX_OVERFETCH_K)
      throw new CommandSQLParsingException(NAME + " overfetch budget exceeded: k=" + k
          + ", overfetch=" + overfetchFactor + " would request " + candidatePoolL
          + " candidates (cap " + MAX_OVERFETCH_K + ")");
    // Unreachable today (MAX_OVERFETCH_K = 100k is well below Integer.MAX_VALUE) but kept as a
    // self-documenting safety net that catches the only condition under which the cast below
    // could lose precision: a future operator raises MAX_OVERFETCH_K above 2^31. Removing it
    // would require a code-review re-audit at that point.
    if (candidatePoolL > Integer.MAX_VALUE)
      throw new CommandSQLParsingException(NAME + " candidate pool size " + candidatePoolL
          + " exceeds Integer.MAX_VALUE; reduce k or overfetch");
    final int candidatePool = (int) candidatePoolL;
    if (k == 0)
      return new ArrayList<>(0);

    final int bracketStart = indexSpec.indexOf('[');
    if (bracketStart < 0 || !indexSpec.endsWith("]"))
      throw new CommandSQLParsingException(NAME + " indexSpec must be in 'Type[property]' form, got: " + indexSpec);
    final String propertyName = indexSpec.substring(bracketStart + 1, indexSpec.length() - 1);

    final BasicDatabase db = context.getDatabase();

    // Pre-fetch every (positive, negative) pair's embeddings. Drop pairs where either side was
    // deleted between selection and this call - dropping a pair just reduces the discovery
    // signal, it does not corrupt the math. If every pair drops, return empty rather than
    // running a degenerate KNN with a zero seed vector.
    final Map<RID, float[]> embeddingCache = new HashMap<>();
    final List<float[][]> resolvedPairs = new ArrayList<>(pairs.size());
    int expectedDim = -1;
    for (final Pair p : pairs) {
      final float[] posVec = loadEmbedding(db, p.positive, propertyName, embeddingCache);
      if (posVec == null) continue;
      final float[] negVec = loadEmbedding(db, p.negative, propertyName, embeddingCache);
      if (negVec == null) continue;
      if (expectedDim == -1) expectedDim = posVec.length;
      if (posVec.length != expectedDim || negVec.length != expectedDim)
        throw new CommandSQLParsingException(NAME + " pair " + p
            + " has embedding dimension(s) " + posVec.length + "/" + negVec.length + ", expected " + expectedDim);
      resolvedPairs.add(new float[][] { posVec, negVec });
    }
    if (resolvedPairs.isEmpty())
      return new ArrayList<>(0);

    // Seed vector: sum of (pos_i - neg_i). Steers the HNSW candidate generation toward the
    // region of the embedding space where pos vectors dominate. Not the optimisation target of
    // discovery scoring (that's the per-pair-margin sum we apply post-fetch), but a reasonable
    // proxy for "where do positive examples cluster".
    // <p>
    // <b>Magnitude.</b> The seed is a sum of differences and does not have a particular norm.
    // For COSINE indexes (the default for sparse + most dense vector deployments) JVector's
    // similarity is invariant to the query vector's magnitude, so the unnormalised seed produces
    // the same candidate ranking as a normalised one. For DOT_PRODUCT and EUCLIDEAN indexes the
    // magnitude does matter, but a "blend pos and neg directions weighted by their per-pair
    // margins" semantic is what we intend - normalising would erase the intentional emphasis on
    // pairs whose positive/negative examples are far apart. We therefore deliberately do NOT
    // normalise the seed; downstream KNN sees the difference vector as-is.
    final float[] seedVector = candidateSeed(resolvedPairs, expectedDim);

    final SQLFunctionVectorNeighbors neighbors = new SQLFunctionVectorNeighbors();
    final LinkedHashMap<String, Object> innerOpts = new LinkedHashMap<>();
    if (efSearch > 0) innerOpts.put("efSearch", efSearch);

    // The examples are dropped from the pool below, so it is widened by their count: they would take its places otherwise, and
    // a small pool came back short or empty although other records exist (issue #14911)
    final Object rawResult = neighbors.execute(self, currentRecord, currentResult,
        new Object[] { indexSpec, seedVector, candidatePool + embeddingCache.size(), innerOpts },
        context);
    if (!(rawResult instanceof List<?> rawList))
      return rawResult;

    // Re-rank the candidate pool by per-pair margin sum. Skip example RIDs.
    // Embedding read: prefer the projected row when the upstream pipeline includes the column
    // (saves one record lookup per candidate), but fall back to {@code db.lookupByRID(...)} when
    // it is absent. Custom selective upstream projections, future optimisations that strip large
    // arrays from result rows, and any non-{@code vector.neighbors} caller can all produce rows
    // without the embedding; the fallback ensures the function still works. Same shape as
    // {@link SQLFunctionVectorMmr}, just with the in-row fast path on top.
    final HashSet<RID> exampleRids = new HashSet<>(embeddingCache.keySet());
    final ArrayList<Scored> rescored = new ArrayList<>(rawList.size());
    for (final Object row : rawList) {
      if (!(row instanceof Map<?, ?> m))
        continue;
      final RID rid = extractRidFromRow(m);
      if (rid == null || exampleRids.contains(rid))
        continue;
      final float[] cVec = readCandidateEmbedding(db, rid, m, propertyName, expectedDim);
      if (cVec == null)
        continue;
      float score = 0.0f;
      for (final float[][] pair : resolvedPairs)
        score += VectorUtils.cosineSimilarity(cVec, pair[0]) - VectorUtils.cosineSimilarity(cVec, pair[1]);
      // Float.compare orders NaN above every number, so a NaN score would rank first. The index refuses such a vector when it is
      // saved, but the transaction's own copy read here can have been changed since that save (issue #15786)
      if (Float.isNaN(score))
        continue;
      rescored.add(new Scored(row, score));
    }
    rescored.sort((a, b) -> Float.compare(b.score(), a.score()));

    final ArrayList<Object> out = new ArrayList<>(Math.min(k, rescored.size()));
    for (int i = 0; i < rescored.size() && out.size() < k; i++) {
      // Override the upstream "distance"/"score" with the discovery score so a downstream
      // {@code vector.fuse} or `ORDER BY score` sees the right signal. Never in place: mutating
      // the caller-supplied map would let one round of discover poison the next (e.g. inside a
      // LET / subquery the same row dict gets reused with the previous round's score still
      // attached). Nor by copying every property of the row: the override reads the upstream
      // row on demand, and keeps the record it carries for a downstream reranker (issue #10170).
      // Only map rows reach this point (the loop above skips the rest)
      out.add(new ScoreOverrideRow(rescored.get(i).row(), "score", rescored.get(i).score()));
    }
    return out;
  }

  public String getSyntax() {
    // {@code indexSpec} must be in {@code Type[property]} form (NOT a bare index name like
    // {@code vector.neighbors} accepts) because the function needs the property name to read
    // example embeddings off the records. Same constraint as {@code vector.recommend}.
    return NAME + "(<Type[property]>, <pairs: list of [pos, neg]>, <k>[, options])";
  }

  /**
   * The query of the candidate search: the sum of {@code pos - neg} over the pairs. Pairs whose differences cancel out (two
   * records carrying the same embedding, mirrored pairs) leave a zero vector, or the rounding residue of one, whose norm a
   * COSINE search refuses to score although every discovery score is still defined. The candidates are then drawn around the
   * positives, or around the first example a COSINE search can score when the positives cancel out too (a record may hold a
   * zero embedding, so not simply the first one). Only when no example can be scored is the seed left as it is, for the index
   * to accept (EUCLIDEAN, DOT_PRODUCT) or to refuse with its own message (COSINE).
   */
  private static float[] candidateSeed(final List<float[][]> pairs, final int dimensions) {
    final float[] differences = new float[dimensions];
    for (final float[][] pair : pairs)
      for (int i = 0; i < dimensions; i++)
        differences[i] += pair[0][i] - pair[1][i];
    if (VectorUtils.hasCosineScorableNorm(differences))
      return differences;

    final float[] positives = new float[dimensions];
    for (final float[][] pair : pairs)
      for (int i = 0; i < dimensions; i++)
        positives[i] += pair[0][i];
    if (VectorUtils.hasCosineScorableNorm(positives))
      return positives;

    for (int side = 0; side < 2; side++)
      for (final float[][] pair : pairs)
        if (VectorUtils.hasCosineScorableNorm(pair[side]))
          return pair[side];
    return differences;
  }

  /**
   * A candidate's property: off the record the row carries, as the transaction sees it now (the row may hold the record as it
   * was before a write of the same transaction, issue #10217; deleted since, null), else off the projected row, else off the
   * record its RID loads. Only a row carrying just a RID pays the load (issue #10170).
   */
  private static Object readCandidateProperty(final BasicDatabase db, final RID rid, final Map<?, ?> row,
      final String propertyName) {
    final Document held = heldRecord(row, rid);
    if (held != null) {
      final Document current = currentState(db, held);
      if (current == null)
        return null;
      // A row that carries its record reads the property off itself (a projection may rename or omit it) and never pays a
      // load, as before #10217; only a record the transaction rewrote since is read directly
      return current == held ? row.get(propertyName) : current.get(propertyName);
    }
    final Object projected = row.get(propertyName);
    if (projected != null)
      return projected;
    final Document loaded = candidateRecord(db, row, rid);
    return loaded != null ? loaded.get(propertyName) : null;
  }

  /**
   * Reads a candidate's embedding for the per-pair margin scoring step, through {@link #readCandidateProperty}: zero IO when the
   * row carries its record or the upstream call projected the property, a {@code db.lookupByRID} otherwise (the realistic case
   * when {@code vector.neighbors} is composed without an explicit projection of the embedding column). Returns {@code null}
   * when the record is gone, the property is missing on disk too, the value cannot be coerced to {@code float[]}, or the
   * dimension does not match the expected width.
   */
  private float[] readCandidateEmbedding(final BasicDatabase db, final RID rid, final Map<?, ?> row,
      final String propertyName, final int expectedDim) {
    final Object raw = readCandidateProperty(db, rid, row, propertyName);
    if (raw == null)
      return null;
    final float[] v;
    try {
      v = toFloatArray(raw);
    } catch (final RuntimeException ignored) {
      return null;
    }
    return v.length == expectedDim ? v : null;
  }

  private float[] loadEmbedding(final BasicDatabase db, final RID rid, final String propertyName,
      final Map<RID, float[]> cache) {
    final float[] cached = cache.get(rid);
    if (cached != null)
      return cached;
    try {
      final Document rec = (Document) db.lookupByRID(rid, true);
      final Object raw = rec.get(propertyName);
      if (raw == null)
        return null;
      final float[] v;
      try {
        v = toFloatArray(raw);
      } catch (final RuntimeException ignored) {
        return null;
      }
      cache.put(rid, v);
      return v;
    } catch (final RecordNotFoundException ignored) {
      return null;
    }
  }

  /** Parses the 2nd argument into a list of (positive, negative) pairs. */
  private List<Pair> parsePairs(final Object raw) {
    if (raw == null)
      throw new CommandSQLParsingException(NAME + " pairs argument is null");
    if (!(raw instanceof Iterable<?> outer))
      throw new CommandSQLParsingException(NAME + " pairs must be a list of 2-element lists, got: "
          + raw.getClass().getSimpleName());
    final ArrayList<Pair> out = new ArrayList<>();
    for (final Object element : outer) {
      out.add(parseOnePair(element));
    }
    return out;
  }

  private Pair parseOnePair(final Object raw) {
    final List<RID> rids = new ArrayList<>(2);
    // List / Iterable covers what the SQL parser produces for {@code [#1:1, #1:2]}; Object[]
    // covers the case where a Java caller hands in a fixed-size array. No reflection needed:
    // primitive RID arrays would not type-check against the {@code asRid(Object)} entry-point
    // anyway, so Object[] is the only array shape we need to admit.
    if (raw instanceof Iterable<?> iter) {
      for (final Object o : iter)
        rids.add(asRid(o));
    } else if (raw instanceof Object[] arr) {
      for (final Object o : arr)
        rids.add(asRid(o));
    } else {
      throw new CommandSQLParsingException(NAME + " each pair must be a 2-element list, got: " + raw);
    }
    if (rids.size() != 2)
      throw new CommandSQLParsingException(NAME + " each pair must have exactly 2 entries (positive, negative), got "
          + rids.size());
    if (rids.get(0).equals(rids.get(1)))
      throw new CommandSQLParsingException(NAME + " positive and negative cannot be the same RID: " + rids.get(0));
    return new Pair(rids.get(0), rids.get(1));
  }

  private static RID asRid(final Object o) {
    if (o == null)
      throw new CommandSQLParsingException(NAME + " null RID inside pair");
    if (o instanceof RID r) return r;
    if (o instanceof Identifiable id) return id.getIdentity();
    if (o instanceof String s) {
      try { return new RID(s); }
      catch (final Exception e) { throw new CommandSQLParsingException(NAME + " bad RID string: " + s); }
    }
    throw new CommandSQLParsingException(NAME + " pair entry must be a RID or RID-string, got: " + o.getClass().getSimpleName());
  }

  private record Pair(RID positive, RID negative) {
    @Override
    public String toString() { return "(" + positive + ", " + negative + ")"; }
  }

  private record Scored(Object row, float score) {}
}
