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
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.vector.GroupAdmissionState;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Server-side hybrid retrieval fusion. Combines ranked output from two or more sub-pipelines into a
 * single ranked top-K using one of three strategies:
 * <ul>
 *   <li><b>RRF</b> - Reciprocal Rank Fusion. {@code score = Σ_i weight_i / (k + rank_i)}; rank-only,
 *       does not require per-row scores.</li>
 *   <li><b>DBSF</b> - Distribution-Based Score Fusion (Qdrant 1.11+). Per-source score normalization
 *       to {@code [mean - 3σ, mean + 3σ]}, then weighted sum.</li>
 *   <li><b>LINEAR</b> - Per-source min-max normalization, then weighted sum. Requires per-row scores.</li>
 * </ul>
 * <p>
 * Usage: {@code vector.fuse(source1, source2, ..., sourceN [, options])}
 * <p>
 * Each source is the output of a sub-pipeline that yields ranked rows with at least an {@code @rid}.
 * Recognised sources include {@code vector.neighbors}, {@code vector.sparseNeighbors},
 * {@code SEARCH_INDEX(...)}, and any plain {@code SELECT ... ORDER BY ... LIMIT N}.
 * <p>
 * The optional trailing options map accepts: {@code fusion} ('RRF' | 'DBSF' | 'LINEAR', default
 * 'RRF'), {@code k} (RRF constant, default 60), {@code weights} (per-source list of floats, default
 * 1.0 for all), {@code groupBy} (payload field for post-fusion grouping), {@code groupSize}
 * (max rows per group, default 1), {@code limit} (max rows returned, default unlimited).
 * <p>
 * Score conventions: this function assumes higher = better. Sources whose native score is a
 * distance (e.g. {@code vector.neighbors} returning {@code distance}) should be wrapped in a
 * sub-SELECT that exposes a similarity instead, or use {@code RRF} which is rank-only and
 * indifferent to score direction.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionVectorFuse extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.fuse";

  private static final Set<String> OPTIONS = Set.of(
      "fusion", "k", "weights", "groupBy", "groupSize", "limit");

  private static final long DEFAULT_K = 60L;

  private enum Strategy { RRF, DBSF, LINEAR }

  /**
   * The strategy names this function accepts, derived from the enum above rather than written out.
   * <p>
   * Public because this function is the one place fusion scoring happens, so it is where the vocabulary is
   * decided: {@code HybridSearch} validates a request against it before building the statement, and the OpenAPI
   * document declares it as an enum so a generated client rejects a typo locally instead of discovering it as a
   * 400 (issue #7579). Three copies of a closed value set is three chances for one of them to fall behind.
   */
  public static final List<String> STRATEGIES = Arrays.stream(Strategy.values()).map(Enum::name).toList();

  public SQLFunctionVectorFuse() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return Integer.MAX_VALUE;
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    // Detect the trailing options map.
    int sourceCount = params.length;
    Map<?, ?> rawOpts = null;
    if (params[params.length - 1] instanceof Map<?, ?> m) {
      rawOpts = m;
      sourceCount = params.length - 1;
    }

    if (sourceCount < 2)
      throw new CommandSQLParsingException(NAME + " requires at least 2 sources, got " + sourceCount);

    final FunctionOptions opts = new FunctionOptions(NAME, rawOpts, OPTIONS);
    final Strategy strategy = parseStrategy(opts.getString("fusion", "RRF"));
    final long k = opts.getNonNegativeLong("k", DEFAULT_K);
    final float[] weights = parseWeights(opts.getList("weights"), sourceCount);
    final String groupBy = opts.getString("groupBy", null);
    final int groupSize = opts.getInt("groupSize", 1);
    // Absent (or null) is no cap; 0 is a cap of no row and a negative one is refused, as the count of vector.neighbors is
    final int targetSize = opts.getNonNegativeInt("limit", Integer.MAX_VALUE);

    if (groupSize < 1)
      throw new CommandSQLParsingException(NAME + " groupSize must be >= 1, got " + groupSize);

    // Materialize each source as an ordered list of (rid, score). Score may be NaN when the source
    // does not provide one; that's fine for RRF but rejected later for DBSF/LINEAR.
    // The records the source rows already carry (the output of `vector.neighbors`, a plain SELECT, ...), so the result rows
    // are built on them instead of loading every fused RID again (issue #10170)
    final HashMap<RID, Object> carried = new HashMap<>();
    final List<List<RidScore>> sources = new ArrayList<>(sourceCount);
    for (int i = 0; i < sourceCount; i++)
      sources.add(materializeSource(NAME, params[i], i, carried));

    // Summed exactly, one accumulator per RID, and narrowed to float once: summed term by term (in float, and still in double),
    // the contributions of documents with an analytically equal score (RRF ranks or LINEAR scores that are permutations of each
    // other) came out a few ULPs apart in the order of the sources, and the RID tie-break below never fired (issue #13453)
    final HashMap<RID, ExactSum> fused = new HashMap<>();
    switch (strategy) {
    case RRF -> applyRRF(sources, weights, k, fused);
    case LINEAR -> applyLinear(sources, weights, fused);
    case DBSF -> applyDBSF(sources, weights, fused);
    }

    // A limit of 0 returns here, after every source and score was validated, without ranking and sorting what it would drop
    if (fused.isEmpty() || targetSize == 0)
      return new ArrayList<>(0);

    final ArrayList<RidScore> ranked = new ArrayList<>(fused.size());
    for (final Map.Entry<RID, ExactSum> e : fused.entrySet())
      ranked.add(new RidScore(e.getKey(), (float) e.getValue().sum()));
    // Equal fused scores are common (RRF ranks sum to the same value): break them by RID, not by the iteration order of `fused`, which
    // is whatever RID.hashCode() makes it
    ranked.sort((a, b) -> {
      final int byScore = Float.compare(b.score(), a.score());
      return byScore != 0 ? byScore : a.rid().compareTo(b.rid());
    });

    // Single pass: one record per RID - the one a source row carried, else lookupByRID - applying groupBy and limit on the fly. Doing this
    // in two passes (one to filter by group, one to serialize) would double the record I/O for
    // large result sets.
    //
    // GroupAdmissionState is used with an unbounded group count (Integer.MAX_VALUE) because
    // `vector.fuse`'s `limit` caps total rows, not distinct groups; only the per-group cap
    // applies here. For `vector.neighbors` / `vector.sparseNeighbors`, the same helper takes a
    // finite limit so it doubles as the "we have enough groups" early-exit predicate.
    final GroupAdmissionState groups = groupBy != null
        ? new GroupAdmissionState(Integer.MAX_VALUE, groupSize)
        : null;
    final ArrayList<Object> result = new ArrayList<>(Math.min(targetSize, ranked.size()));
    final BasicDatabase db = context.getDatabase();

    for (final RidScore rs : ranked) {
      if (result.size() >= targetSize)
        break;

      // A carried record is read as the transaction sees it now: a source row may hold it as it was before a write of the same
      // transaction (issue #10217). Only the winners are checked, the losers of the fusion never are. A null current state
      // means the transaction deleted the record: the load below finds nothing and the candidate is skipped
      // A record that is no longer the one a vector search ranked for the row is no candidate either (issue #15392)
      final Document record = candidateRecord(db, carried.get(rs.rid()), rs.rid());
      if (record == null)
        continue;

      if (groupBy != null && !groups.admit(readNestedField(record, groupBy)))
        continue;

      // The row carries the loaded record, so a consumer such as `vector.rerank` reuses it instead of loading it again,
      // and reads the record's properties on demand instead of copying all of them (issue #10129).
      result.add(new ScoredRecordRow(record, "score", rs.score));
    }
    return result;
  }

  private static Strategy parseStrategy(final String raw) {
    final String name = raw == null ? "RRF" : raw.toUpperCase(Locale.ROOT);
    try {
      return Strategy.valueOf(name);
    } catch (final IllegalArgumentException e) {
      throw new CommandSQLParsingException(
          "Unknown fusion strategy '" + raw + "'. Allowed: " + String.join(", ", STRATEGIES));
    }
  }

  private static float[] parseWeights(final List<?> raw, final int count) {
    if (raw == null) {
      final float[] uniform = new float[count];
      Arrays.fill(uniform, 1.0f);
      return uniform;
    }
    if (raw.size() != count)
      throw new CommandSQLParsingException(
          NAME + " weights size " + raw.size() + " does not match source count " + count);
    final float[] out = new float[count];
    for (int i = 0; i < count; i++) {
      final Object o = raw.get(i);
      if (!(o instanceof Number n))
        throw new CommandSQLParsingException(NAME + " weights[" + i + "] must be a number, got: " + o);
      out[i] = n.floatValue();
    }
    return out;
  }

  /**
   * Reads an arbitrary source representation into a flat ordered list of {@link RidScore} rows
   * (each carrying the row's RID and its score, NaN if the source has no numeric score field).
   * Handles both the {@link Map}-shaped output of native vector SQL functions and the {@link Result}
   * shaped output of plain sub-SELECT queries.
   */
  @SuppressWarnings("unchecked")
  private static List<RidScore> materializeSource(final String functionName, final Object src, final int sourceIdx,
      final Map<RID, Object> carried) {
    if (src == null)
      return Collections.emptyList();
    if (!(src instanceof Iterable<?> iter))
      throw new CommandSQLParsingException(
          functionName + " source[" + sourceIdx + "] must be a list of rows, got: " + src.getClass().getSimpleName());

    final ArrayList<RidScore> out = new ArrayList<>();
    if (src instanceof IndexCursor cursor) {
      // `SEARCH_INDEX(...)` passed directly as a source is an index cursor over bare records: the score of each match
      // is the cursor's, not the row's (issue #10129). Without it DBSF and LINEAR refused a full-text leg written so.
      while (cursor.hasNext()) {
        final Identifiable next = cursor.next();
        // Only the RID is kept: a cursor streams its matches, and holding the record of every one of them until the fusion
        // has picked the few it returns would keep the whole match set in memory. The winners are loaded after the fusion
        if (next != null)
          out.add(new RidScore(next.getIdentity(), cursor.getFloatScore()));
      }
      return out;
    }
    for (final Object row : iter) {
      final RID rid = extractRidFromRow(row);
      if (rid == null)
        continue;
      final float score = extractScoreFromRow(row);
      out.add(new RidScore(rid, score));
      rememberCarried(row, rid, carried);
    }
    return out;
  }

  /**
   * Keeps the row that carries the record of {@code rid}, the first one seen when several sources carry it. The row and not its
   * record: the row of a vector search knows whether the record is still the one it ranked (issue #15392). A row that only says
   * its record was replaced gives way to a later one that carries a record, so the answer does not depend on the order of the
   * sources.
   */
  private static void rememberCarried(final Object row, final RID rid, final Map<RID, Object> carried) {
    final Object held = carried.get(rid);
    if (held == null ? carriesRecord(row, rid)
        : (saysItsRecordWasReplaced(held) || !carriesTheRankedRecord(held)) && heldRecord(row, rid) != null)
      carried.put(rid, row);
  }

  /** Adds {@code contribution} to the fused score of {@code rid}, exactly. */
  private static void accumulate(final HashMap<RID, ExactSum> out, final RID rid, final double contribution) {
    out.computeIfAbsent(rid, r -> new ExactSum()).add(contribution);
  }

  private static void applyRRF(final List<List<RidScore>> sources, final float[] weights, final long k,
      final HashMap<RID, ExactSum> out) {
    for (int s = 0; s < sources.size(); s++) {
      final List<RidScore> rows = sources.get(s);
      final double w = weights[s];
      for (int rank = 0; rank < rows.size(); rank++)
        // Position 0 = rank 1 in the RRF formula.
        accumulate(out, rows.get(rank).rid, w / (k + (rank + 1L)));
    }
  }

  private static void applyLinear(final List<List<RidScore>> sources, final float[] weights,
      final HashMap<RID, ExactSum> out) {
    for (int s = 0; s < sources.size(); s++) {
      final List<RidScore> rows = sources.get(s);
      requireScores(rows, "LINEAR", s);
      // Min-max normalize per source.
      float min = Float.POSITIVE_INFINITY;
      float max = Float.NEGATIVE_INFINITY;
      for (final RidScore r : rows) {
        if (r.score() < min) min = r.score();
        if (r.score() > max) max = r.score();
      }
      // In double, as vector.normalizeScores does: max - min of two finite floats can overflow a float (-3e38 .. 3e38),
      // which scored the top row of the source NaN and every other row 0 (#12766)
      final double range = (double) max - min;
      final double w = weights[s];
      for (final RidScore r : rows) {
        final double normalized = range == 0.0 ? 1.0 : ((double) r.score() - min) / range;
        accumulate(out, r.rid(), w * normalized);
      }
    }
  }

  private static void applyDBSF(final List<List<RidScore>> sources, final float[] weights,
      final HashMap<RID, ExactSum> out) {
    for (int s = 0; s < sources.size(); s++) {
      final List<RidScore> rows = sources.get(s);
      requireScores(rows, "DBSF", s);
      // mean and population stddev
      final int n = rows.size();
      double sum = 0.0;
      for (final RidScore r : rows) sum += r.score();
      final double mean = n == 0 ? 0.0 : sum / n;
      double sqSum = 0.0;
      for (final RidScore r : rows) {
        final double d = r.score() - mean;
        sqSum += d * d;
      }
      final double std = n == 0 ? 0.0 : Math.sqrt(sqSum / n);
      // Qdrant DBSF: clip to [mean - 3σ, mean + 3σ], then linear-normalize that band to [0, 1].
      final double lo = mean - 3.0 * std;
      final double hi = mean + 3.0 * std;
      final double band = hi - lo;
      final double w = weights[s];
      for (final RidScore r : rows) {
        final double clipped = Math.max(lo, Math.min(hi, r.score()));
        final double normalized = band == 0.0 ? 1.0 : (clipped - lo) / band;
        accumulate(out, r.rid(), w * normalized);
      }
    }
  }

  private static void requireScores(final List<RidScore> rows, final String strategy, final int sourceIdx) {
    for (final RidScore r : rows)
      if (Float.isNaN(r.score()))
        throw new CommandSQLParsingException(
            NAME + " strategy " + strategy + " requires a numeric score on every row of source[" + sourceIdx + "]");
  }

  @Override
  public String getSyntax() {
    return NAME + "(<source1>, <source2>, ..., <sourceN>[, { fusion: 'RRF'|'DBSF'|'LINEAR', "
        + "k: <long>, weights: [<float>, ...], groupBy: <field>, groupSize: <int>, limit: <int> }])";
  }

  /**
   * Carries one ranked record across the materialization, fusion, grouping, and result-building
   * stages. Both per-source ranked rows (the input to the fusion strategies) and the fused output
   * use the same shape, so a single record type avoids an unnecessary translation pass.
   */
  /**
   * Per-fuse-source row carrier. A separate record from
   * {@link com.arcadedb.index.sparsevector.RidScore} on purpose: this one is internal to the
   * fusion pipeline and handles {@code Float.NaN} scores (sources with no numeric score), while
   * the engine's {@code RidScore} promises a finite score.
   */
  private record RidScore(RID rid, float score) {
  }

  /**
   * Exact sum of doubles (Shewchuk's non-overlapping partials, with the correctly rounded final step of Python's
   * {@code math.fsum}). The result is the exact sum rounded once to the nearest double, so it depends only on the multiset of the
   * terms and never on the order they were added in: a plain or compensated running sum does not give that, which is what kept two
   * analytically equal fused scores apart (issue #13453). A fused score has at most one term per source, so the partials stay a
   * handful of doubles.
   */
  static final class ExactSum {
    private double[] partials = new double[2];
    private int      size;
    // Infinities and NaN (a weight that overflowed the float it was parsed into) cannot go through the partials, whose error terms
    // they would turn into NaN: they are summed apart and, when present, are the result
    private double   nonFinite;

    void add(double x) {
      if (!Double.isFinite(x)) {
        nonFinite += x;
        return;
      }
      int i = 0;
      for (int j = 0; j < size; j++) {
        double y = partials[j];
        if (Math.abs(x) < Math.abs(y)) {
          final double t = x;
          x = y;
          y = t;
        }
        final double hi = x + y;
        final double lo = y - (hi - x);
        if (lo != 0.0)
          partials[i++] = lo;
        x = hi;
      }
      if (i == partials.length)
        partials = Arrays.copyOf(partials, i * 2);
      partials[i] = x;
      size = i + 1;
    }

    double sum() {
      if (nonFinite != 0.0) // NaN included
        return nonFinite;
      int n = size;
      if (n == 0)
        return 0.0;
      double hi = partials[--n];
      double lo = 0.0;
      while (n > 0) {
        final double x = hi;
        final double y = partials[--n];
        hi = x + y;
        lo = y - (hi - x);
        if (lo != 0.0)
          break;
      }
      // Round half to even on the exact sum, not on the partials summed so far: when the remainder is exactly half an ulp of hi and
      // the next partial pushes it the same way, the exact sum is past the halfway point and rounds away
      if (n > 0 && ((lo < 0.0 && partials[n - 1] < 0.0) || (lo > 0.0 && partials[n - 1] > 0.0))) {
        final double y = lo * 2.0;
        final double x = hi + y;
        if (y == x - hi)
          hi = x;
      }
      return hi;
    }
  }
}
