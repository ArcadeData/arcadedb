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
package com.arcadedb.query.search;

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.schema.LSMSparseVectorIndexMetadata;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Shared vector-retrieval leg. Resolves and validates a dense or sparse vector index against
 * caller-supplied arguments and produces the read-only SQL statement plus bound parameters that
 * fetch its ranked neighbors. Every surface that exposes vector retrieval - the HTTP
 * {@code /api/v1/vector/*} routes, the gRPC vector RPCs and the MCP {@code vector_search} /
 * {@code hybrid_search} tools - builds its vector leg here, so a given malformed argument produces
 * one error message rather than several divergent ones, and the bounds below are the only bounds
 * any of them enforce.
 */
public final class VectorLeg {
  public static final int DEFAULT_K             = 10;
  public static final int MAX_K                 = 1_000;
  /**
   * Upper bound on 'efSearch' (issue #6837). efSearch sizes the HNSW dynamic candidate list, so an unbounded value
   * lets one caller ask a single traversal to keep an arbitrarily large priority queue alive. Ten times MAX_K leaves
   * every legitimate recall/latency trade-off reachable - efSearch is only useful above k - while keeping the queue
   * bounded by a constant instead of by whatever integer the caller sent.
   */
  public static final int MAX_EF_SEARCH         = 10_000;
  public static final int FILTER_OVERFETCH      = 8;
  public static final int MAX_FILTER_CANDIDATES = 8_000;
  public static final int MAX_FILTER_EXPRESSION = 4_096;

  /**
   * @param typeIndex  the index, or the first of the per-type indexes a logical index spans
   * @param name       the name the search addresses and reports: the index's own, or the logical name of a vector index over several
   *                   labels (issue #11137), which {@code vector.neighbors} resolves itself
   * @param members    every per-type index the name designates, one for a plain index
   */
  public record ResolvedVectorIndex(TypeIndex typeIndex, int dimensions, String scoring, String name, List<TypeIndex> members) {
    public ResolvedVectorIndex(final TypeIndex typeIndex, final int dimensions, final String scoring) {
      this(typeIndex, dimensions, scoring, typeIndex.getName(), List.of(typeIndex));
    }
  }

  public record VectorLegQuery(ResolvedVectorIndex index, boolean sparse, int candidateLimit, String sql,
      Map<String, Object> parameters) {
    /**
     * This query restricted to {@code allowed}: the allow-list becomes the vector function's {@code filter} option, which the
     * index tests on each candidate it meets, so the answer is the nearest records OF the set and not the nearest records filtered
     * down to it. An empty set answers no rows.
     */
    public VectorLegQuery restrictedTo(final Set<RID> allowed) {
      final Map<String, Object> restricted = new LinkedHashMap<>(parameters);
      @SuppressWarnings("unchecked") final Map<String, Object> options = new LinkedHashMap<>((Map<String, Object>) parameters.get("options"));
      options.put("filter", new ArrayList<>(allowed));
      restricted.put("options", options);
      return new VectorLegQuery(index, sparse, candidateLimit, sql, restricted);
    }
  }

  private record SparseQuery(int[] indices, float[] values) {
  }

  private VectorLeg() {
  }

  /**
   * Validates the arguments that need no schema access. Kept separate from {@link #build} so callers
   * can run it before resolving the database, which is the order the tools use: an argument fault is
   * reported as an argument fault regardless of whether the database also resolves.
   */
  public static void validateArguments(final JSONObject args, final String indexNameField) {
    VectorArgs.requireString(args, indexNameField);
    final boolean sparse = args.getBoolean("sparse", false);
    final Integer efSearch = args.has("efSearch") ? args.getInt("efSearch") : null;
    if (efSearch != null && (efSearch < 1 || efSearch > MAX_EF_SEARCH))
      throw new IllegalArgumentException("'efSearch' must be between 1 and " + MAX_EF_SEARCH + ", got " + efSearch);
    if (sparse && efSearch != null)
      throw new IllegalArgumentException("'efSearch' applies only to dense LSM_VECTOR indexes");
    if (!sparse && args.has("queryIndices"))
      throw new IllegalArgumentException("'queryIndices' requires sparse=true");
    normalizeFilter(args.getString("filter", null));

    // The shape of the query vector (and of the sparse indices) needs no schema either, so it is reported here with the
    // other argument faults and not after the index has resolved. What needs the index - the dimension count - stays in build.
    // A dimension count of 0 turns the checks against the index off in buildSparseQuery.
    final float[] queryVector = readFloatArray(args.getJSONArray("queryVector", null), "queryVector");
    // A dense query of all zeros is refused where the index is known (validateQueryAgainstIndex, build): only COSINE cannot score it
    if (sparse)
      buildSparseQuery(args, queryVector, 0);
  }

  /**
   * The one fault of the request that {@link #validateArguments} cannot report, because it takes the index to see it: a dense
   * query of all zeros against an index that measures COSINE (issue #14151). {@link #build} refuses it too, so a caller needs
   * this only to tell the refusal from the ones the schema raises - the MCP tools answer a fault of the request in every server
   * mode and conceal the engine's text in production mode (issue #15496).
   * <p>
   * It raises that refusal and nothing else, on purpose: the message names no schema object. An index that does not resolve, is
   * of another kind or has another dimension count is left to {@link #build}, which reports them in its own order and wording.
   * The index is looked up only for a query of all zeros, so every other request pays nothing here.
   *
   * @throws IllegalArgumentException when the dense query vector is all zeros and the index measures COSINE
   */
  public static void validateQueryAgainstIndex(final Database database, final JSONObject args, final String indexNameField) {
    if (args.getBoolean("sparse", false))
      return;
    final float[] queryVector = readFloatArray(args.getJSONArray("queryVector", null), "queryVector");
    if (!isAllZeros(queryVector))
      return;

    final ResolvedVectorIndex resolved;
    try {
      resolved = resolveIndex(database, VectorArgs.requireString(args, indexNameField), false);
    } catch (final IllegalArgumentException | SchemaException e) {
      // the build's to report
      return;
    }
    // the build reports the dimension count first
    if (resolved.dimensions() > 0 && queryVector.length != resolved.dimensions())
      return;
    if (usesCosine(resolved))
      requireNonZeroDenseVector(queryVector);
  }

  /**
   * Validates every vector argument and assembles the leg statement. Validation order is deliberate:
   * argument-shape faults are reported before any schema lookup, so a caller that got both the flags
   * and the index name wrong learns about the flags first and does not chase a schema error.
   *
   * @param indexNameField the argument key holding the index name, which differs between tools
   * @param limit          rows the leg should return, before any fusion
   */
  public static VectorLegQuery build(final Database database, final JSONObject args, final String indexNameField,
      final int limit) {
    validateArguments(args, indexNameField);
    final String indexName = VectorArgs.requireString(args, indexNameField);
    final boolean sparse = args.getBoolean("sparse", false);
    final Integer efSearch = args.has("efSearch") ? args.getInt("efSearch") : null;

    final String filter = normalizeFilter(args.getString("filter", null));
    final ResolvedVectorIndex resolved = resolveIndex(database, indexName, sparse);
    final float[] queryVector = readFloatArray(args.getJSONArray("queryVector", null), "queryVector");

    final Map<String, Object> parameters = new LinkedHashMap<>();
    parameters.put("indexName", resolved.name());
    parameters.put("legLimit", limit);

    final Map<String, Object> options = new LinkedHashMap<>();
    if (efSearch != null)
      options.put("efSearch", efSearch);
    parameters.put("options", options);

    final String functionCall;
    if (sparse) {
      final SparseQuery sparseQuery = buildSparseQuery(args, queryVector, resolved.dimensions());
      parameters.put("queryIndices", sparseQuery.indices());
      parameters.put("queryVector", sparseQuery.values());
      functionCall = "`vector.sparseNeighbors`(:indexName, :queryIndices, :queryVector, :candidateLimit, :options)";
    } else {
      // an index created to take its dimensions from its first vector lists none until it has one (issue #10915)
      if (resolved.dimensions() > 0 && queryVector.length != resolved.dimensions())
        throw new IllegalArgumentException(
            "'queryVector' has " + queryVector.length + " dimensions, but index '" + indexName + "' requires "
                + resolved.dimensions());
      // The all-zero vector has no direction, so COSINE cannot score it (vector.neighbors refuses it too). Under EUCLIDEAN it is the
      // origin, a regular point, and DOT_PRODUCT scores it
      if (usesCosine(resolved))
        requireNonZeroDenseVector(queryVector);
      parameters.put("queryVector", queryVector);
      functionCall = "`vector.neighbors`(:indexName, :queryVector, :candidateLimit, :options)";
    }

    final int candidateLimit =
        filter == null ? limit : (int) Math.min((long) limit * FILTER_OVERFETCH, MAX_FILTER_CANDIDATES);
    parameters.put("candidateLimit", candidateLimit);

    final StringBuilder sql = new StringBuilder("SELECT FROM (SELECT expand(").append(functionCall).append("))");
    if (filter != null)
      sql.append(" WHERE (").append(filter).append(')');
    sql.append(" LIMIT :legLimit");

    return new VectorLegQuery(resolved, sparse, candidateLimit, sql.toString(), parameters);
  }

  /**
   * Coerces the several shapes a RID reaches a projection in - a RID, a record reference, or the
   * string form a projected {@code @rid} can carry - into a RID. Returns null for anything else,
   * which callers treat as a row to skip.
   */
  public static RID toRID(final Object raw) {
    if (raw instanceof final RID rid)
      return rid;
    if (raw instanceof final Identifiable identifiable)
      return identifiable.getIdentity();
    if (raw instanceof final String value && RID.is(value))
      return new RID(value);
    return null;
  }

  private static String normalizeFilter(final String raw) {
    if (raw == null)
      return null;
    final String filter = raw.trim();
    if (filter.isEmpty())
      return null;
    if (filter.length() > MAX_FILTER_EXPRESSION)
      throw new IllegalArgumentException("'filter' must not exceed " + MAX_FILTER_EXPRESSION + " characters");
    return filter;
  }

  private static ResolvedVectorIndex resolveIndex(final Database database, final String indexName,
      final boolean sparse) {
    final Schema schema = database.getSchema();
    // The name of a vector index over several labels (issue #11137) designates the per-type indexes it spans. An index name is unique
    // across the database, so a name that is an index is not a logical one, and the walk of the types is paid only by a name that
    // is not. Logical indexes are dense: Cypher DDL builds no sparse one
    if (!sparse && !schema.existsIndex(indexName)) {
      final MultiTypeIndexes.Entry entry = MultiTypeIndexes.find(schema, indexName);
      if (entry != null && entry.kind() == MultiTypeIndexes.Kind.VECTOR)
        return resolveLogical(database, entry);
    }

    final Index rawIndex;
    try {
      rawIndex = database.getSchema().getIndexByName(indexName);
    } catch (final SchemaException e) {
      throw missingIndex(database, indexName, sparse);
    }

    // an index of a type the caller may not read is answered as one that does not exist, whatever its kind
    if (!SecurityHelper.isReadable(database, rawIndex))
      throw missingIndex(database, indexName, sparse);

    if (!(rawIndex instanceof final TypeIndex typeIndex))
      throw new IllegalArgumentException(
          "Index '" + indexName + "' is not a type index. " + describeAvailableIndexes(database, sparse));

    final Schema.INDEX_TYPE expectedType =
        sparse ? Schema.INDEX_TYPE.LSM_SPARSE_VECTOR : Schema.INDEX_TYPE.LSM_VECTOR;
    final Schema.INDEX_TYPE actualType = typeIndex.getType();
    if (actualType != expectedType) {
      final String hint = actualType == Schema.INDEX_TYPE.LSM_SPARSE_VECTOR
          ? " Set sparse=true for this index."
          : actualType == Schema.INDEX_TYPE.LSM_VECTOR ? " Set sparse=false for this index." : "";
      throw new IllegalArgumentException(
          "Index '" + indexName + "' is " + actualType + ", not " + expectedType + "." + hint + " "
              + describeAvailableIndexes(database, sparse));
    }

    final ResolvedVectorIndex resolved = describe(typeIndex);
    if (resolved == null)
      throw new IllegalArgumentException("Vector index '" + indexName + "' has no searchable bucket indexes");
    return resolved;
  }

  private static ResolvedVectorIndex resolveLogical(final Database database, final MultiTypeIndexes.Entry entry) {
    final List<TypeIndex> members = MultiTypeIndexes.resolve(database.getSchema(), entry.name());
    // an index over several types none of which the caller may read is answered as one that does not exist
    if (!SecurityHelper.isAnyReadable(database, members))
      throw missingIndex(database, entry.name(), false);

    ResolvedVectorIndex first = null;
    final List<TypeIndex> searchable = new ArrayList<>(members.size());
    for (final TypeIndex member : members) {
      final ResolvedVectorIndex described = describe(member);
      if (described == null)
        continue;
      searchable.add(member);
      if (first == null)
        first = described;
    }
    if (first == null)
      throw new IllegalArgumentException("Vector index '" + entry.name() + "' has no searchable bucket indexes");
    return new ResolvedVectorIndex(first.typeIndex(), first.dimensions(), first.scoring(), entry.name(), searchable);
  }

  /**
   * Describes a dense or sparse vector index the way a search over it reports itself: its dimension count and the
   * {@code scoring} string the search response carries. {@code schema:types} lists the same description, so a
   * client such as Studio can check a query vector's length and show the ranking direction before the first
   * search - with values that cannot drift from the ones the search then reports, because both come from here.
   *
   * @return the description, or null when the index has no dense or sparse bucket index to describe (a
   * non-vector index, or a vector index on a type with no bucket)
   */
  public static ResolvedVectorIndex describe(final TypeIndex typeIndex) {
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets()) {
      if (bucketIndex instanceof final LSMVectorIndex denseIndex)
        return new ResolvedVectorIndex(typeIndex, denseIndex.getDimensions(),
            "distance_lower_is_better:" + denseIndex.getSimilarityFunction().name());

      if (bucketIndex instanceof final LSMSparseVectorIndex sparseIndex) {
        final LSMSparseVectorIndexMetadata metadata = sparseIndex.getSparseMetadata();
        final int dimensions = metadata != null ? metadata.dimensions : 0;
        final String modifier = metadata != null ? metadata.modifier : LSMSparseVectorIndexMetadata.MODIFIER_NONE;
        final String scoring = LSMSparseVectorIndexMetadata.MODIFIER_IDF.equals(modifier)
            ? "score_higher_is_better:idf_weighted_dot_product"
            : "score_higher_is_better:dot_product";
        return new ResolvedVectorIndex(typeIndex, dimensions, scoring);
      }
    }
    return null;
  }

  /**
   * Still a schema refusal, with the indexes the caller can pick from (issue #11633). No cause: a SchemaException carrying one is
   * answered as a server fault (HTTP 500), and this one is the same refusal, re-worded.
   */
  private static SchemaException missingIndex(final Database database, final String indexName, final boolean sparse) {
    return new SchemaException("Vector index '" + indexName + "' does not exist. " + describeAvailableIndexes(database, sparse));
  }

  private static String describeAvailableIndexes(final Database database, final boolean sparse) {
    final Schema.INDEX_TYPE expectedType =
        sparse ? Schema.INDEX_TYPE.LSM_SPARSE_VECTOR : Schema.INDEX_TYPE.LSM_VECTOR;
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    final Set<String> names = new TreeSet<>();
    // only the indexes of the types the caller may read
    for (final Index index : database.getSchema().getIndexes())
      if (index instanceof TypeIndex && index.getType() == expectedType && SecurityHelper.canAccessIndex(database, user, index))
        names.add(index.getName());
    return "Available " + expectedType + " indexes: " + names;
  }

  private static float[] readFloatArray(final JSONArray array, final String field) {
    if (array == null || array.length() == 0)
      throw new IllegalArgumentException("'" + field + "' is required and must not be empty");

    final float[] result = new float[array.length()];
    for (int i = 0; i < array.length(); i++) {
      final Object value = array.get(i);
      if (!(value instanceof final Number number))
        throw new IllegalArgumentException("'" + field + "' must contain only numbers");
      final double asDouble = number.doubleValue();
      if (!Double.isFinite(asDouble) || Math.abs(asDouble) > Float.MAX_VALUE)
        throw new IllegalArgumentException("'" + field + "' must contain only finite float values");
      result[i] = (float) asDouble;
    }
    return result;
  }

  /**
   * True when any index the search reaches measures COSINE. A logical index over several labels (issue #11137) is searched member by
   * member, and one COSINE member is enough for {@code vector.neighbors} to refuse the zero query, so every member is asked, not only
   * the first one {@code typeIndex} names.
   */
  private static boolean usesCosine(final ResolvedVectorIndex resolved) {
    for (final TypeIndex member : resolved.members())
      for (final IndexInternal bucketIndex : member.getIndexesOnBuckets())
        if (bucketIndex instanceof final LSMVectorIndex denseIndex) {
          if (denseIndex.getSimilarityFunction() == VectorSimilarityFunction.COSINE)
            return true;
          break;
        }
    return false;
  }

  private static void requireNonZeroDenseVector(final float[] queryVector) {
    if (isAllZeros(queryVector))
      throw new IllegalArgumentException("Dense 'queryVector' must contain at least one non-zero value");
  }

  private static boolean isAllZeros(final float[] queryVector) {
    for (final float value : queryVector)
      if (value != 0.0f)
        return false;
    return true;
  }

  private static SparseQuery buildSparseQuery(final JSONObject args, final float[] queryVector, final int dimensions) {
    final JSONArray queryIndices = args.getJSONArray("queryIndices", null);
    if (queryIndices == null) {
      if (dimensions > 0 && queryVector.length != dimensions)
        throw new IllegalArgumentException(
            "Sparse 'queryVector' has " + queryVector.length + " dimensions, but the index requires " + dimensions
                + ". Pass queryIndices with compact sparse weights instead.");

      final List<Integer> indices = new ArrayList<>();
      final List<Float> values = new ArrayList<>();
      for (int i = 0; i < queryVector.length; i++)
        if (queryVector[i] != 0.0f) {
          indices.add(i);
          values.add(queryVector[i]);
        }
      if (indices.isEmpty())
        throw new IllegalArgumentException("Sparse 'queryVector' must contain at least one non-zero weight");

      final int[] compactIndices = new int[indices.size()];
      final float[] compactValues = new float[values.size()];
      for (int i = 0; i < indices.size(); i++) {
        compactIndices[i] = indices.get(i);
        compactValues[i] = values.get(i);
      }
      return new SparseQuery(compactIndices, compactValues);
    }

    if (queryIndices.length() != queryVector.length)
      throw new IllegalArgumentException(
          "'queryIndices' and 'queryVector' must have the same length (got " + queryIndices.length() + " and "
              + queryVector.length + ")");

    final int[] indices = new int[queryIndices.length()];
    final Set<Integer> seen = new HashSet<>();
    boolean hasNonZeroWeight = false;
    for (int i = 0; i < queryIndices.length(); i++) {
      final Object raw = queryIndices.get(i);
      if (!(raw instanceof final Number number) || !Double.isFinite(number.doubleValue())
          || number.doubleValue() != Math.rint(number.doubleValue())
          || number.doubleValue() < 0 || number.doubleValue() > Integer.MAX_VALUE)
        throw new IllegalArgumentException("'queryIndices' must contain only non-negative integers");

      final int index = number.intValue();
      if (!seen.add(index))
        throw new IllegalArgumentException("'queryIndices' contains duplicate dimension " + index);
      if (dimensions > 0 && index >= dimensions)
        throw new IllegalArgumentException(
            "Sparse query dimension " + index + " is outside index dimensions 0-" + (dimensions - 1));
      indices[i] = index;
      hasNonZeroWeight |= queryVector[i] != 0.0f;
    }
    if (!hasNonZeroWeight)
      throw new IllegalArgumentException("Sparse 'queryVector' must contain at least one non-zero weight");

    return new SparseQuery(indices, queryVector);
  }
}
