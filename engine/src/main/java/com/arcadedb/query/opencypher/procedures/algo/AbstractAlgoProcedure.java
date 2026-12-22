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
package com.arcadedb.query.opencypher.procedures.algo;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.sql.graph.SQLFunctionAstar;
import com.arcadedb.graph.DenseNodeIdProvider;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeWeight;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.ImmutableLightEdge;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.LocalAdjacency;
import com.arcadedb.graph.NeighborView;
import com.arcadedb.graph.NodeEdgeWeights;
import com.arcadedb.graph.RelationshipPattern;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.graph.olap.NodeIdMapping;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.ProcedureSchemaTypes;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.HeapUsage;
import com.arcadedb.utility.IntIntHashMap;
import com.arcadedb.utility.NumberUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.IntToDoubleFunction;
import java.util.function.LongSupplier;
import java.util.logging.Level;

/**
 * Abstract base class for algorithm procedures.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public abstract class AbstractAlgoProcedure implements CypherProcedure {

  /**
   * Hard upper bound for every embedding-dimension-shaped parameter (`embeddingDimension`,
   * `dimensions`, ...). These size a per-node {@code double[]} row, so the allocation grows as
   * {@code nodeCount * dimension} with no graph-derived ceiling to clamp against - a single
   * in-range-but-huge value is an allocation-DoS on a graph of any size.
   * <p>
   * 4096 sits comfortably above every dimension in practical use (the widest mainstream text
   * embeddings are 3072-wide) while capping one embedding row at 32 KB.
   * </p>
   */
  public static final int MAX_EMBEDDING_DIMENSION = 4096;

  // ── Embedding math utilities ─────────────────────────────────────────────

  /** Normalises {@code vec} to unit L2 length in-place; no-op if the vector is zero. */
  protected static void normalizeL2(final double[] vec) {
    double norm = 0.0;
    for (final double v : vec)
      norm += v * v;
    if (norm == 0.0)
      return;
    norm = Math.sqrt(norm);
    for (int i = 0; i < vec.length; i++)
      vec[i] /= norm;
  }

  /** Returns the dot product of two equal-length vectors. */
  protected static double dot(final double[] a, final double[] b) {
    double s = 0.0;
    for (int i = 0; i < a.length; i++)
      s += a[i] * b[i];
    return s;
  }

  /** Logistic sigmoid: σ(x) = 1 / (1 + e^{-x}), clamped to avoid overflow. */
  protected static double sigmoid(final double x) {
    return 1.0 / (1.0 + Math.exp(-x));
  }

  /** Converts a {@code double[]} to an unmodifiable {@code List<Double>} for Cypher return. */
  protected static List<Double> toEmbeddingList(final double[] vec) {
    final List<Double> list = new ArrayList<>(vec.length);
    for (final double v : vec)
      list.add(v);
    return list;
  }

  // ── Argument extractors ──────────────────────────────────────────────────

  /**
   * Extracts a list of vertices from an argument that may be a {@code List<Vertex>},
   * a single {@code Vertex}, or similar.
   */
  @SuppressWarnings("unchecked")
  protected List<Vertex> extractVertexList(final Object arg, final String paramName) {
    if (arg == null)
      throw new IllegalArgumentException(getName() + "(): " + paramName + " cannot be null");
    if (arg instanceof List<?> list) {
      final List<Vertex> result = new ArrayList<>(list.size());
      for (final Object item : list)
        result.add(extractVertex(item, paramName + "[*]"));
      return result;
    }
    if (arg instanceof Vertex v)
      return List.of(v);
    throw new IllegalArgumentException(getName() + "(): " + paramName + " must be a list of nodes");
  }

  protected Vertex extractVertex(final Object arg, final String paramName) {
    return switch (arg) {
      case null -> throw new IllegalArgumentException(getName() + "(): " + paramName + " cannot be null");
      case Vertex vertex -> vertex;
      case Document doc when doc instanceof Vertex v -> v;
      default -> throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must be a node, got " + arg.getClass().getSimpleName());
    };
  }

  protected String extractString(final Object arg, final String paramName) {
    if (arg == null)
      return null;
    return arg.toString();
  }

  /** A string option of a config map: null when absent or null; anything else than a string is refused, by name. */
  protected String configString(final Map<String, Object> config, final String key) {
    final Object value = config == null ? null : config.get(key);
    if (value == null)
      return null;
    if (value instanceof String text)
      return text;
    throw new IllegalArgumentException(getName() + "(): " + key + " must be a string, got " + value.getClass().getSimpleName());
  }

  /**
   * Parses a relationship-type filter (a name, a comma- or pipe-separated list, or a collection; null or blank means every
   * type) and checks every name against the schema. A name that is not an edge type is refused rather than answered with
   * an empty graph (issue #9769): a typo ({@code 'KNOWN'} for {@code 'KNOWS'}), or a weight property passed where the
   * relationship types go, would otherwise walk nothing and return no rows, which reads as a correct answer.
   */
  protected String[] extractRelTypes(final Object arg, final CommandContext context) {
    if (arg instanceof Map<?, ?>)
      throw new IllegalArgumentException(
          getName() + "(): expected the relationship types (a name, a list of names or null), got a map");
    final String[] relTypes = parseTypeNames(arg);
    if (relTypes != null)
      requireEdgeTypes(context.getDatabase(), relTypes);
    return relTypes;
  }

  /**
   * Parses a list of type names (a name, a comma- or pipe-separated list, or a collection) without checking them against
   * the schema; null or blank answers null.
   */
  private static String[] parseTypeNames(final Object arg) {
    return switch (arg) {
      case null -> null;
      case String s -> splitRelTypeString(s);
      case Collection<?> coll -> {
        // Blank and null entries are dropped as the separated-string form drops empty parts; none left means every type
        final String[] names = coll.stream().filter(Objects::nonNull).map(o -> o.toString().trim()).filter(s -> !s.isEmpty())
            .toArray(String[]::new);
        yield names.length == 0 ? null : names;
      }
      default -> new String[]{arg.toString()};
    };
  }

  /**
   * Refuses any name that is not an edge type of the schema. Shared by {@link #extractRelTypes} and by the procedures
   * that take a single relationship type as a plain string.
   */
  protected void requireEdgeTypes(final Database db, final String... relTypes) {
    requireTypes(db, relTypes, true);
  }

  /**
   * The {@code relTypesAndDirections} argument of the APOC path finders, in APOC's relationship pattern syntax
   * ({@code 'ROAD>|<RAIL'}, {@code '>'}, a blank one for every relationship), each type named checked against the schema. It
   * used to be read as one type name, so {@code 'ROAD>'} was refused as a type that does not exist (issue #12103). A
   * {@code ,} separates alternatives too, as it did in the list of names {@link #extractRelTypes} reads: these finders walk
   * one hop at a time, so it cannot mean the sequence it means in {@code path.*}.
   */
  protected RelationshipPattern extractRelationshipPattern(final Object arg, final CommandContext context) {
    final RelationshipPattern pattern = RelationshipPattern.parse(getName(), arg instanceof String s ? s.replace(',', '|') : arg);
    requireEdgeTypes(context.getDatabase(), pattern.typeNames().toArray(new String[0]));
    return pattern;
  }

  /**
   * Sets the A* search the APOC path finders run to walk {@code pattern}: through the {@code direction} and
   * {@code edgeTypeNames} options when its alternatives share a direction, which keeps the graph analytical view's fast
   * path, and through the pattern itself when they mix directions. A direction argument beside the pattern is applied to it
   * first ({@link RelationshipPattern#withUnmarked}), so that a mixed pattern walks its unmarked alternatives in it too.
   */
  protected static void configureSearch(final SQLFunctionAstar astar, final Map<String, Object> options,
      final RelationshipPattern pattern) {
    final Vertex.DIRECTION direction = pattern.commonDirection();
    if (direction == null) {
      options.put("direction", Vertex.DIRECTION.BOTH.name());
      astar.setRelationshipPattern(pattern);
      return;
    }
    options.put("direction", direction.name());
    final String[] types = pattern.typesFor(direction == Vertex.DIRECTION.IN ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT);
    if (types != null && types.length > 0)
      options.put("edgeTypeNames", types);
  }

  /**
   * The weight property of a procedure whose relationship types come first. A name that is an edge type is refused: it is
   * a call written in the order {@code algo.mst} and {@code algo.apsp} took before #9769, {@code (weightProperty,
   * relTypes)}, where {@code (null, 'ROAD')} meant "every weight 1 over ROAD" and would now silently read ROAD as the
   * weight property of every edge type.
   */
  protected String extractWeightProperty(final Object arg, final CommandContext context) {
    final String weightProperty = extractString(arg, "weightProperty");
    if (weightProperty != null && context.getDatabase().getSchema().getTypeOrNull(weightProperty) instanceof EdgeType)
      throw new IllegalArgumentException(getName() + "(): '" + weightProperty
          + "' is a relationship type, not a weight property: the relationship types come first, then the weight property");
    return weightProperty;
  }

  /** As {@link #extractRelTypes}, for a node-label filter: every name must be a vertex type of the schema. */
  protected String[] extractNodeLabels(final Object arg, final CommandContext context) {
    if (arg instanceof Map<?, ?>)
      throw new IllegalArgumentException(getName() + "(): expected the node labels (a name, a list of names or null), got a map");
    final String[] labels = parseTypeNames(arg);
    if (labels != null)
      requireTypes(context.getDatabase(), labels, false);
    return labels;
  }

  private void requireTypes(final Database db, final String[] names, final boolean edges) {
    if (edges)
      ProcedureSchemaTypes.requireEdgeTypes(getName(), db.getSchema(), names);
    else
      ProcedureSchemaTypes.requireVertexTypes(getName(), db.getSchema(), names);
  }

  private static String[] splitRelTypeString(final String s) {
    final String trimmedSource = s.trim();
    if (trimmedSource.isEmpty())
      return null;
    if (!trimmedSource.contains(",") && !trimmedSource.contains("|"))
      return new String[]{trimmedSource};
    final List<String> types = new ArrayList<>();
    for (final String part : trimmedSource.split("[,|]")) {
      final String trimmed = part.trim();
      if (!trimmed.isEmpty())
        types.add(trimmed);
    }
    return types.isEmpty() ? null : types.toArray(new String[0]);
  }

  @SuppressWarnings("unchecked")
  protected Map<String, Object> extractMap(final Object arg, final String paramName) {
    if (arg == null)
      return null;
    else if (arg instanceof Map)
      return (Map<String, Object>) arg;

    throw new IllegalArgumentException(
        getName() + "(): " + paramName + " must be a map, got " + arg.getClass().getSimpleName());
  }

  /**
   * {@link #extractMap} for a configuration map whose keys the procedure reads by name: a key outside {@code allowedKeys} is
   * refused rather than ignored (issue #11145). Every key is optional, so a misspelt one ({@code maxIteration},
   * {@code seedProprety}) used to be dropped in silence and the call answered a run with the default in its place, a result
   * that looks right and means something else. Keys are case-sensitive, like every Cypher map key.
   */
  protected Map<String, Object> extractConfig(final Object arg, final String paramName, final Set<String> allowedKeys) {
    final Map<String, Object> config = extractMap(arg, paramName);
    if (config != null)
      for (final String key : config.keySet())
        if (!allowedKeys.contains(key))
          throw new IllegalArgumentException(
              getName() + "(): unknown " + paramName + " key '" + key + "', expected one of " + new TreeSet<>(allowedKeys));
    return config;
  }

  /**
   * Narrows a config/argument {@link Number} to {@code int}, failing loudly instead of silently
   * saturating or wrapping when the value is out of range. Use for algorithm tuning knobs (iteration
   * counts, embedding dimensions, cluster/degree thresholds, ...) where an out-of-range value should
   * be rejected rather than reinterpreted - unlike a result-count bound (e.g. top-k, maxDepth), there
   * is no sensible "as many as possible" reading for these.
   */
  protected int extractInt(final Number value, final String paramName) {
    try {
      return NumberUtils.toIntExact(value);
    } catch (final ArithmeticException e) {
      throw new IllegalArgumentException(getName() + "(): " + paramName + " is out of range for an int: " + value, e);
    }
  }

  /**
   * Same as {@link #extractInt(Number, String)} plus an inclusive lower bound, rejected by name.
   * <p>
   * Use for the knobs that multiply the amount of work an algorithm performs - iteration counts, restarts,
   * simulation counts, walks per node, context window widths. Below its minimum such a knob does not mean
   * "a smaller run", it means an algorithm that cannot produce the result it was asked for, and without this
   * check the value is either silently absorbed (a zero restart count returns the untouched random assignment,
   * a zero epoch count returns untrained embeddings, a zero simulation count divides by zero and yields NaN) or
   * surfaces as a bare {@code NegativeArraySizeException} from the allocator that never names the parameter.
   *
   * @param minimum smallest accepted value, inclusive
   */
  protected int extractInt(final Number value, final String paramName, final int minimum) {
    final int extracted = extractInt(value, paramName);
    if (extracted < minimum)
      throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must be at least " + minimum + ", got " + extracted);
    return extracted;
  }

  /**
   * Narrows an embedding-dimension-shaped config value to {@code int} and bounds it to
   * {@code [1, MAX_EMBEDDING_DIMENSION]}.
   * <p>
   * Unlike a top-k / result-count bound, which clamps against the graph's node count
   * ({@code Math.min(k, n)}) because "as many as exist" is the natural reading, an embedding
   * dimension has no graph-derived bound to clamp against: it multiplies the per-node allocation
   * regardless of how small the graph is. A large but perfectly in-range value such as
   * {@code {embeddingDimension: 1000000000}} therefore survives {@link #extractInt} and then asks
   * for a {@code new double[n][1000000000]} (~8 GB even at {@code n == 1}).
   * </p>
   * <p>
   * The value is rejected rather than silently clamped: there is no "correct" dimension to fall back
   * to, and quietly returning embeddings of a different width than the caller asked for would be a
   * worse failure than a clear error.
   * </p>
   */
  protected int extractEmbeddingDimension(final Number value, final String paramName) {
    final int dimension = extractInt(value, paramName);
    if (dimension < 1)
      throw new IllegalArgumentException(getName() + "(): " + paramName + " must be at least 1, got " + dimension);
    if (dimension > MAX_EMBEDDING_DIMENSION)
      throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must not exceed " + MAX_EMBEDDING_DIMENSION + ", got " + dimension);
    return dimension;
  }

  /**
   * Narrows a result-count bound (top-k, number of paths, ...) to {@code int}, saturating at the int
   * bounds rather than wrapping, and rejects a negative value with a message naming the parameter.
   * <p>
   * Saturation is deliberate here - "more results than can possibly exist" has the sensible reading
   * "as many as exist", and each caller clamps against the graph afterwards. A negative count has no
   * such reading, and without this check it reaches an array/collection allocation and surfaces as a
   * bare {@code NegativeArraySizeException} or {@code IllegalArgumentException: Illegal Capacity},
   * neither of which names the offending parameter.
   * </p>
   */
  protected int extractCount(final Number value, final String paramName) {
    final int count = NumberUtils.saturateToInt(value);
    if (count < 0)
      throw new IllegalArgumentException(getName() + "(): " + paramName + " must not be negative, got " + count);
    return count;
  }

  /**
   * Refuses a real-valued knob outside the interval {@code [min, max]}, by name: a damping factor, a probability, a decay or a
   * threshold has a domain, and outside it the algorithm does not run a smaller or larger instance of the same question, it
   * answers a different one (a negative PageRank, a probability of 7.5) without saying so. NaN is outside every interval.
   */
  protected void requireInterval(final String paramName, final double value, final double min, final double max) {
    if (!(value >= min && value <= max))
      throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must be between " + min + " and " + max + ", got " + value);
  }

  /** Refuses a real-valued knob that is negative, NaN or infinite (a tolerance, a resolution, an attenuation), by name. */
  protected void requireNonNegativeFinite(final String paramName, final double value) {
    if (!(value >= 0.0) || Double.isInfinite(value))
      throw new IllegalArgumentException(getName() + "(): " + paramName + " must be a finite number, not negative, got " + value);
  }

  // ── Work bounds ──────────────────────────────────────────────────────────

  /**
   * Heap cost of one row of a two-dimensional array on top of its payload: 16-byte array header, 4-byte length,
   * 4 bytes of padding and the 8-byte reference the enclosing array holds. Rows are often short - a walk of a
   * few steps, a label memory of a few iterations, an embedding of a few dozen doubles - so this overhead is a
   * real part of the footprint rather than a rounding error.
   * <p>
   * A heuristic for a budget check, not a guarantee: the true figure moves with the JVM's object layout
   * (compressed oops on or off, alignment). It does not need to be exact - it only has to keep the estimate in
   * the right order of magnitude - so there is nothing to "correct" here short of measuring a specific JVM.
   */
  protected static final long MATRIX_ROW_OVERHEAD_BYTES = 32L;

  /** The edge types of a walk over every type. */
  protected static final String[] NO_EDGE_TYPES = new String[0];

  /**
   * Entry-count checkpoint interval for the CSR-adjacency fallback branch of {@link GraphData#adjacency}, taken
   * when a {@link com.arcadedb.graph.GraphTraversalProvider} has no {@link com.arcadedb.graph.NeighborView} to
   * size the copy from up front.
   * <p>
   * That branch used to checkpoint the budget every 1024 <em>nodes</em>, a count with no relationship to how much
   * heap those nodes actually cost: a single supernode's neighbour list is fully materialised by one
   * {@code getNeighborIds()} call, so a node-count interval left the budget unable to refuse it until up to 1023
   * more (possibly tiny) rows had also been expanded. Checkpointing on entries-seen-so-far as well closes that -
   * the supernode's own row already crosses this threshold, so the very next checkpoint (right after that one
   * row) has a chance to refuse the call, rather than the one up to 1023 nodes later (issue #6444, following up
   * on the #6417 code review that first named this gap).
   * <p>
   * 1 Mi entries is 4 MB of {@code int[]} at {@link #INT_BYTES} each - generous enough that an ordinary,
   * moderate-degree graph still checkpoints on the node-count interval as before, while capping how much of a
   * single oversized row's cost can go unpriced past the previous checkpoint.
   */
  protected static final long ADJACENCY_CHECKPOINT_ENTRIES = 1_048_576L;

  /** Heap cost of one {@code boolean} array element, which the JVM stores as a byte. */
  protected static final long BOOLEAN_BYTES = 1L;

  /** Heap cost of one {@code int} array element, the entry type of the walk buffers and of SLPA's label memory. */
  protected static final long INT_BYTES = 4L;

  /** Heap cost of one {@code double} array element, the entry type of every embedding and distance matrix. */
  protected static final long DOUBLE_BYTES = 8L;

  /** Heap cost of one {@code long} array element, the word type of the {@link java.util.BitSet} neighbour matrices. */
  protected static final long LONG_BYTES = 8L;

  /**
   * Estimated heap one vertex a traversal visits costs the call: the {@code List} slot, the {@code HashMap} table slot, the
   * {@code HashMap.Node} and the boxed {@code Integer} of the visited set, and the loaded record's own object shell.
   * <p>
   * The record's payload is on top of this and is not estimated: it is whatever the user stored. The figure is therefore a floor,
   * which is the useful direction. The whole-graph procedures do not hold their vertices that way any more: see
   * {@link #LOADED_NODE_BYTES}.
   */
  protected static final long OLTP_VERTEX_BYTES = 96L;

  /**
   * Heap one vertex of a graph loaded from the records costs the call: its position in the {@link NodeIdMapping} that numbers the nodes
   * (a {@code long}) and the copy of it that mapping holds while it is being sorted into place. The graph is held as the RIDs of its
   * vertices and nothing else, so what a node costs does not depend on the record behind it (issue #12554): the loaded records and the
   * boxed map from RID to node that were held instead cost about 250 bytes a node, against the 96 they were priced at.
   */
  protected static final long LOADED_NODE_BYTES = 16L;

  /** The most nodes a loaded graph numbers: every structure indexed by node is an array. */
  private static final long MAX_LOADED_NODES = Integer.MAX_VALUE - 8L;

  /** The smallest working-memory budget a call gets, whatever the heap. */
  static final long MIN_WORKING_MEMORY = 64 * 1024 * 1024L;

  /**
   * Heap cost of a {@link java.util.BitSet} object on top of the {@code long[]} of words it wraps: the object
   * header, the {@code words} reference, the {@code wordsInUse} int, the {@code sizeIsSticky} flag and padding.
   * <p>
   * Same order-of-magnitude heuristic as {@link #MATRIX_ROW_OVERHEAD_BYTES}, and it matters for the same reason:
   * a bit matrix is one BitSet per node, so the wrapper is paid {@code nodeCount} times.
   */
  protected static final long BITSET_OVERHEAD_BYTES = 32L;

  /**
   * Estimated heap footprint of a {@code rows}-long array of {@code new BitSet(bits)}, wrappers and row headers
   * included, in saturating {@code long} arithmetic.
   * <p>
   * {@code new BitSet(bits)} allocates {@code ceil(bits / 64)} longs immediately, whatever the node's real degree
   * turns out to be, so a {@code BitSet[n]} of {@code new BitSet(n)} is a genuine {@code n²/8}-byte structure -
   * the {@code nodeCount x nodeCount} shape {@link GlobalConfiguration#CYPHER_ALGO_MAX_WORKING_MEMORY} names in
   * its own documentation, eight times denser per element than the {@code double[n][n]} matrices and therefore
   * slipping through to a far larger graph before it exhausts the heap (issue #6375).
   *
   * @param rows how many bit sets are allocated, normally the node count
   * @param bits how many bits each of them is sized for, normally the node count
   */
  protected static long bitsetMatrixBytes(final long rows, final long bits) {
    return saturatingSum(matrixBytes(rows, (bits + 63) / 64, LONG_BYTES), saturatingProduct(rows, BITSET_OVERHEAD_BYTES));
  }

  /**
   * Estimated heap footprint of a {@code new T[rows][columns]} of an element type {@code elementBytes} wide,
   * row headers included, in saturating {@code long} arithmetic.
   */
  protected static long matrixBytes(final long rows, final long columns, final long elementBytes) {
    return saturatingProduct(rows, saturatingSum(MATRIX_ROW_OVERHEAD_BYTES, saturatingProduct(columns, elementBytes)));
  }

  /**
   * The heap an algorithm call is allowed to spend on the dense working set it builds beside the graph, as a
   * running total: walk buffers, {@code nodeCount x dimension} embedding matrices, {@code nodeCount x nodeCount}
   * distance/similarity/capacity matrices.
   * <p>
   * These allocations have no graph-derived ceiling to clamp against - an embedding dimension multiplies the
   * per-node cost however small the graph is, and a square matrix grows with the graph however modest the knobs
   * are - so they are bounded by the resource they actually consume rather than by a guessed per-knob maximum:
   * {@link GlobalConfiguration#CYPHER_ALGO_MAX_WORKING_MEMORY} scales with the JVM heap and is tunable, and
   * every estimate is computed in saturating {@code long} arithmetic, so a product that would wrap {@code int}
   * is caught here instead of surfacing as a {@code NegativeArraySizeException} from inside the algorithm.
   * <p>
   * The total accumulates because the budget answers one question - how much heap may this call take? - and a
   * single call routinely holds several of these at once: node2vec keeps its walk matrix alive while training
   * over two embedding matrices, and pricing each separately would let a call exceed the budget by however many
   * components it happens to have. A reservation is never released: the unit being bounded is the call, and
   * every component priced here lives to the end of it.
   */
  protected final class MemoryBudget {
    private       long    limit;
    private       long    reserved;
    // Sized from the heap (issue #11011): the limit starts at the fixed floor and is raised, the first time a reservation needs
    // more, to what the heap can give the call. Small calls never read the heap
    private final boolean      auto;
    // The free-heap reading an automatic budget is sized from: HeapUsage's, or a fixed figure in a test (issue #11030)
    private final LongSupplier freeHeapReading;
    private       boolean      sizedFromHeap;
    private       long         freeHeap       = -1L;
    private       long         pageCache;
    // What the call can take without giving up any page of the cache
    private       long         withoutReclaim = Long.MAX_VALUE;

    private MemoryBudget(final long limit, final boolean auto, final LongSupplier freeHeapReading) {
      this.limit = limit;
      this.auto = auto;
      this.freeHeapReading = freeHeapReading;
    }

    /**
     * Raises an automatic budget to half of the heap free after the last collection plus the page read cache, which is on
     * the heap and evictable: a call that needs part of it takes it back before it allocates ({@link #reclaimPageCacheFor}).
     * Half, because the call shares the heap with the queries running beside it and with the collector's own headroom. An
     * unknown reading keeps the floor. It is an estimate, not a reservation of the heap: calls sized at the same moment each
     * see the same free heap, and the half is what leaves room for a second one.
     */
    private void sizeFromHeap() {
      sizedFromHeap = true;
      // The reading that never under-reports what is live: a young collection does not refresh the old generation's
      // post-collection figure, and a stale one would credit the call with heap that is not free
      freeHeap = freeHeapReading.getAsLong();
      if (freeHeap < 0)
        return;
      pageCache = PageManager.INSTANCE.getReadCacheRAM();
      withoutReclaim = Math.max(limit, freeHeap / 2);
      limit = Math.max(limit, saturatingSum(freeHeap, pageCache) / 2);
    }

    /**
     * Takes back from the page cache what a working set of {@code total} bytes needs beyond the free heap: the cache was
     * counted as free when the budget was sized, which is true only once its pages are gone. No collection would take
     * them, they are strongly referenced.
     */
    private void reclaimPageCacheFor(final long total) {
      // Signed: a cache that grew since the sizing must first give back its growth, so the request includes it
      final long needed = pageCacheToReclaim(total, freeHeap, withoutReclaim, cacheNetReduction());
      if (needed > 0) {
        // In steps of a quarter of the cache at least: a walk that grows as it goes must not sort the cache once per item
        final long freed = PageManager.INSTANCE.reclaimReadCacheRAM(Math.max(needed, pageCache / 4));
        // Pages queries may be using leave the cache: traceable when a latency blip follows
        LogManager.instance().log(this, Level.FINE, "%s(): gave up %d bytes of page cache for a working set of %d bytes", getName(),
            freed, total);
      }
    }

    /**
     * How much smaller the page cache is now than when the budget was sized: the heap the cache has really given back. Not the
     * sum of what was evicted: a walk that reads records caches pages again, and every one it caches takes back from the call
     * what its eviction gave it.
     */
    private long cacheGivenBack() {
      return Math.max(0L, cacheNetReduction());
    }

    /** The page cache's size when the budget was sized minus its size now: negative when it grew meanwhile. */
    private long cacheNetReduction() {
      return pageCache - PageManager.INSTANCE.getReadCacheRAM();
    }

    /**
     * Adds {@code estimatedBytes} to this call's working set and rejects the call, before a single byte is
     * allocated, if the running total no longer fits the budget.
     *
     * @param estimatedBytes estimated footprint, computed with {@link #matrixBytes(long, long, long)} or
     *                       {@link #saturatingProduct(long, long)}
     * @param component      what is about to be allocated, e.g. "the embedding matrices"
     * @param detail         breakdown of the knobs and counts that produced the estimate, for the error message
     */
    public void reserve(final long estimatedBytes, final String component, final String detail) {
      if (limit < 0)
        // Negative means no limit: skip the bookkeeping too, so a disabled budget costs nothing.
        return;
      // Committed only once granted. A refused reservation was never granted, so recording it would make
      // `reserved` describe heap nobody is holding - and every later message quoting "the N bytes this call
      // already reserved" would quote a figure that includes an allocation the call was refused. No current
      // caller survives a refusal to observe that, since the exception aborts the call; this keeps the
      // invariant true for the one that eventually does.
      final long total = saturatingSum(reserved, estimatedBytes);
      if (total > limit && auto && !sizedFromHeap)
        sizeFromHeap();
      if (total <= limit) {
        if (sizedFromHeap)
          ensureAllocatable(total, estimatedBytes, component, detail);
        reserved = total;
        return;
      }
      throw refusal(estimatedBytes, component, detail);
    }

    /**
     * Refuses the call, before anything is allocated, if {@code bytes} more than are reserved do not fit the budget, and reserves
     * nothing. For an allocation that lives beside what is reserved for a while and is then replaced or charged by the caller: the
     * new array of a growing buffer while the old one is still referenced, or the copy of a row whose entries the caller reserves with
     * the rest once it has the row. The charge of what is kept stays {@link #reserve}'s, so nothing is counted twice.
     *
     * @param bytes     what the allocation takes, on top of what is reserved
     * @param component what is about to be allocated, for the error message
     * @param detail    the counts that sized it, for the error message
     */
    public void checkRoom(final long bytes, final String component, final String detail) {
      if (limit < 0)
        return;
      if (auto && !sizedFromHeap)
        sizeFromHeap();
      final long total = saturatingSum(reserved, bytes);
      if (total > limit)
        throw refusal(bytes, component, detail);
      if (sizedFromHeap)
        ensureAllocatable(total, bytes, component, detail);
    }

    /**
     * Takes back from the page cache what a working set of {@code total} bytes needs, and refuses the call when the cache
     * could not give it: the cache was counted in the budget, and holding its pages while allocating past the free heap is
     * the out-of-memory error the budget exists to prevent. The cache gives back less than it was counted for when other
     * readers emptied it meanwhile.
     */
    private void ensureAllocatable(final long total, final long estimatedBytes, final String component, final String detail) {
      reclaimPageCacheFor(total);
      if (total > allocatableLimit())
        throw new IllegalArgumentException(getName() + "(): " + component + " would need " + describe(estimatedBytes)
            + " bytes (" + detail + ")"
            + (reserved > 0 ? ", on top of the " + reserved + " bytes this call already reserved" : "")
            + ", more than the " + allocatableLimit() + " bytes the heap can give it: " + freeHeap
            + " bytes were free after the last collection and the page cache gave back " + cacheGivenBack() + " of the " + pageCache
            + " bytes it held. Set " + GlobalConfiguration.CYPHER_ALGO_MAX_WORKING_MEMORY.getKey() + " to raise the limit");
    }

    private IllegalArgumentException refusal(final long estimatedBytes, final String component, final String detail) {
      return new IllegalArgumentException(getName() + "(): " + component + " would need " + describe(estimatedBytes)
          + " bytes (" + detail + ")"
          + (reserved > 0 ? ", on top of the " + reserved + " bytes this call already reserved" : "")
          + ", more than the " + limit + " bytes allowed"
          + (auto && freeHeap >= 0 ?
          " (half of the " + freeHeap + " bytes of heap free after the last collection and the " + pageCache
              + " bytes of page cache)" : "")
          + ". Set " + GlobalConfiguration.CYPHER_ALGO_MAX_WORKING_MEMORY.getKey() + " to raise the limit");
    }

    /**
     * How many items of {@code bytesPerItem} this call may still reserve, or {@link Long#MAX_VALUE} when the
     * budget is disabled.
     * <p>
     * For a working set whose size is only known by walking the graph - {@code algo.mst}'s edge arrays are sized
     * by a count that takes a full traversal to obtain - this hands the walk its own stopping rule. The
     * alternative is to reserve once the count is known, which refuses exactly the same calls but only after
     * paying in full for a traversal it then throws away. The refusal itself still goes through
     * {@link #reserve}, so there is one place that decides and one shape of message, whichever end of the walk
     * it fires at.
     *
     * @param bytesPerItem estimated footprint of one item; a non-positive value means "no per-item cost"
     */
    public long capacityFor(final long bytesPerItem) {
      if (limit < 0 || bytesPerItem <= 0)
        return Long.MAX_VALUE;
      if (auto && !sizedFromHeap)
        sizeFromHeap();
      // Only what is free now: past the free heap, what the page cache already gave back. A walk that reaches the capacity asks
      // for more with extendCapacity(), which takes the cache back first, so nothing is allocated against cached pages
      return Math.max(0L, (allocatableLimit() - reserved) / bytesPerItem);
    }

    /**
     * For a walk that sizes its own working set by {@link #capacityFor}: it has reached {@code items} items of
     * {@code bytesPerItem}, the capacity it was given. Refuses the call when they do not fit the budget, with the message
     * {@link #reserve} gives, or when the page cache cannot give back what they need, and otherwise answers the new capacity,
     * at least {@code items}. Nothing is reserved: the walk reserves what it holds once it knows.
     */
    public long extendCapacity(final long items, final long bytesPerItem, final String component, final String detail) {
      if (limit < 0 || bytesPerItem <= 0)
        return Long.MAX_VALUE;
      final long estimate = saturatingProduct(items, bytesPerItem);
      final long total = saturatingSum(reserved, estimate);
      if (total > limit)
        throw refusal(estimate, component, detail);
      if (sizedFromHeap)
        ensureAllocatable(total, estimate, component, detail);
      return Math.max(items, capacityFor(bytesPerItem));
    }

    /** The ceiling a working set can grow to without holding a page the cache has not given back yet. */
    private long allocatableLimit() {
      if (!sizedFromHeap || freeHeap < 0)
        return limit;
      return Math.min(limit, Math.max(withoutReclaim, saturatingSum(freeHeap, cacheGivenBack()) / 2));
    }

    /**
     * A saturated estimate is reported as "over Long.MAX_VALUE" rather than as the ceiling itself: the figure
     * is no longer representable, and quoting it as if it were exact would misstate by an unknown amount.
     */
    private static String describe(final long estimatedBytes) {
      return estimatedBytes == Long.MAX_VALUE ? "over " + Long.MAX_VALUE : Long.toString(estimatedBytes);
    }
  }

  /**
   * Returns {@code 0 .. count - 1} ordered by ascending {@code weights[i]}, without boxing an index.
   * <p>
   * Kruskal's is the reason this exists: both places that run it - {@code algo.mst} over the edge count and
   * {@code algo.steinerTree} over the {@code t(t-1)/2} terminal pairs - need the edge indices in weight order,
   * and the only ready-made way to sort an index array by an external key is
   * {@code Arrays.sort(Integer[], Comparator)}. That costs 24 bytes per entry where the {@code int} it carries
   * occupies 4, plus a comparator call and two unboxings per comparison, and {@code algo.steinerTree}'s entry
   * count is quadratic in a terminal list the caller supplies: ~2M entries and ~48 MB of boxed
   * {@code Integer} at 2000 terminals. Here it is 8 bytes per entry - the index array and the merge scratch -
   * and a primitive comparison.
   * </p>
   * <p>
   * A bottom-up merge sort rather than a quicksort, for two reasons that both matter on this path: the keys are
   * user data, and a quicksort on an adversarially ordered key array degrades to O(n²) on inputs a caller
   * chooses; and merging is stable, so equal weights keep index order exactly as the {@code TimSort} behind
   * {@code Arrays.sort(Integer[], ...)} did. {@link Double#compare} is the comparison, so {@code NaN} and
   * {@code -0.0} order exactly as they did through the comparator.
   * </p>
   *
   * @param weights key per index; only the first {@code count} entries are read
   * @param count   number of indices to order
   */
  protected static int[] sortedIndexesByWeight(final double[] weights, final int count) {
    final int[] index = new int[count];
    for (int i = 0; i < count; i++)
      index[i] = i;
    if (count < 2)
      return index;

    final int[] scratch = new int[count];
    int[] from = index;
    int[] to = scratch;
    // Widths are stepped in long: at a count near Integer.MAX_VALUE the last doubling and the run bounds it
    // produces overflow int, and a negative bound silently skips the merge instead of failing.
    for (long width = 1; width < count; width <<= 1) {
      for (long lo = 0; lo < count; lo += width << 1) {
        final int left = (int) lo;
        final int mid = (int) Math.min(lo + width, count);
        final int end = (int) Math.min(lo + (width << 1), count);
        int a = left, b = mid, out = left;
        while (a < mid && b < end)
          // Take the left run unless the right one is strictly smaller: that is what makes the sort stable.
          to[out++] = Double.compare(weights[from[b]], weights[from[a]]) < 0 ? from[b++] : from[a++];
        while (a < mid)
          to[out++] = from[a++];
        while (b < end)
          to[out++] = from[b++];
      }
      final int[] swap = from;
      from = to;
      to = swap;
    }
    return from;
  }

  /**
   * Reduces an undirected adjacency to the neighbour sets of the simple graph it stands for, in place: each row is
   * sorted, and self-loops and repeated neighbours - parallel edges, and an edge stored in both directions - are
   * dropped.
   * <p>
   * Triangles and clustering are defined on that graph: three distinct, mutually adjacent vertices are one triangle
   * whatever the multiplicity or the direction of the edges between them, and a self-loop is no neighbour at all
   * (issue #10203). Counted on the raw {@code BOTH} adjacency instead, a self-loop makes a vertex its own neighbour
   * twice and every repeated neighbour is intersected once per copy. The CSR kernel
   * {@code GraphAlgorithms.localClusteringCoefficient} compacts its own merged adjacency the same way.
   * </p>
   * A row is trimmed only when something was dropped, so a graph that is already simple allocates nothing. The rows are
   * sorted in place, so they must belong to the caller: {@code GraphData.adjacency()} hands out copies, never the arrays of
   * a CSR view or of a cache.
   */
  protected static void toSimpleNeighbourSets(final int[][] adj, final WorkGuard guard) {
    for (int u = 0; u < adj.length; u++) {
      guard.checkPeriodically(u);
      final int[] row = adj[u];
      Arrays.sort(row);
      int write = 0;
      int last = -1; // node ids are non-negative, so -1 never matches
      for (final int v : row)
        if (v != u && v != last)
          row[write++] = last = v;
      if (write < row.length)
        adj[u] = Arrays.copyOf(row, write);
    }
  }

  /**
   * Reduces every row of {@code adj} to its distinct neighbours, sorted, in place: a parallel edge, or an edge stored in both
   * directions, leaves one entry, and a self-loop stays (a node is then among its own neighbours, as a neighbour set built from the
   * raw row holds it). The rows must belong to the caller, as for {@link #toSimpleNeighbourSets}; a row with nothing to drop is not
   * reallocated.
   */
  protected static void toDistinctNeighbours(final int[][] adj, final WorkGuard guard) {
    for (int u = 0; u < adj.length; u++) {
      guard.checkPeriodically(u);
      final int[] row = adj[u];
      Arrays.sort(row);
      int write = 0;
      for (int i = 0; i < row.length; i++)
        if (i == 0 || row[i] != row[i - 1])
          row[write++] = row[i];
      if (write < row.length)
        adj[u] = Arrays.copyOf(row, write);
    }
  }

  /**
   * The Batagelj-Zaversnik core decomposition, O(V + E) with a bucket sort: fills {@code core} with the core number of every node
   * when it is not null, and returns the nodes in the order they were peeled, lowest current degree first. That order is a
   * degeneracy ordering: each node has at most core-number-many neighbours peeled after it, which is what bounds the candidate sets
   * of a clique search started from it (issue #12173). The degree of a node is the length of its row.
   */
  protected static int[] degeneracyOrder(final int[][] adj, final int[] core) {
    return degeneracyOrder(adj, core, null);
  }

  /**
   * {@link #degeneracyOrder(int[][], int[])} with its working arrays (three of the node count, two of the highest degree) reserved
   * against {@code memory} before they are allocated, when it is not null. The returned order is one of them.
   */
  protected static int[] degeneracyOrder(final int[][] adj, final int[] core, final MemoryBudget memory) {
    if (memory != null) {
      int maxDegree = 0;
      for (final int[] row : adj)
        maxDegree = Math.max(maxDegree, row.length);
      memory.reserve(saturatingProduct(saturatingSum(3L * adj.length, 2L * (maxDegree + 1)), INT_BYTES),
          "the degeneracy order", adj.length + " nodes, highest degree " + maxDegree);
    }
    return peel(adj, core);
  }

  private static int[] peel(final int[][] adj, final int[] core) {
    final int n = adj.length;
    final int[] deg = new int[n];
    int maxDeg = 0;
    for (int i = 0; i < n; i++) {
      deg[i] = adj[i].length;
      if (deg[i] > maxDeg)
        maxDeg = deg[i];
    }

    // Bucket sort: bin[d] = number of vertices with degree d (then start offset)
    final int[] bin = new int[maxDeg + 1];
    for (int i = 0; i < n; i++)
      bin[deg[i]]++;
    int start = 0;
    for (int d = 0; d <= maxDeg; d++) {
      final int cnt = bin[d];
      bin[d] = start;
      start += cnt;
    }

    // vert[p] = vertex at sorted position p; pos[v] = position of vertex v
    final int[] vert = new int[n];
    final int[] pos = new int[n];
    final int[] binTmp = Arrays.copyOf(bin, bin.length);
    for (int i = 0; i < n; i++) {
      pos[i] = binTmp[deg[i]];
      vert[pos[i]] = i;
      binTmp[deg[i]]++;
    }

    for (int i = 0; i < n; i++) {
      final int v = vert[i];
      final int coreV = deg[v];
      if (core != null)
        core[v] = coreV;
      for (final int u : adj[v]) {
        if (deg[u] > coreV) {
          final int du = deg[u];
          final int pw = bin[du]; // first vertex in bucket du
          final int pu = pos[u];
          if (pu != pw) {
            final int w = vert[pw];
            vert[pu] = w;
            vert[pw] = u;
            pos[w] = pu;
            pos[u] = pw;
          }
          bin[du]++;
          deg[u]--;
        }
      }
    }
    return vert;
  }

  /**
   * Counts the triangles every node belongs to, over the sorted neighbour sets {@link #toSimpleNeighbourSets} builds.
   * <p>
   * The forward technique: a triangle {@code u < v < w} is found exactly once, from its lowest edge {@code (u, v)}, by
   * a sorted merge of the two rows past {@code v}, and credited to its three vertices. No memory beyond the result,
   * where a neighbour bit matrix costs {@code n²/8} bytes. One node's turn costs the sum of its higher neighbours' row
   * lengths, so a supernode's turn is long enough to want the check unthrottled (issue #6302).
   * </p>
   */
  protected static long[] countTriangles(final int[][] adj, final WorkGuard guard) {
    final int n = adj.length;
    final long[] triangles = new long[n];
    for (int u = 0; u < n; u++) {
      guard.check();
      final int[] nu = adj[u];
      // A row holds neither its own node nor duplicates, so the binary search always answers an insertion point
      for (int k = -Arrays.binarySearch(nu, u) - 1; k < nu.length; k++) {
        final int v = nu[k];
        final int[] nv = adj[v];
        int iu = k + 1;
        int iv = -Arrays.binarySearch(nv, v) - 1;
        while (iu < nu.length && iv < nv.length) {
          final int a = nu[iu];
          final int b = nv[iv];
          if (a < b)
            iu++;
          else if (a > b)
            iv++;
          else {
            triangles[u]++;
            triangles[v]++;
            triangles[a]++;
            iu++;
            iv++;
          }
        }
      }
    }
    return triangles;
  }

  /**
   * Creates the {@link MemoryBudget} of one algorithm call, carrying
   * {@link GlobalConfiguration#CYPHER_ALGO_MAX_WORKING_MEMORY}.
   */
  protected MemoryBudget newMemoryBudget(final Database db) {
    return newMemoryBudget(db, HeapUsage::conservativeAvailableHeapBytes);
  }

  /**
   * {@link #newMemoryBudget(Database)} sized, when automatic, from {@code freeHeapReading} instead of the live heap: the seam a
   * test of the sizing policy drives with a fixed reading, so its verdict never depends on what the JVM running it holds
   * (issue #11030). A negative reading is an unknown one.
   */
  MemoryBudget newMemoryBudget(final Database db, final LongSupplier freeHeapReading) {
    final long configured = db.getConfiguration().getValueAsLong(GlobalConfiguration.CYPHER_ALGO_MAX_WORKING_MEMORY);
    if (configured != 0)
      return new MemoryBudget(configured, false, freeHeapReading);
    // 0: sized from the heap the call can get, never below the fixed budget it replaces (issue #11011)
    return new MemoryBudget(fixedBudgetFloor(), true, freeHeapReading);
  }

  /**
   * How many bytes of page cache an automatic budget must give up before a working set of {@code total} bytes is allocated:
   * the budget lets a call take half of the free heap plus the cache, so past {@code withoutReclaim} the call holds pages
   * the collector cannot take, and the cache must shrink until twice the working set fits the free heap and what it gave up.
   * {@code alreadyReclaimed} is how much smaller the cache is than when the budget was sized, negative when it grew: the
   * growth is given back too before it counts.
   *
   * @return the bytes still to reclaim, 0 when none
   */
  static long pageCacheToReclaim(final long total, final long freeHeap, final long withoutReclaim, final long alreadyReclaimed) {
    if (total <= withoutReclaim || freeHeap < 0)
      return 0L;
    return Math.max(0L, saturatingProduct(total, 2) - freeHeap - alreadyReclaimed);
  }

  /**
   * The floor of an automatic budget, and the fixed budget that used to be the default: one eighth of the maximum heap, never
   * below 64MB, and 64MB when the heap is unbounded.
   */
  static long fixedBudgetFloor() {
    final long maxHeap = HeapUsage.maxHeapBytes();
    if (maxHeap == Long.MAX_VALUE)
      return MIN_WORKING_MEMORY;
    return Math.max(MIN_WORKING_MEMORY, maxHeap / 8);
  }

  /** Multiplies two non-negative longs, saturating at {@link Long#MAX_VALUE} instead of wrapping. */
  protected static long saturatingProduct(final long a, final long b) {
    try {
      return Math.multiplyExact(a, b);
    } catch (final ArithmeticException e) {
      return Long.MAX_VALUE;
    }
  }

  /**
   * Adds two non-negative longs, saturating at {@link Long#MAX_VALUE} instead of wrapping.
   * <p>
   * The companion to {@link #saturatingProduct(long, long)}, and required wherever a footprint estimate mixes the
   * two: a saturated product plus a per-row overhead wraps to a large <em>negative</em> number, and a negative
   * estimate passes {@link MemoryBudget#reserve} unconditionally - the budget check would be silently disabled by
   * exactly the input it exists to refuse. No current caller can reach that (every estimate here is bounded by an
   * {@code int}-sized count), so this closes the shape rather than an instance.
   * </p>
   */
  protected static long saturatingSum(final long a, final long b) {
    try {
      return Math.addExact(a, b);
    } catch (final ArithmeticException e) {
      return Long.MAX_VALUE;
    }
  }

  /**
   * Narrows a {@code long} entry count to {@code int}, refusing rather than wrapping when it does not fit.
   * <p>
   * {@code GraphData.weightedAdjacency()}'s {@code totalEntries} is summed in {@code long} precisely so a graph
   * whose edge count exceeds {@link Integer#MAX_VALUE} is caught here, at the one point a caller narrows it to
   * size its own flat {@code int[]}/{@code double[]} edge arrays (issue #6721 review) - rather than silently
   * wrapping to a small or negative value that then either passes a downstream {@code memory.reserve()} check it
   * should have failed, or surfaces many calls later as a confusing {@code NegativeArraySizeException}, the same
   * shape issue #6289's siblings ({@link AlgoNode2Vec}, {@link AlgoRandomWalk}, {@link AlgoSteinerTree}) already
   * guard the same way for their own knob-derived counts.
   *
   * @param procedureName the calling procedure's {@link #getName()}, for the exception message
   * @param nodeCount     the graph's node count, for the exception message
   * @param totalEntries  the entry count to narrow
   */
  protected static int checkedEdgeCount(final String procedureName, final int nodeCount, final long totalEntries) {
    if (totalEntries > Integer.MAX_VALUE)
      throw new IllegalArgumentException(procedureName + "(): " + nodeCount + " nodes make " + totalEntries
          + " edge entries, more than the " + Integer.MAX_VALUE + " a Java array can hold");
    return (int) totalEntries;
  }

  /**
   * Refuses the edge weights of an algorithm that distributes or sums them (rank shares, weighted degrees, cut weights)
   * when one of them is negative, NaN or infinite. One such weight does not make a wrong answer for one node: it reaches
   * every total it is summed into and from there every result, so {@code algo.pagerank} answered NaN for every node,
   * {@code algo.louvain} a NaN modularity, and {@code algo.maxKCut} an infinite cut, or none at all, without an error
   * (issue #12957). The weighted path finders skip such an edge instead (issue #9443), since leaving an edge out of a path
   * is a meaningful answer; leaving it out of a distribution is not.
   * <p>
   * Called only for a caller-named weight property: the unit weights of an unweighted call are valid by construction.
   * One pass over the arrays already built, nothing allocated.
   *
   * @param adjacency      the weighted adjacency the algorithm is about to run on
   * @param weightProperty the edge property the weights were read from, for the exception message
   * @param guard          checkpoint for the pass, which visits every edge entry of the graph
   */
  protected void requireFiniteNonNegativeWeights(final GraphData.WeightedAdjacency adjacency, final String weightProperty,
      final WorkGuard guard) {
    final double[][] weights = adjacency.weights();
    for (int i = 0; i < weights.length; i++) {
      guard.checkPeriodically(i);
      for (final double w : weights[i])
        // NaN fails both comparisons, so it is caught by the isFinite test; -0.0 is not below 0.0 and is accepted as 0
        if (w < 0.0 || !Double.isFinite(w))
          throw new IllegalArgumentException(
              getName() + "(): the edge weights of '" + weightProperty + "' must be finite and non-negative, got " + w);
    }
  }

  /**
   * Edge weights, and the factor they were multiplied by to be in them.
   *
   * @param weights the weights an algorithm runs on: the ones it was given, or a scaled copy of them
   * @param scale   the power of two every weight was multiplied by, 1.0 when they are the weights it was given
   */
  protected record ScaledWeights(double[][] weights, double scale) {
  }

  /**
   * The edge weights of an algorithm that sums them, so that the sum of all of them stays within {@code limit}: the weights as
   * they are when it already does, and otherwise a copy of them all multiplied by one power of two (issue #13634).
   * <p>
   * {@link #requireFiniteNonNegativeWeights} refuses a weight a double cannot hold, but finite weights can still SUM to more
   * than one holds (1e308 on two edges of one node), and from that Infinity on {@code algo.louvain} answered a NaN modularity
   * and {@code algo.maxKCut} an infinite cut, or a partition its overflowing gains could not tell apart, without an error.
   * Both answer the same partition at any common scale of the weights, and a power of two changes no digit of any of them:
   * every sum, product and quotient of the scaled weights is the one of the weights given, times a power of two, exactly
   * (only a weight some 2^1500 times smaller than the largest one could lose digits, to the subnormal range).
   * <p>
   * One pass over the weights, allocation-free, when their sum is within the limit, which is every graph but those this
   * exists for. The copy is charged to the call's budget.
   *
   * @param weights the weights, finite and non-negative ({@link #requireFiniteNonNegativeWeights})
   * @param limit   what the sum of all of them, both ends of every edge counted, must not exceed
   * @param memory  the call's budget, charged with the copy when one is made
   * @param guard   checkpoint for the passes, which visit every edge entry of the graph
   */
  protected ScaledWeights weightsSummingWithin(final double[][] weights, final double limit, final MemoryBudget memory,
      final WorkGuard guard) {
    double sum = 0.0;
    double max = 0.0;
    long entries = 0;
    for (int i = 0; i < weights.length; i++) {
      guard.checkPeriodically(i);
      for (final double w : weights[i]) {
        sum += w;
        if (w > max)
          max = w;
      }
      entries += weights[i].length;
    }
    if (sum <= limit)
      return new ScaledWeights(weights, 1.0);

    final double scale = powerOfTwoScale(max, entries, limit);
    memory.reserve(saturatingSum(saturatingProduct(weights.length, MATRIX_ROW_OVERHEAD_BYTES), saturatingProduct(entries, DOUBLE_BYTES)),
        "the scaled edge weights", weights.length + " nodes, " + entries + " edge entries");
    final double[][] scaled = new double[weights.length][];
    for (int i = 0; i < weights.length; i++) {
      guard.checkPeriodically(i);
      final double[] row = weights[i];
      final double[] scaledRow = new double[row.length];
      for (int j = 0; j < row.length; j++)
        scaledRow[j] = row[j] * scale;
      scaled[i] = scaledRow;
    }
    return new ScaledWeights(scaled, scale);
  }

  /**
   * The power of two that brings the sum of {@code entries} non-negative weights, none above {@code maxWeight}, below
   * {@code limit}, with a bit of headroom for the rounding of the sum. {@code maxWeight} must be positive.
   */
  protected static double powerOfTwoScale(final double maxWeight, final long entries, final double limit) {
    // entries < 2^countBits, so the scaled sum is below entries * 2^(exponent(limit) - countBits - 1) < 2^(exponent(limit) - 1)
    final int countBits = 64 - Long.numberOfLeadingZeros(Math.max(1L, entries));
    return Math.scalb(1.0, Math.getExponent(limit) - Math.getExponent(maxWeight) - countBits - 2);
  }

  /**
   * Creates a {@link WorkGuard} sharing this command's {@link GlobalConfiguration#COMMAND_TIMEOUT} deadline.
   * <p>
   * The knobs that drive the CPU-bound loops of the algorithm procedures ({@code iterations}, {@code restarts},
   * {@code simulations}, {@code walksPerNode}, ...) multiply time rather than a single allocation, and for time
   * there is no honest ceiling to pick: how long a run may legitimately take is a property of the graph, the
   * hardware and the caller's patience, not of the parameter. So a large value is not forbidden, it is made
   * abortable.
   */
  protected WorkGuard newWorkGuard(final CommandContext context) {
    return WorkGuard.forCommand(context, getName() + "()");
  }

  /** @see GraphEngine#getAllVertices(Database, String[]) */
  protected Iterator<Vertex> getAllVertices(final Database db, final String[] nodeLabels) {
    return GraphEngine.getAllVertices(db, nodeLabels);
  }

  /**
   * Loads the vertices the call will work over as the RIDs that number them, charging each one to the call's budget as it arrives.
   * <p>
   * The graph is the first allocation of every procedure in this package and the one no budget priced: a call could be refused for a
   * 64 MB matrix having already allocated a multi-gigabyte graph to measure it against, and a call that was accepted held that graph
   * for its whole duration with the budget none the wiser (issue #6317).
   * <p>
   * Nothing but the RID of a vertex is kept (issue #12554). The call used to hold every vertex it loaded as a record object, and a boxed
   * map from RID to node beside them, and that is what went unpriced: two calls at once ran out of memory with each of them having
   * reserved a tenth of what it held. The node numbers are the ids of the {@link NodeIdMapping}, which is the scan order: type by type,
   * bucket by bucket, position by position. A vertex is read again when a call asks for it ({@link GraphData#getVertex}), and its edges
   * are read without loading it ({@link GraphData#adjacency}).
   * <p>
   * The bound is carried by the walk rather than by a reservation made once the count is known. Both refuse the same calls, but a check
   * afterwards first pays in full for a traversal it will throw away - the same argument {@code algo.mst} settled the same way in issue
   * #6300. The refusal itself still goes through {@link MemoryBudget#reserve}, so there is one place that decides and one shape of
   * message.
   *
   * @param db         the database
   * @param nodeLabels vertex type filter (null = all types)
   * @param memory     the call's budget
   */
  protected NodeIdMapping loadVertexIds(final Database db, final String[] nodeLabels, final MemoryBudget memory) {
    long maxVertices = memory.capacityFor(LOADED_NODE_BYTES);
    final NodeIdMapping ids = new NodeIdMapping(4);
    final Schema schema = db.getSchema();
    final Iterator<Vertex> iter = getAllVertices(db, nodeLabels);
    long loaded = 0;
    int lastBucketId = -1;
    int lastBucketIdx = -1;
    // The slots of the array of the bucket being read, and the nodes it holds: the table doubles it when a bucket holds more than was
    // counted. And the slots of every array the table holds, the unused ones of the buckets before included: what is on the heap
    int bucketCapacity = 0;
    int bucketLoaded = 0;
    long allocatedSlots = 0;
    while (iter.hasNext()) {
      if (loaded >= maxVertices)
        maxVertices = memory.extendCapacity(loaded + 1L, LOADED_NODE_BYTES, "the loaded graph", "at least " + (loaded + 1) + " nodes");
      if (loaded >= MAX_LOADED_NODES)
        throw new IllegalArgumentException(
            getName() + "(): the database has more than the " + MAX_LOADED_NODES + " nodes a Java array can number");
      final Vertex vertex = iter.next();
      final RID rid = vertex.getIdentity();
      if (rid.getBucketId() != lastBucketId) {
        lastBucketId = rid.getBucketId();
        // Sized from what the bucket holds, within what the budget allows: the table is not grown by doubling and copied while it fills,
        // and a bucket with a few vertices holds an array of a few slots, so the 16 bytes a node is priced at cover what the table
        // takes whatever the number of buckets. What the budget allows is counted in the slots the table already holds, not in the
        // nodes read: the arrays of the buckets before keep the slots they did not use, so a count that is too high on each of many
        // buckets cannot add up to many times the budget. The new array is asked about beside them before it is allocated
        bucketCapacity = (int) Math.min(Math.max(bucketCount(schema, lastBucketId), 1L), Math.max(1L, maxVertices - allocatedSlots));
        memory.checkRoom(saturatingProduct(saturatingSum(allocatedSlots, bucketCapacity), LONG_BYTES), "the loaded graph",
            "a bucket counted as " + bucketCapacity + " nodes");
        bucketLoaded = 0;
        allocatedSlots += bucketCapacity;
        lastBucketIdx = ids.registerBucket(lastBucketId, vertex.getTypeName(), bucketCapacity);
      } else if (bucketLoaded == bucketCapacity) {
        // The bucket holds more than its count said (a commit appended to it meanwhile): the table doubles its array, copying it while
        // the old one is still held. What is on the heap then is every array the table holds, the slots the buckets before did not use
        // included, and the double of this one, none of it reserved yet, and the call is refused before the copy when that does not fit
        final long grown = 2L * bucketCapacity;
        memory.checkRoom(saturatingProduct(saturatingSum(allocatedSlots, grown), LONG_BYTES), "the loaded graph",
            "a bucket of more than " + bucketCapacity + " nodes");
        allocatedSlots += grown - bucketCapacity;
        bucketCapacity = (int) Math.min(grown, MAX_LOADED_NODES);
      }
      ids.addNode(lastBucketIdx, rid.getPosition());
      bucketLoaded++;
      loaded++;
    }
    memory.reserve(saturatingProduct(loaded, LOADED_NODE_BYTES), "the loaded graph", loaded + " nodes");
    // compact() copies the nodes of each bucket into an array of its own while the arrays of the table are still held: the 16 bytes a node
    // is priced at cover both when the arrays hold no more than the nodes, and the slots they hold beyond them are asked about here,
    // reserving nothing
    if (allocatedSlots > loaded)
      memory.checkRoom(saturatingProduct(allocatedSlots - loaded, LONG_BYTES), "the loaded graph",
          "a table of " + allocatedSlots + " slots for " + loaded + " nodes");
    ids.compact();
    return ids;
  }

  /**
   * What a bucket holds, as a hint to size the table of the loaded graph by: a count that is stale only makes the table grow by doubling.
   * A method of its own so that a test can say a count that is wrong.
   */
  long bucketCount(final Schema schema, final int bucketId) {
    final Bucket bucket = schema.getBucketByIdIfExists(bucketId);
    return bucket != null ? Math.min(bucket.count(), MAX_LOADED_NODES) : 0L;
  }

  /** @see GraphEngine#neighborRid(Edge, RID, Vertex.DIRECTION) */
  protected RID neighborRid(final Edge edge, final RID sourceRid, final Vertex.DIRECTION dir) {
    return GraphEngine.neighborRid(edge, sourceRid, dir);
  }

  /** @see GraphEngine#parseDirection(String) */
  protected Vertex.DIRECTION parseDirection(final String dir) {
    return GraphEngine.parseDirection(dir);
  }

  /**
   * Resolves a {@code direction} config value: {@code absent} when the value is absent or null, otherwise one of OUT, IN or
   * BOTH (any case). Anything else is refused rather than coerced, since the three answer genuinely different questions:
   * {@code 'INCOMING'} is what someone reaching for IN types, and coercing it would answer a question the caller did not ask
   * with a plausible-looking result. The default is the procedure's to choose, because they differ: the rank procedures push
   * rank along stored edges (OUT), the community procedures read both sides (BOTH).
   */
  protected Vertex.DIRECTION extractDirection(final Object value, final Vertex.DIRECTION absent) {
    if (value == null)
      return absent;
    if (!(value instanceof String s))
      throw new IllegalArgumentException(getName() + "(): direction must be a string, one of OUT, IN or BOTH, got " + value);
    try {
      return GraphEngine.parseDirection(s);
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException(getName() + "(): " + e.getMessage(), e);
    }
  }

  /**
   * Finds a {@link GraphTraversalProvider} suitable for graph algorithms.
   * When {@code relTypes} is null (whole-graph algorithms like PageRank, WCC, LCC), accepts any
   * ready provider that covers every edge type and every vertex type, the same terms as the
   * exact-match lookup: a view over a subset of the vertex types would run the algorithm on part
   * of the graph and answer as if it were the whole.
   * <p>
   * The provider is {@linkplain GraphTraversalProvider#pinned() pinned}: an algorithm asks it which nodes are live, then their
   * neighbours, then the RID of each, and a view rebuilt between two of those questions numbers its nodes afresh, so the later
   * answers would name other vertices (issue #10350). Pinned for the statement when it opened a scope, so the vertices the
   * procedure yields carry ids the rest of the query reads in the same snapshot (issue #10415).
   *
   * @param db       the database
   * @param relTypes edge types to filter by (null = any provider)
   * @param context  the command context whose timeout bounds the wait for a restoring view; may be null
   */
  protected GraphTraversalProvider findProvider(final Database db, final String[] relTypes, final CommandContext context) {
    final GraphTraversalProvider provider = findReadyProvider(db, relTypes);
    if (provider != null)
      return GraphViewPins.pin(context, provider);
    // The first isReady() above dispatches a view's deferred restore-from-disk and answers false for that call (#6641),
    // so the first whole-graph call after a reopen would take the record-by-record scan, which costs far more than the
    // restore it did not wait for (#9220). Wait for the views that cover the request and are restoring, within the
    // configured budget and the command's own timeout, then ask again. A view that is only rebuilding after a commit is
    // not a restore and is never waited for.
    final long awaitMs = db.getConfiguration().getValueAsLong(GlobalConfiguration.GAV_ALGO_RESTORE_AWAIT_TIMEOUT);
    if (awaitMs <= 0)
      return null;
    final WorkGuard guard = WorkGuard.forCommand(context, getName() + "()");
    GraphTraversalProviderRegistry.awaitRestoring(db, relTypes, awaitMs, guard::check);
    // Ask again whatever the wait reported: the restore runs on another thread and can finish between the first lookup
    // and the moment the wait samples it. It then has nothing to wait for, yet the view is ready, and answering null
    // here would send this call down the record-by-record path anyway. The lookup is a few volatile reads.
    final GraphTraversalProvider restored = findReadyProvider(db, relTypes);
    return GraphViewPins.pin(context, restored);
  }

  private GraphTraversalProvider findReadyProvider(final Database db, final String[] relTypes) {
    // Try exact match first (covers all requested types)
    // Without the registry's own wait: this caller waits for the restore with the command's abort check, within its own budget
    final GraphTraversalProvider provider = GraphTraversalProviderRegistry.findProviderWithoutWaiting(db, relTypes);
    if (provider != null && provider.coversVertexType(null))
      return provider;

    // For whole-graph algorithms (null/empty relTypes), accept any ready provider that covers
    // all edge types and all vertex types, the terms of the exact match above. A partial-coverage
    // provider would silently produce wrong results (issue #9240).
    if (relTypes != null && relTypes.length != 0)
      return null;
    // A view serves the committed graph only: refused while this transaction holds changes, as the registry lookup above
    if (GraphTraversalProviderRegistry.isWithheld(db))
      return null;
    // Coverage checked before readiness: coversEdgeType() is a pure config check, while a
    // GraphAnalyticalView's isReady() (see #6641) dispatches its deferred restore-from-disk as a
    // side effect when one is pending. Checking coverage first means a whole-graph algorithm only
    // ever pays that cost for a provider it could actually use, not for every registered one -
    // otherwise this loop would eagerly resolve every other view's deferred restore too, same
    // regression GraphTraversalProviderRegistry.findProvider() was fixed against.
    final Iterator<GraphTraversalProvider> iterator = GraphTraversalProviderRegistry.getProviders(db).iterator();
    GraphTraversalProvider found = null;
    while (found == null && iterator.hasNext()) {
      final GraphTraversalProvider p = iterator.next();
      // Only a view the user may read all of, as the registry lookup above selects one
      if (p.coversEdgeType(null) && p.coversVertexType(null) && GraphTraversalProviderRegistry.isReadableByCurrentUser(db, p)
          && p.isReady())
        found = p;
    }
    return found;
  }

  /**
   * Builds an adjacency list (int[][]) from a {@link GraphTraversalProvider}'s CSR structure.
   * Each {@code result[i]} contains the dense neighbor IDs for node {@code i} in the given direction.
   */
  protected int[][] buildAdjacencyFromProvider(final GraphTraversalProvider provider, final Vertex.DIRECTION dir,
      final String[] relTypes) {
    // The ID space, not the live count: the two differ for a provider that leaves holes behind deleted nodes,
    // and sizing from the count would leave the highest live nodes out of the adjacency and let a neighbour id
    // index past the end of it (issue #6792).
    final int n = provider.getNodeIdUpperBound();
    final int[][] adj = new int[n][];
    for (int i = 0; i < n; i++)
      adj[i] = provider.getNeighborIds(i, dir, relTypes);
    return adj;
  }

  /**
   * Loads the graph structure, using CSR-backed adjacency from a {@link GraphTraversalProvider}
   * when available, otherwise falling back to OLTP (vertex/edge iteration).
   * <p>
   * Algorithms replace their manual vertex loading + {@code buildAdjacencyList()} calls with:
   * <pre>
   *   final GraphData graph = loadGraph(db, null, relTypes);
   *   final int[][] adj = graph.adjacency(Vertex.DIRECTION.OUT);
   *   // ... algorithm using adj[i] ...
   *   result.setProperty("node", graph.getVertex(i));
   * </pre>
   *
   * @param db         the database
   * @param nodeLabels vertex type filter (null = all types)
   * @param relTypes   edge type filter (null = all types)
   */
  protected GraphData loadGraph(final Database db, final String[] nodeLabels, final String[] relTypes) {
    return loadGraph(db, nodeLabels, relTypes, null);
  }

  protected GraphData loadGraph(final Database db, final String[] nodeLabels, final String[] relTypes,
      final CommandContext context) {
    final MemoryBudget memory = newMemoryBudget(db);
    if (nodeLabels == null || nodeLabels.length == 0) {
      final GraphTraversalProvider provider = findProvider(db, relTypes, context);
      if (provider != null) {
        if (context != null)
          context.setVariable(CommandContext.CSR_ACCELERATED_VAR, true);
        // A Graph Analytical View is shared, pre-built state this call neither allocates nor frees, so its own
        // footprint is not the call's to price. What is the call's is the copy adjacency() takes out of it, and
        // that is reserved there.
        //
        // Wrapped so that the node ids reaching the fifty-odd procedures built on GraphData are the compact
        // 0..nodeCount space they all assume. A view holding overlay deletions does not renumber, so its ids
        // have holes in them; renumbering here once means no procedure has to size an array from the id bound
        // and then remember to skip the holes in it, and every procedure written before overlays existed is
        // correct in front of one (issue #6792). wrap() is a no-op for a compact id space.
        final GraphTraversalProvider dense = DenseNodeIdProvider.wrap(provider);
        return new GraphData(dense, dense.getNodeIdUpperBound(), memory, incomingSideContext(db, context));
      }
    }
    return new GraphData(loadVertexIds(db, nodeLabels, memory), db, memory, incomingSideContext(db, context));
  }

  /**
   * {@link #loadGraph} from the records alone, whatever view is registered: for a call that found the view does not hold a
   * node it needs (a source vertex created after the view's last build) and has to answer over the current graph instead.
   */
  protected GraphData loadGraphFromRecords(final Database db, final String[] nodeLabels, final CommandContext context) {
    final MemoryBudget memory = newMemoryBudget(db);
    return new GraphData(loadVertexIds(db, nodeLabels, memory), db, memory, incomingSideContext(db, context));
  }

  /**
   * The context a walk of the records reads the incoming side of the unidirectional edge types through (issue #8629):
   * the call's own, so its scans are shared with the rest of the query, or a context of its own for a caller that has
   * none.
   */
  protected static CommandContext incomingSideContext(final Database db, final CommandContext context) {
    if (context != null)
      return context;
    final BasicCommandContext own = new BasicCommandContext();
    own.setDatabase(db);
    return own;
  }

  /**
   * About how many adjacency entries a walk of {@code maxDepth} hops reads at {@code meanDegree} entries per node: the
   * geometric sum of the hops, saturating. {@link Long#MAX_VALUE} for an unbounded walk or an unknown degree, which then
   * reads the whole graph or does not know better. What a walk that reads the nodes it reaches (BFS, DFS) hands
   * {@link GraphData#neighborViewForVisits} to decide between a packed neighbour view and a read per node (issues #10539,
   * #10580).
   */
  protected static long expectedVisits(final double meanDegree, final int maxDepth) {
    if (maxDepth == Integer.MAX_VALUE || !(meanDegree >= 0))
      return Long.MAX_VALUE;
    if (maxDepth <= 0)
      return 0;
    // At most one entry per hop below a mean of one, then the closed form of the geometric sum: no loop over the hops,
    // which a caller sets
    final double total = meanDegree <= 1.0 ?
        maxDepth :
        meanDegree * (Math.pow(meanDegree, maxDepth) - 1.0) / (meanDegree - 1.0);
    return total >= Long.MAX_VALUE || Double.isNaN(total) ? Long.MAX_VALUE : (long) total;
  }

  /**
   * The edges of {@code vertex} in {@code direction} over {@code edgeTypes} (all when null or empty), completed with the
   * incoming edges of the unidirectional types among them (issue #8629): an algorithm asks about the graph, not about
   * what a vertex happens to store, and answers the same whichever way an edge type is stored.
   */
  protected static Iterable<Edge> edgesOf(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    final String[] types = edgeTypes != null ? edgeTypes : NO_EDGE_TYPES;
    return () -> IncomingEdgeLookup.getEdges(context, vertex, direction, types);
  }

  /**
   * Opens the {@link Neighbourhood} of a call that reads a few vertices and their neighbourhoods (issue #12176): over the Graph
   * Analytical View that covers {@code relTypes} when there is one and it holds every vertex in {@code anchors}, otherwise over the
   * records, read on demand. Never loads the whole graph.
   *
   * @param anchors the vertices the call starts from: a view built before one of them was created cannot answer for it, and the call
   *                then reads the records, which can
   */
  protected Neighbourhood openNeighbourhood(final Database db, final String[] relTypes, final CommandContext context,
      final RID... anchors) {
    final MemoryBudget memory = newMemoryBudget(db);
    final GraphTraversalProvider provider = findProvider(db, relTypes, context);
    if (provider != null) {
      final GraphTraversalProvider dense = DenseNodeIdProvider.wrap(provider);
      boolean holdsAnchors = true;
      for (final RID anchor : anchors)
        if (dense.getNodeId(anchor) < 0) {
          holdsAnchors = false;
          break;
        }
      if (holdsAnchors) {
        if (context != null)
          context.setVariable(CommandContext.CSR_ACCELERATED_VAR, true);
        return new Neighbourhood(dense, null, relTypes, memory);
      }
    }
    // Charged as the rows are read, before what they hold is allocated: a supernode's row is refused while it is being read
    final LocalAdjacency local = new LocalAdjacency((DatabaseInternal) db, relTypes, incomingSideContext(db, context),
        bytes -> memory.reserve(bytes, "the neighbourhood rows", "rows read on demand, " + bytes + " bytes more"));
    return new Neighbourhood(null, local, relTypes, memory);
  }

  /**
   * The neighbourhoods of the vertices a call actually reads, numbered as node ids, for the procedures that ask about one or two
   * vertices and the vertices one or two hops away (issue #12176): a random walk, the link-prediction scores. Each row is read
   * once, kept, and charged to the call's budget when it is read, so a call costs the rows it reads rather than the adjacency of
   * the whole database.
   * <p>
   * Backed by a Graph Analytical View, a row is the view's row of the node; backed by the records, it is what the row of the same
   * vertex in the whole-database adjacency holds (see {@link LocalAdjacency}), and node ids are handed out as vertices are met. Either
   * way the ids mean nothing outside the call: an answer that lists several nodes orders them by RID, which both backings agree on.
   */
  protected static final class Neighbourhood {
    // ONE ROW, ITS MAP ENTRY AND ITS NODE: WHAT A VIEW-BACKED ROW COSTS BESIDES ITS ENTRIES
    private static final long ROW_BYTES = MATRIX_ROW_OVERHEAD_BYTES + 32L;

    private final GraphTraversalProvider provider;
    private final LocalAdjacency         local;
    private final String[]               relTypes;
    private final MemoryBudget           memory;
    // THE ROWS READ FROM THE VIEW, ONE MAP PER DIRECTION (BY ORDINAL), CREATED ON FIRST USE
    @SuppressWarnings("unchecked")
    private final Map<Integer, int[]>[]  viewRows = new Map[3];
    // THE NUMBER OF DISTINCT NEIGHBOURS OF THE NODES ASKED, ONE MAP PER DIRECTION (BY ORDINAL), CREATED ON FIRST USE
    private final IntIntHashMap[]        distinctDegrees = new IntIntHashMap[3];

    private Neighbourhood(final GraphTraversalProvider provider, final LocalAdjacency local, final String[] relTypes,
        final MemoryBudget memory) {
      this.provider = provider;
      this.local = local;
      this.relTypes = relTypes;
      this.memory = memory;
    }

    /** The budget this call is spending. */
    public MemoryBudget memory() {
      return memory;
    }

    /** Whether the rows come from a Graph Analytical View. */
    public boolean isCSRBacked() {
      return provider != null;
    }

    /** The node id of the vertex {@code rid}, -1 when the graph holds no such vertex. */
    public int nodeOf(final RID rid) {
      return provider != null ? provider.getNodeId(rid) : local.nodeOf(rid);
    }

    /** The RID of node {@code node}; null for a node of a view whose vertex went away. */
    public RID ridOf(final int node) {
      return provider != null ? provider.getRID(node) : local.ridOf(node);
    }

    /**
     * The neighbours of {@code node} in {@code direction}, repetitions and self-loops included, as the row of the node in
     * {@link GraphData#adjacency} lists them. The array is shared: do not modify it.
     */
    public int[] neighbors(final int node, final Vertex.DIRECTION direction) {
      if (provider == null)
        return local.row(node, direction);
      Map<Integer, int[]> rows = viewRows[direction.ordinal()];
      if (rows == null) {
        rows = new HashMap<>();
        viewRows[direction.ordinal()] = rows;
      }
      int[] row = rows.get(node);
      if (row == null) {
        row = provider.getNeighborIds(node, direction, relTypes);
        memory.reserve(saturatingSum(ROW_BYTES, saturatingProduct(row.length, INT_BYTES)), "the neighbourhood rows",
            "1 row of " + row.length + " entries");
        rows.put(node, row);
      }
      return row;
    }

    /**
     * The distinct neighbours of {@code node} in {@code direction}, sorted: {@link #neighbors} without the repetitions a parallel or
     * a reciprocal relationship makes, the neighbour set a similarity or a link-prediction score is defined on (issue #12934). A
     * self-loop is the node itself, once. The array belongs to the caller, and is reserved against the call's budget before it is
     * allocated.
     */
    public int[] distinctNeighbors(final int node, final Vertex.DIRECTION direction) {
      final int[] row = neighbors(node, direction);
      memory.reserve(saturatingSum(ROW_BYTES, saturatingProduct(row.length, INT_BYTES)), "the neighbourhood rows",
          "1 sorted copy of a row of " + row.length + " entries");
      final int[] sorted = row.clone();
      final int size = sortDistinct(sorted);
      if (size == sorted.length)
        return sorted;
      // The compact copy lives beside the sorted one until it is returned: room for it is checked, its entries are already reserved
      memory.checkRoom(saturatingProduct(size, INT_BYTES), "the neighbourhood rows", "1 row of " + size + " distinct entries");
      return Arrays.copyOf(sorted, size);
    }

    /**
     * How many distinct neighbours {@code node} has in {@code direction}: the size of {@link #distinctNeighbors}, kept per node as one
     * int, so a degree asked again (a common neighbour of many candidates, the row of a candidate) costs neither a row nor a sort.
     */
    public int distinctDegree(final int node, final Vertex.DIRECTION direction) {
      IntIntHashMap degrees = distinctDegrees[direction.ordinal()];
      if (degrees == null) {
        degrees = new IntIntHashMap();
        distinctDegrees[direction.ordinal()] = degrees;
      }
      int degree = degrees.get(node, -1);
      if (degree < 0) {
        final int[] row = neighbors(node, direction);
        if (row.length < 2)
          degree = row.length;
        else {
          // The sorted copy lives only while it is counted: room for it is checked, and only the count is kept
          memory.checkRoom(saturatingProduct(row.length, INT_BYTES), "the neighbourhood rows",
              "1 sorted copy of a row of " + row.length + " entries");
          degree = sortDistinct(row.clone());
        }
        memory.reserve(2 * INT_BYTES, "the neighbourhood degrees", "1 node");
        degrees.put(node, degree);
      }
      return degree;
    }

    /** Sorts {@code row} and moves its distinct entries to its front, returning how many there are. */
    private static int sortDistinct(final int[] row) {
      if (row.length < 2)
        return row.length;
      Arrays.sort(row);
      int size = 1;
      for (int i = 1; i < row.length; i++)
        if (row[i] != row[size - 1])
          row[size++] = row[i];
      return size;
    }

    /**
     * Every vertex of the graph, for an answer that lists them all (a score threshold that admits a score of zero): the node ids of
     * the view, or of the vertices read from the records, which numbers them all.
     *
     * @param vertices every vertex of the database, read only when the rows come from the records
     */
    public int[] allNodes(final Iterator<Vertex> vertices) {
      if (provider != null) {
        final int bound = provider.getNodeIdUpperBound();
        memory.reserve(saturatingProduct(bound, INT_BYTES), "the node list", bound + " nodes");
        int[] nodes = new int[bound];
        int size = 0;
        for (int i = 0; i < bound; i++)
          if (provider.getRID(i) != null)
            nodes[size++] = i;
        return size == bound ? nodes : Arrays.copyOf(nodes, size);
      }
      int[] nodes = new int[64];
      int size = 0;
      while (vertices.hasNext()) {
        final int node = nodeOf(vertices.next().getIdentity());
        if (node < 0)
          continue;
        if (size == nodes.length)
          nodes = Arrays.copyOf(nodes, size * 2);
        nodes[size++] = node;
      }
      return Arrays.copyOf(nodes, size);
    }
  }

  /**
   * A count and a score per node, for the nodes a call reaches rather than for every node of the graph (issue #12176): slots are
   * handed out as nodes are first touched, so the footprint follows the neighbourhood the call walks, and grows charged to the
   * call's budget.
   */
  protected static final class NodeScores {
    // A SLOT: ITS NODE, COUNT, SCORE AND LAST CONTRIBUTOR, AND ITS ENTRY IN THE NODE -> SLOT MAP
    private static final long SLOT_BYTES = INT_BYTES + INT_BYTES + DOUBLE_BYTES + INT_BYTES + 2 * INT_BYTES;

    private final IntIntHashMap slotOf       = new IntIntHashMap();
    private final MemoryBudget  memory;
    private       int[]         nodes        = new int[16];
    private       int[]         counts       = new int[16];
    private       double[]      scores       = new double[16];
    private       int[]         contributors = new int[16];
    private       int           size;

    public NodeScores(final MemoryBudget memory) {
      this.memory = memory;
    }

    /**
     * Adds {@code count} and {@code score} to the accumulators of {@code node}, once per {@code contributor}: a contributor met again
     * for the same node right after (a parallel or a reciprocal relationship naming the node twice in the contributor's row) adds
     * nothing more. The contributors must come one after the other, each with all of its additions together.
     */
    public void add(final int node, final int contributor, final int count, final double score) {
      int slot = slotOf.get(node, -1);
      if (slot < 0) {
        if (size == nodes.length) {
          memory.reserve(saturatingProduct(size, SLOT_BYTES), "the neighbourhood scores", (size * 2) + " nodes");
          nodes = Arrays.copyOf(nodes, size * 2);
          counts = Arrays.copyOf(counts, size * 2);
          scores = Arrays.copyOf(scores, size * 2);
          contributors = Arrays.copyOf(contributors, size * 2);
        }
        slot = size++;
        slotOf.put(node, slot);
        nodes[slot] = node;
      } else if (contributors[slot] == contributor)
        return;
      contributors[slot] = contributor;
      counts[slot] += count;
      scores[slot] += score;
    }

    /** The slot of {@code node}, -1 when it was never touched. */
    public int slotOf(final int node) {
      return slotOf.get(node, -1);
    }

    public int size() {
      return size;
    }

    public int node(final int slot) {
      return nodes[slot];
    }

    public int count(final int slot) {
      return counts[slot];
    }

    public double score(final int slot) {
      return scores[slot];
    }
  }

  /**
   * The nodes whose row lists one of the distinct neighbours of {@code source}, each with how many distinct neighbours of the source
   * its row lists and the sum of {@code weightOf(w)} over them (issue #12176): what a link-prediction score of the source against
   * every other node needs, read from the two hops that can make it non-zero instead of from the row of every node of the graph. A
   * node v lists w in its {@code direction} row exactly when w lists v in its row of the opposite direction, so the walk goes from
   * each neighbour w of the source back along that row. A node reached by several relationships of one neighbour counts that
   * neighbour once: the scores are defined on sets of neighbours (issue #12934). The source itself is left out.
   *
   * @param weightOf the weight a common neighbour {@code w} adds to the score, given the node w
   */
  protected static NodeScores scoresThroughNeighbours(final Neighbourhood neighbourhood, final int source,
      final Vertex.DIRECTION direction, final IntToDoubleFunction weightOf, final WorkGuard guard) {
    final Vertex.DIRECTION back = switch (direction) {
      case OUT -> Vertex.DIRECTION.IN;
      case IN -> Vertex.DIRECTION.OUT;
      default -> Vertex.DIRECTION.BOTH;
    };
    final NodeScores scores = new NodeScores(neighbourhood.memory());
    int step = 0;
    for (final int w : neighbourhood.distinctNeighbors(source, direction)) {
      final double weight = weightOf.applyAsDouble(w);
      // The raw row, in one pass: a v the row names twice is credited once for w by the scores themselves, with no copy and no sort
      for (final int v : neighbourhood.neighbors(w, back)) {
        guard.checkPeriodically(step++);
        if (v != source)
          scores.add(v, w, 1, weight);
      }
    }
    return scores;
  }

  /**
   * The nodes a link-prediction answer lists, ordered by RID: the nodes {@code scores} touched, or every node of the graph but the
   * source when {@code everyNode}, which a score threshold that admits a score of zero asks for (a node no walk reached then scores
   * zero, and is listed all the same).
   */
  protected int[] candidateNodes(final Database db, final Neighbourhood neighbourhood, final NodeScores scores, final int source,
      final boolean everyNode) {
    if (!everyNode) {
      final int[] touched = new int[scores.size()];
      for (int s = 0; s < touched.length; s++)
        touched[s] = scores.node(s);
      return sortedByRid(neighbourhood, touched, touched.length);
    }
    final int[] all = neighbourhood.allNodes(getAllVertices(db, null));
    int size = 0;
    for (final int node : all)
      if (node != source)
        all[size++] = node;
    return sortedByRid(neighbourhood, all, size);
  }

  /**
   * Orders {@code nodes} by the RID of their vertex, leaving out a node whose vertex is gone: the order an answer listing several
   * nodes of a {@link Neighbourhood} is given in, the same with and without a view (issue #12176).
   */
  protected static int[] sortedByRid(final Neighbourhood neighbourhood, final int[] nodes, final int size) {
    // The live nodes and a merge buffer of the same size, both primitive: nothing boxed, and both priced before they are taken
    neighbourhood.memory().reserve(saturatingProduct(2L * size, INT_BYTES), "the candidate ordering", size + " nodes");
    int[] sorted = new int[size];
    int live = 0;
    for (int i = 0; i < size; i++)
      if (neighbourhood.ridOf(nodes[i]) != null)
        sorted[live++] = nodes[i];
    if (live < size)
      sorted = Arrays.copyOf(sorted, live);

    // Bottom-up merge sort: stable, O(n log n), no recursion
    int[] from = sorted;
    int[] to = new int[live];
    // In long: at a billion candidates, lo + 2 * width passes Integer.MAX_VALUE before the sort is over
    for (long width = 1; width < live; width *= 2) {
      for (long lo = 0; lo < live; lo += 2 * width) {
        final int mid = (int) Math.min(lo + width, live);
        final int hi = (int) Math.min(lo + 2 * width, live);
        int i = (int) lo, j = mid, k = (int) lo;
        while (i < mid && j < hi)
          to[k++] = neighbourhood.ridOf(from[j]).compareTo(neighbourhood.ridOf(from[i])) < 0 ? from[j++] : from[i++];
        while (i < mid)
          to[k++] = from[i++];
        while (j < hi)
          to[k++] = from[j++];
      }
      final int[] swap = from;
      from = to;
      to = swap;
    }
    return from;
  }

  /**
   * Encapsulates graph data that can be backed by either a CSR provider or the RIDs of the vertices loaded from the records.
   * Provides uniform access to adjacency, vertex lookup, and RID resolution regardless of backing.
   */
  protected static class GraphData {
    private static final int[]    EMPTY_NEIGHBORS = new int[0];
    private static final double[] EMPTY_WEIGHTS   = new double[0];

    /**
     * Size of every node-ID-indexed structure. For a provider-backed graph this is the exclusive node ID bound,
     * which can exceed the live node count when the provider retains deleted slots as holes.
     */
    public final int                     nodeCount;
    private final GraphTraversalProvider provider;
    // A GRAPH LOADED FROM THE RECORDS: ITS NODES, NUMBERED, AND THE DATABASE TO READ THEM FROM (null WHEN A PROVIDER BACKS THE GRAPH)
    private final NodeIdMapping          ids;
    private final Database               database;
    private final MemoryBudget           memory;
    // WHAT THE RECORD WALKS READ THE INCOMING SIDE OF THE UNIDIRECTIONAL EDGE TYPES THROUGH (ISSUE #8629)
    private final CommandContext         context;

    private GraphData(final GraphTraversalProvider provider, final int nodeCount, final MemoryBudget memory,
        final CommandContext context) {
      this.provider = provider;
      this.ids = null;
      this.database = null;
      this.nodeCount = nodeCount;
      this.memory = memory;
      this.context = context;
    }

    private GraphData(final NodeIdMapping ids, final Database database, final MemoryBudget memory, final CommandContext context) {
      this.provider = null;
      this.ids = ids;
      this.database = database;
      this.nodeCount = ids.size();
      this.memory = memory;
      this.context = context;
    }

    /**
     * The budget this call is spending, already charged for the graph itself.
     * <p>
     * An algorithm that reserves a working set of its own takes it from here rather than opening a second budget:
     * the unit being bounded is the call, and a call that opened one budget per component could exceed the limit
     * by however many components it happens to have. The graph is the first and usually the largest of them
     * (issue #6317).
     */
    public MemoryBudget memory() {
      return memory;
    }

    public int[][] adjacency(final Vertex.DIRECTION dir, final String... relTypes) {
      return adjacency(null, dir, relTypes);
    }

    /**
     * {@link #adjacency(Vertex.DIRECTION, String...)} that {@code guard} can abort: the walk of a graph loaded from the records reads
     * every edge list of the database, and is one of the graph-driven loops of a call.
     */
    public int[][] adjacency(final WorkGuard guard, final Vertex.DIRECTION dir, final String... relTypes) {
      if (provider != null) {
        // Try zero-allocation NeighborView first
        final NeighborView nv = provider.getNeighborView(dir, relTypes);
        if (nv != null) {
          long entries = 0;
          for (int i = 0; i < nodeCount; i++)
            entries += nv.offsetEnd(i) - nv.offset(i);
          reserveAdjacency(nodeCount, entries);
          final int[][] adj = new int[nodeCount][];
          final int[] nbrs = nv.neighbors();
          for (int i = 0; i < nodeCount; i++) {
            final int start = nv.offset(i);
            final int end = nv.offsetEnd(i);
            adj[i] = start == end ? EMPTY_NEIGHBORS : Arrays.copyOfRange(nbrs, start, end);
          }
          return adj;
        }
        // No view to size the copy from, so the rows are priced as they arrive. Unlike the NeighborView branch
        // above and the OLTP buildAdjacencyList below - both of which know the exact entry count before
        // allocating a single row - this loop cannot know a row's size before calling getNeighborIds(), so that
        // one call is unavoidably unpriced. What is avoidable is how long a checkpoint can then be postponed:
        // checkpointing on entries-seen-so-far as well as on the node-count interval means a single oversized
        // row (a supernode) crosses ADJACENCY_CHECKPOINT_ENTRIES by itself and gets checkpointed - and can be
        // refused - right after that one row, rather than only after another 1023 nodes reach the next
        // node-count boundary (issue #6444, following up on the #6317 code review that first named this gap).
        reserveAdjacency(nodeCount, 0);
        final int[][] adj = new int[nodeCount][];
        long entries = 0;
        for (int i = 0; i < nodeCount; i++) {
          adj[i] = provider.getNeighborIds(i, dir, relTypes);
          entries += adj[i].length;
          if (entries >= ADJACENCY_CHECKPOINT_ENTRIES || (i & 1023) == 1023) {
            reserveAdjacency(0, entries);
            entries = 0;
          }
        }
        reserveAdjacency(0, entries);
        return adj;
      }
      // buildAdjacencyList counts every entry before it allocates a single row, so the exact footprint is known
      // at the one moment it is still free to refuse: that count is handed here and reserved before the fill.
      return GraphEngine.buildAdjacencyList(ids, database, dir, relTypes, entries -> reserveAdjacency(nodeCount, entries),
          guard != null ? guard::checkPeriodically : null);
    }

    /**
     * Charges {@code rows} neighbour-row headers and {@code entries} neighbour ids to the call's budget.
     * <p>
     * The adjacency is the second unpriced allocation issue #6317 names, and the larger one: 4 bytes per edge
     * plus a row header per node, with {@code Vertex.DIRECTION.BOTH} materialising each edge twice. An algorithm
     * that asks for it in two directions - {@code algo.cliques} does - pays for both, which is right: it holds
     * both at once.
     */
    private void reserveAdjacency(final long rows, final long entries) {
      if (rows == 0 && entries == 0)
        return;
      memory.reserve(saturatingSum(saturatingProduct(rows, MATRIX_ROW_OVERHEAD_BYTES),
              saturatingProduct(entries, INT_BYTES)), "the adjacency list",
          rows > 0 ? rows + " nodes, " + entries + " edge entries" : entries + " edge entries");
    }

    /**
     * Returns a zero-allocation {@link NeighborView} for offset-based iteration when CSR-backed,
     * or {@code null} if backed by OLTP vertices. Algorithms that iterate all neighbors should
     * prefer this over {@link #adjacency} to avoid O(N) array allocations.
     */
    public NeighborView neighborView(final Vertex.DIRECTION dir, final String... relTypes) {
      return provider != null ? provider.getNeighborView(dir, relTypes) : null;
    }

    /**
     * {@link #neighborView} for a walk that expects to read about {@code expectedVisits} adjacency entries: {@code null} when
     * packing the view would cost more than that walk (see {@link GraphTraversalProvider#getNeighborViewForVisits}), and then
     * the walk reads per node with {@link #neighborIds}. Always {@code null} when backed by OLTP vertices.
     */
    public NeighborView neighborViewForVisits(final long expectedVisits, final Vertex.DIRECTION dir, final String... relTypes) {
      return provider != null ? provider.getNeighborViewForVisits(expectedVisits, dir, relTypes) : null;
    }

    /** The mean degree the provider reports in {@code dir} over {@code relTypes}, or -1 when unknown or OLTP-backed. */
    public double meanDegree(final Vertex.DIRECTION dir, final String... relTypes) {
      return provider != null ? provider.getMeanDegree(dir, relTypes) : -1.0;
    }

    /**
     * The neighbours of node {@code i}, read from the provider for that one node: what a walk that visits few nodes reads
     * instead of {@link #adjacency}, which copies the rows of every node. CSR-backed graphs only.
     */
    public int[] neighborIds(final int i, final Vertex.DIRECTION dir, final String... relTypes) {
      if (provider == null)
        throw new IllegalStateException("neighborIds() needs a CSR-backed graph");
      return provider.getNeighborIds(i, dir, relTypes);
    }

    /**
     * Per-node degree in the given direction, for callers that need only the count - not the neighbour ids
     * {@link #adjacency} would materialise to get it.
     * <p>
     * CSR-backed, this reads the count straight off {@link GraphTraversalProvider#getDegrees}, which for a
     * {@code GraphAnalyticalView} is an O(1)-per-node offset subtraction rather than an O(degree) walk - no
     * neighbour-id array is ever allocated. The types are handed over in ONE call, none for all of them, so that the
     * provider resolves them together and counts each edge once: summed here one type at a time, a type and its sub-type
     * (which every "all types" request lists both of) counted the sub-type's edges twice, since a type's degree includes
     * its sub-types' edges (issue #12075).
     */
    public int[] degrees(final Vertex.DIRECTION dir, final String... relTypes) {
      // Reserved before allocating, not after - the same "reserve while counting, not after" ordering
      // weightedAdjacency uses for its own buffers.
      memory.reserve(saturatingProduct(nodeCount, INT_BYTES), "the degree buffer", nodeCount + " nodes");
      final int[] degrees = new int[nodeCount];
      if (provider != null) {
        // A provider sums several slices through a second nodeCount-sized scratch buffer, and reads a single one straight into the
        // result: the scratch is reserved only when more than one slice is asked for. The count is the provider's own resolution
        // of the request, an upper bound of what it sums (it drops a type listed twice).
        final String[] slices = relTypes != null && relTypes.length > 0 ?
            provider.resolveEdgeTypes(relTypes) :
            provider.getMaterializedEdgeTypes();
        if (slices != null && slices.length > 1)
          memory.reserve(saturatingProduct(nodeCount, INT_BYTES), "the per-type degree scratch buffer", nodeCount + " nodes");
        provider.getDegrees(degrees, dir, relTypes);
        return degrees;
      }
      // countEdges() returns long, narrowed here without an overflow check: this array is int[] because every
      // CSR-backed caller of GraphData is already int-indexed (dense node ids, CSR neighbour arrays), so the
      // OLTP fallback matches that contract rather than carrying a long a single degree() consumer would need.
      // A vertex with more than Integer.MAX_VALUE edges in one direction would already be precluded by the
      // engine's other structural limits well before this cast could matter.
      // The incoming side of a unidirectional edge type is counted from the edges that end in the vertex, as a view
      // counts it (issue #8629); the lookup answers the vertex API's count when no such type is involved
      final String[] types = relTypes != null ? relTypes : NO_EDGE_TYPES;
      for (int i = 0; i < nodeCount; i++) {
        // A vertex deleted since the graph was loaded has no edges
        final Vertex vertex = getVertex(i);
        if (vertex != null)
          degrees[i] = (int) IncomingEdgeLookup.countEdges(context, vertex, dir, types);
      }
      return degrees;
    }

    /**
     * The vertex of node {@code i}, read from its record when it is asked for, or {@code null} when it is gone: a graph holds the RIDs of
     * its vertices and not the records (issue #12554), so a vertex deleted since the graph was loaded is no vertex any more, whichever
     * way the graph is backed.
     */
    public Vertex getVertex(final int i) {
      final RID rid = getRID(i);
      if (rid == null)
        return null;
      try {
        return rid.asVertex();
      } catch (final RecordNotFoundException e) {
        // vertex deleted in OLTP since the graph was loaded — skip
        return null;
      }
    }

    public RID getRID(final int i) {
      if (provider != null) {
        final RID rid = provider.getRID(i);
        return rid; // may be null for overflow nodes
      }
      return ids.getRID(database, i);
    }

    public int indexOf(final RID rid) {
      if (rid.getBucketId() > RID.MAX_LINK_BUCKET)
        throw DatabaseLinks.notInAlgorithms(rid);
      if (provider != null)
        return provider.getNodeId(rid);
      return ids.getGlobalId(rid);
    }

    public boolean isCSRBacked() {
      return provider != null;
    }

    /**
     * Returns true if this graph has edge properties available for the given weight property.
     */
    public boolean hasEdgeProperties() {
      return provider != null && provider.hasEdgeProperties();
    }

    /**
     * A neighbour list and the weight of each of its edges, produced together.
     * <p>
     * {@code weights[i][j]} is the weight of the edge to {@code neighbors[i][j]} <em>by construction</em>: both
     * arrays are filled from one walk of the same edges, so there is no later reconciliation step that can get
     * the pairing wrong. That is the whole point of returning the two together rather than offering weights
     * "aligned with" an adjacency the caller obtained separately - issue #6301 is what the second shape costs.
     *
     * @param neighbors    dense neighbour ids per node
     * @param weights      weight of the edge to the neighbour at the same index
     * @param totalEntries the edge count summed across every node's row - computed once here, while the rows are
     *                     already being walked to build or price them, so a caller that needs it (issue #6721:
     *                     {@code algo.mst}/{@code algo.msa} size their own flat edge arrays from it) reads it
     *                     instead of re-summing {@code neighbors[i].length} over the whole graph a second time
     */
    public record WeightedAdjacency(int[][] neighbors, double[][] weights, long totalEntries) {
    }

    /**
     * Builds the neighbour lists and their edge weights in a single pass, from columnar edge properties when the
     * view has them and from the edge records otherwise.
     * <p>
     * The two sources produce the same multiset of {@code (neighbour, weight)} pairs per node - the same edges,
     * differing only in the order they are listed - which is the property that matters: a Graph Analytical View
     * is an accelerator, and an algorithm reading weights through it must reach the answer it would have reached
     * without it.
     * <p>
     * A {@code null} {@code weightProperty} means unit weights, and then this is {@link #adjacency} with a
     * {@code 1.0} beside every entry.
     *
     * @param guard          checkpoint for the walk; it visits every edge of the graph, so it is itself one of the
     *                       graph-driven loops that has to be abortable
     * @param dir            traversal direction; {@code BOTH} lists a node's outgoing and incoming edges alike
     * @param weightProperty edge property holding the weight, or {@code null} for unit weights
     * @param relTypes       edge types to filter by, empty/null for all of them
     */
    public WeightedAdjacency weightedAdjacency(final WorkGuard guard, final Vertex.DIRECTION dir,
        final String weightProperty, final String... relTypes) {
      if (weightProperty == null) {
        // adjacency() already reserved neighbors' own footprint (issue #6317); what is new here is the parallel
        // weights array beside it, one double per entry. Its total entry count is already known from neighbors,
        // so unlike the columnar/record builds below - where entries accumulate as the walk goes - this can be
        // reserved in one shot before allocating it, rather than incrementally.
        final int[][] neighbors = adjacency(dir, relTypes);
        long totalEntries = 0;
        for (int i = 0; i < nodeCount; i++)
          totalEntries += neighbors[i].length;
        memory.reserve(saturatingSum(saturatingProduct(nodeCount, MATRIX_ROW_OVERHEAD_BYTES),
                saturatingProduct(totalEntries, DOUBLE_BYTES)), "the unit-weight array",
            nodeCount + " nodes, " + totalEntries + " edge entries");

        final double[][] weights = new double[nodeCount][];
        for (int i = 0; i < nodeCount; i++) {
          guard.checkPeriodically(i);
          weights[i] = new double[neighbors[i].length];
          Arrays.fill(weights[i], 1.0);
        }
        return new WeightedAdjacency(neighbors, weights, totalEntries);
      }

      // Edge properties are served per type, so "all types" has to be resolved to the actual list before the
      // columnar path can be used at all. A provider that cannot enumerate its
      // types, or cannot serve THIS property for every one of them, sends us to the edge records - which are
      // exact. Asking only whether the provider has edge properties at all is not enough: a view built over
      // `distance` answers yes to a call asking for `cost`, and then every edge comes back at its default
      // weight and the whole graph is silently unweighted - the same wrong answer as a misaligned weight,
      // reached from the other direction.
      if (provider != null && provider.servesEdgeProperty(weightProperty, relTypes)) {
        final String[] types = relTypes != null && relTypes.length > 0 ? relTypes
            : provider.getMaterializedEdgeTypes();
        return weightedAdjacencyFromColumns(guard, dir, weightProperty, types);
      }

      return weightedAdjacencyFromRecords(guard, dir, weightProperty, relTypes);
    }

    /**
     * Charges {@code rows} row-header pairs (one each for {@code neighbors[i]} and {@code weights[i]}) and
     * {@code entries} {@code (neighbour id, weight)} pairs to the call's budget.
     * <p>
     * {@code weightedAdjacency} used to reserve nothing for its own columnar/record builds at all - #6300's
     * edge-count budget was {@code algo.mst}/{@code algo.msa}'s only protection against an oversized graph, and
     * routing them onto this shared helper (issue #6316) silently lost it: the full {@code int[][]}/{@code
     * double[][]} pair was materialised before either procedure's own {@code reserve()} call ran. This is the
     * same "reserve while counting, not after" placement {@link #reserveAdjacency} uses for the plain adjacency
     * build, so a graph too large for the weighted working set is refused mid-walk rather than after it.
     */
    private void reserveWeightedAdjacency(final long rows, final long entries) {
      if (rows == 0 && entries == 0)
        return;
      memory.reserve(saturatingSum(saturatingProduct(rows, 2 * MATRIX_ROW_OVERHEAD_BYTES),
              saturatingProduct(entries, INT_BYTES + DOUBLE_BYTES)), "the weighted adjacency list",
          rows > 0 ? rows + " nodes, " + entries + " edge entries" : entries + " edge entries");
    }

    /**
     * Columnar build: one call per node into {@link GraphTraversalProvider#edgeWeightsOf}, which is where the
     * per-type, per-direction slicing that keeps a weight with its own edge lives. Nothing about that pairing is
     * re-derived here, so the CSR path of an {@code algo.*} procedure, of {@code astar} and of
     * {@code bellmanFord} cannot drift apart from one another.
     * <p>
     * {@code guard::checkPeriodically} is threaded into {@code edgeWeightsOf} itself rather than only checked
     * between two calls to it: one call already returns a fully-built row for one node, so a single supernode
     * would otherwise be one unabortable unit of work regardless of how tightly the per-node loop below is
     * checkpointed (issue #6715). The memory side of the same gap - a supernode's row is fully allocated before
     * {@link #reserveWeightedAdjacency} ever runs - cannot be closed the same way without handing this SPI a
     * dependency on {@link MemoryBudget}, so what is priced here is the cumulative cost across nodes, the same
     * bound {@link #reserveAdjacency} already gives the unweighted adjacency build; a single node whose row alone
     * exceeds the budget is still refused, just after that one row is built rather than during it.
     * <p>
     * The entries-seen checkpoint interval is capped by {@link MemoryBudget#capacityFor}, recomputed after every
     * reservation, against what is actually left of the configured budget - not only by
     * {@code ADJACENCY_CHECKPOINT_ENTRIES / 3} (a third of {@link #adjacency}'s own constant, since a weighted
     * entry costs {@code INT_BYTES + DOUBLE_BYTES} rather than {@code INT_BYTES} alone: reusing the unweighted
     * constant outright would let a tight budget be overshot by three times as many bytes before a checkpoint
     * ever fires). Capping only once before the loop would go stale as the budget fills up: capacity keeps
     * shrinking with every reservation, so a threshold computed against the very first, most generous reading
     * of it could let a later batch through that the remaining budget no longer has room for (issue #6715
     * review).
     */
    private WeightedAdjacency weightedAdjacencyFromColumns(final WorkGuard guard, final Vertex.DIRECTION dir,
        final String weightProperty, final String[] types) {
      // Reserved before the row-header arrays are allocated, matching adjacency()'s own ordering: the budget
      // is refused before a single byte of them is on the heap, not after (issue #6715 review).
      reserveWeightedAdjacency(nodeCount, 0);
      final int[][] neighbors = new int[nodeCount][];
      final double[][] weights = new double[nodeCount][];
      final long maxEntryCheckpoint = ADJACENCY_CHECKPOINT_ENTRIES / 3;
      long entries = 0;
      long totalEntries = 0;
      RecordRowReader fallback = null;
      for (int i = 0; i < nodeCount; i++) {
        guard.checkPeriodically(i);
        NodeEdgeWeights edges = provider.edgeWeightsOf(i, dir, weightProperty, 1.0, guard::checkPeriodically, types);
        if (edges == null) {
          // The provider could serve the property when this walk started and cannot serve this node now - a
          // view that absorbs committed changes as it goes can lose the ability partway through (issue #6315).
          // One row read from the records is the whole cost of that, and it is the same row: both builds
          // produce the same multiset of (neighbour, weight) pairs for a node.
          if (fallback == null)
            fallback = new RecordRowReader();
          edges = fallback.readRow(guard, i, dir, weightProperty, types, entries);
        }
        neighbors[i] = edges.neighbors();
        weights[i] = edges.weights();
        entries += edges.neighbors().length;
        totalEntries += edges.neighbors().length;
        final long entryCheckpoint = Math.min(maxEntryCheckpoint, memory.capacityFor(INT_BYTES + DOUBLE_BYTES));
        if (entries >= entryCheckpoint || (i & 1023) == 1023) {
          reserveWeightedAdjacency(0, entries);
          entries = 0;
        }
      }
      reserveWeightedAdjacency(0, entries);
      return new WeightedAdjacency(neighbors, weights, totalEntries);
    }

    /**
     * Record build: the neighbour and the weight come off the same {@link Edge}, so they cannot be mismatched.
     * Works for a CSR-backed graph too - {@link #getVertex} and {@link #indexOf} bridge back to the records -
     * which is what makes it the fallback whenever the columnar path cannot answer exactly.
     */
    private WeightedAdjacency weightedAdjacencyFromRecords(final WorkGuard guard, final Vertex.DIRECTION dir,
        final String weightProperty, final String[] relTypes) {
      reserveWeightedAdjacency(nodeCount, 0);
      final int[][] neighbors = new int[nodeCount][];
      final double[][] weights = new double[nodeCount][];
      final RecordRowReader reader = new RecordRowReader();
      // Issue #6795 (follow-up on #6715): mirrors weightedAdjacencyFromColumns's own checkpoint interval - a
      // weighted entry costs INT_BYTES + DOUBLE_BYTES like there too, and this path was left on the full
      // unweighted ADJACENCY_CHECKPOINT_ENTRIES with no capacityFor cap, letting it overshoot the budget by up
      // to three times as many bytes (~12 MB at the default constant) before ever checkpointing.
      final long maxEntryCheckpoint = ADJACENCY_CHECKPOINT_ENTRIES / 3;
      long entries = 0;
      long totalEntries = 0;

      for (int i = 0; i < nodeCount; i++) {
        final NodeEdgeWeights row = reader.readRow(guard, i, dir, weightProperty, relTypes, entries);
        neighbors[i] = row.neighbors();
        weights[i] = row.weights();
        entries += row.neighbors().length;
        totalEntries += row.neighbors().length;
        final long entryCheckpoint = Math.min(maxEntryCheckpoint, memory.capacityFor(INT_BYTES + DOUBLE_BYTES));
        if (entries >= entryCheckpoint || (i & 1023) == 1023) {
          reserveWeightedAdjacency(0, entries);
          entries = 0;
        }
      }
      reserveWeightedAdjacency(0, entries);
      return new WeightedAdjacency(neighbors, weights, totalEntries);
    }

    /**
     * Reads one node's neighbours and their edge weights off the edge records, which are exact.
     * <p>
     * A class rather than a method so that the scratch buffers and the edge-checkpoint counter live across the
     * nodes of one walk: the degree is unknown before the walk, and a per-node {@code ArrayList<Double>} would
     * box every weight. It is also the reason the whole-graph record build and the per-node fallback the
     * columnar build needs (issue #6315) are the same code: two spellings of "read this node's weighted
     * neighbourhood" would eventually answer differently, and a fallback that answers differently from the
     * path it stands in for is worse than no fallback.
     */
    private class RecordRowReader {
      /** Entries the buffers start with: a row of that many or fewer is priced by the entries the caller reserves for it. */
      private static final int INITIAL_ROW_BUFFER = 16;

      private int[]    scratchNeighbors = new int[INITIAL_ROW_BUFFER];
      private double[] scratchWeights   = new double[INITIAL_ROW_BUFFER];
      private int      edgeStep;

      /**
       * @param pendingEntries the entries of the rows already read that the caller has not reserved yet: they are on the heap, and the
       *                       copy of this row comes on top of them
       */
      private NodeEdgeWeights readRow(final WorkGuard guard, final int i, final Vertex.DIRECTION dir,
          final String weightProperty, final String[] relTypes, final long pendingEntries) {
        final Vertex vertex = getVertex(i);
        if (vertex == null)
          // Deleted since the CSR was built: no edges to read, and every other caller in this package skips it.
          return new NodeEdgeWeights(EMPTY_NEIGHBORS, EMPTY_WEIGHTS);

        final RID vertexRid = vertex.getIdentity();
        final Iterable<Edge> edges = edgesOf(context, vertex, dir, relTypes);
        int degree = 0;
        for (final Edge edge : edges) {
          // Throttled by EDGE rather than by vertex: one supernode can hold millions of them, and the walk
          // deserialises each, so a per-vertex checkpoint would leave that whole node unabortable.
          guard.checkPeriodically(edgeStep++);
          try {
            final RID neighborRid = GraphEngine.neighborRid(edge, vertexRid, dir);
            final int neighbor = neighborRid != null ? indexOf(neighborRid) : -1;
            if (neighbor < 0)
              continue;
            if (degree == scratchNeighbors.length) {
              // Priced before the arrays are allocated (issue #12554): a supernode row doubles them again and again, which the entries
              // reserved once the row is read do not see. The new arrays are alive beside the old ones, which are reserved already, and
              // beside the rows read before this one that the caller has not reserved yet, until the copy is made: the budget is asked
              // whether they fit in full, reserving nothing. The buffers stay for the rows that follow, so what is reserved is the entries
              // each growth adds, the length they reached at the end, and the copy of the row is charged beside it by the entries the
              // caller reserves: nothing is counted twice
              final int newLength = (int) Math.min(2L * degree, Integer.MAX_VALUE - 8L);
              memory.checkRoom(saturatingProduct(saturatingSum(newLength, pendingEntries), INT_BYTES + DOUBLE_BYTES),
                  "the neighbour buffers of one node", "a row of more than " + degree + " edge entries, " + pendingEntries
                      + " more not reserved yet");
              memory.reserve(saturatingProduct(newLength - degree, INT_BYTES + DOUBLE_BYTES), "the neighbour buffers of one node",
                  "a row of more than " + degree + " edge entries");
              scratchNeighbors = Arrays.copyOf(scratchNeighbors, newLength);
              scratchWeights = Arrays.copyOf(scratchWeights, newLength);
            }
            final Object weight = edge.get(weightProperty);
            scratchNeighbors[degree] = neighbor;
            scratchWeights[degree] = weight instanceof Number num ? num.doubleValue() : 1.0;
            degree++;
          } catch (final RecordNotFoundException rnf) {  // 'rnf' not 'e': 'edge' is the loop variable in this scope
            // Ghost edge: a dangling pointer to a record that is gone. Skipped, as everywhere else in the package.
            GhostEdgeReporter.reportSkipped(rnf);
          }
        }
        // The copy of a long row is the largest allocation of the walk: it is refused before it is made when the budget cannot hold it
        // beside the rows still waiting to be reserved. Nothing is reserved here, the caller reserves the entries of the row with the
        // others once it has it, so that they are not charged twice
        if (degree > INITIAL_ROW_BUFFER)
          memory.checkRoom(saturatingProduct(saturatingSum(pendingEntries, degree), INT_BYTES + DOUBLE_BYTES),
              "the weighted adjacency list", "a row of " + degree + " edge entries, " + pendingEntries + " more not reserved yet");
        return new NodeEdgeWeights(Arrays.copyOf(scratchNeighbors, degree), Arrays.copyOf(scratchWeights, degree));
      }
    }
  }

  /** A vertex path interleaved with the edges that connect consecutive vertices, and the sum of those edges' weights. */
  protected record WeightedPath(List<RID> ridsWithEdges, double weight) {
  }

  /**
   * Path finders that return vertex RIDs only (A*, Dijkstra, the shortest path finder) lose the edges that were walked.
   * This rebuilds them: for every pair of consecutive vertices the lightest edge in the given direction (optionally
   * restricted to one edge type) is picked, weighed by the rule the finders walked it by ({@link EdgeWeight}), so the
   * returned weight is the sum of the path's edge weights and the path exposes its relationships. An edge the finders
   * do not walk (negative, NaN or infinite weight) is never picked: it would report a weight the path never had.
   */
  protected WeightedPath attachEdges(final List<RID> pathRids, final String relType, final Vertex.DIRECTION dir,
      final String weightProperty) {
    return attachEdges(pathRids, relType != null && !relType.isEmpty() ? new String[] { relType } : null, dir,
        weightProperty, true, null, EdgeWeight.MISSING);
  }

  /** Same as {@link #attachEdges(List, String, Vertex.DIRECTION, String)} over several edge types. */
  protected WeightedPath attachEdges(final List<RID> pathRids, final String[] edgeTypeFilter, final Vertex.DIRECTION dir,
      final String weightProperty) {
    return attachEdges(pathRids, edgeTypeFilter, dir, weightProperty, true, null, EdgeWeight.MISSING);
  }

  /**
   * Same as {@link #attachEdges(List, String, Vertex.DIRECTION, String)} for the APOC path finders: the edges are the ones
   * {@code pattern} follows (a direction argument beside it already applied, see {@link #configureSearch}), and an edge
   * without a numeric weight weighs {@code missingWeight}, APOC's {@code defaultWeight} (issue #12103), as it does in the search.
   */
  protected WeightedPath attachEdges(final List<RID> pathRids, final RelationshipPattern pattern, final String weightProperty,
      final double missingWeight) {
    final Vertex.DIRECTION direction = pattern.commonDirection();
    if (direction == null)
      return attachEdges(pathRids, null, Vertex.DIRECTION.BOTH, weightProperty, true, pattern, missingWeight);
    final String[] types = pattern.typesFor(direction == Vertex.DIRECTION.IN ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT);
    return attachEdges(pathRids, types != null && types.length > 0 ? types : null, direction, weightProperty, true, null,
        missingWeight);
  }

  /**
   * Same as {@link #attachEdges(List, String, Vertex.DIRECTION, String)} for Bellman-Ford, the one path finder that walks
   * negative weights: the raw value is read, and only an edge without a numeric weight is priced
   * {@link EdgeWeight#MISSING}.
   */
  protected WeightedPath attachEdgesWithNegativeWeights(final List<RID> pathRids, final String relType,
      final Vertex.DIRECTION dir, final String weightProperty) {
    return attachEdges(pathRids, relType != null && !relType.isEmpty() ? new String[] { relType } : null, dir,
        weightProperty, false, null, EdgeWeight.MISSING);
  }

  private WeightedPath attachEdges(final List<RID> pathRids, final String[] edgeTypeFilter, final Vertex.DIRECTION dir,
      final String weightProperty, final boolean walkableOnly, final RelationshipPattern mixedPattern, final double missingWeight) {
    // callers hand a LinkedList: index it once as an array-backed list
    final List<RID> vertexRids = new ArrayList<>(pathRids);

    final List<RID> pathWithEdges = new ArrayList<>(vertexRids.size() * 2 - 1);
    pathWithEdges.add(vertexRids.get(0));

    double totalWeight = 0.0;
    for (int i = 0; i < vertexRids.size() - 1; i++) {
      final Vertex from = vertexRids.get(i).asVertex();
      final RID toRid = vertexRids.get(i + 1);

      Edge bestEdge = null;
      double bestWeight = Double.POSITIVE_INFINITY;
      // The edges joining the two, found from the end that stores each of them: the incoming side of a unidirectional
      // edge type is on the other end only (issue #8629), and no edge that does not reach the next vertex is loaded
      for (final Iterator<Edge> edges = IncomingEdgeLookup.getEdgesConnecting(from, dir, toRid,
          edgeTypeFilter != null ? edgeTypeFilter : NO_EDGE_TYPES); edges.hasNext(); ) {
        final Edge edge = edges.next();
        try {
          final boolean outgoing = edge.getOut().equals(from.getIdentity());
          final RID otherRid = outgoing ? edge.getIn() : edge.getOut();
          if (!toRid.equals(otherRid))
            continue;
          // a pattern whose alternatives mix directions: only an edge it follows from this end (issue #12103)
          if (mixedPattern != null && !mixedPattern.follows(edge, outgoing ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN))
            continue;
          final Object w = weightProperty != null ? edge.get(weightProperty) : null;
          final double edgeWeight;
          if (walkableOnly) {
            edgeWeight = w instanceof Number ? EdgeWeight.of(w) : missingWeight;
            if (!EdgeWeight.isWalkable(edgeWeight))
              continue;
          } else
            edgeWeight = w instanceof Number num ? num.doubleValue() : EdgeWeight.MISSING;
          if (bestEdge == null || edgeWeight < bestWeight) {
            bestWeight = edgeWeight;
            bestEdge = edge;
          }
        } catch (final RecordNotFoundException e) {
          GhostEdgeReporter.reportSkipped(e);
        }
      }

      if (bestEdge != null) {
        totalWeight += bestWeight;
        pathWithEdges.add(bestEdge.getIdentity());
      }
      pathWithEdges.add(toRid);
    }
    return new WeightedPath(pathWithEdges, totalWeight);
  }

  /**
   * Builds the path a finder walked from its vertex RIDs interleaved with the edges joining them, as
   * {@link #attachEdges} returns them.
   * <p>
   * The path is a {@link TraversalPath}, the same value a MATCH pattern binds, so {@code nodes()},
   * {@code relationships()} and {@code length()} read it, and a Bolt client receives a path. It used to be a
   * {@code {_type: "path", nodes, relationships, length}} map, which the path functions answered {@code []} and
   * {@code 0} on (issue #9913); {@code path.nodes} and the other reads of that map still answer through
   * {@link TraversalPath#getMember}.
   * <p>
   * A lightweight edge has no record to look up: it is rebuilt from the type and the endpoints its RID carries. Looking
   * it up failed the whole call with "Record #bucket:-1 not found" whenever the path walked one (found with #9914).
   *
   * @throws IllegalStateException when two consecutive vertices have no edge between them, which a finder that walked
   *                               the path cannot produce
   */
  protected TraversalPath buildPath(final List<RID> rids, final Database database) {
    final List<Object> elements = new ArrayList<>(rids.size());
    for (final RID rid : rids) {
      if (rid instanceof LightEdgeRID light)
        elements.add(new ImmutableLightEdge(database, database.getSchema().getTypeByBucketId(light.getBucketId()),
            light.getBucketId(), light.getOutRID(), light.getInRID()));
      else
        elements.add(database.lookupByRID(rid, true));
    }
    return TraversalPath.ofWalk(elements);
  }
}
