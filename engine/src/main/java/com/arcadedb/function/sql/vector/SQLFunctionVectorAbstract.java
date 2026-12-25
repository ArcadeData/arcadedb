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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.index.vector.GroupAdmissionState;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.NumberUtils;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Abstract base class for vector SQL functions providing common utility methods.
 * All vector functions should extend this class to reuse conversion and validation logic.
 * <p>
 * Functions with names starting with "vector." will automatically have an alias
 * generated for backward compatibility. For example, "vector.cosineSimilarity"
 * will also be available as "vectorCosineSimilarity".
 * </p>
 * <p>
 * Degenerate arguments follow one rule across the family (issue #11052). A NULL vector argument answers NULL, the SQL
 * convention, so a row without an embedding yet answers NULL instead of failing the whole query ({@code vector.dimension}
 * answers 0, as {@code size()} does, issue #3099). The searches and the reranker ({@code vector.neighbors},
 * {@code vector.sparseNeighbors}, {@code vector.recommend}, {@code vector.discover}, {@code vector.rerank}) are outside
 * this rule: their index name, query vector and count are supplied once for the whole query, no row can lack them, and a
 * NULL one is refused as the caller's mistake. An empty vector answers what the function answers on a zero vector:
 * 0 for a norm or a distance, false for a predicate, an empty vector for an element-wise operation. Only a function that
 * has no value on it (cosine similarity, variance, standard deviation, sparsity, the quantizations: 0/0) refuses it.
 * {@code VectorNeighborsArgumentsTest.VectorDegenerateArguments} checks the NULL rule over every registered {@code vector.*} function.
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public abstract class SQLFunctionVectorAbstract extends SQLFunctionAbstract {
  private static final String VECTOR_PREFIX = "vector.";

  /** The candidates a grouped search is charged for each member slot, see {@link #groupedFetchBudget}. */
  private static final int GROUPED_CANDIDATES_PER_ROW = 5;

  /**
   * How many times a grouped search is repeated without the widening its stale candidates ask for, because the candidate budget
   * does not allow it or a wider pass has nothing to add, see {@link #searchGroupedWithStaleTopUp}. It bounds what a writer that never stops can cost
   * a search (issue #15727).
   */
  static final int MAX_GROUPED_EXTRA_PASSES = 6;

  private final String       alias;
  private final List<String> aliases;

  protected SQLFunctionVectorAbstract(final String name) {
    this(name, (String[]) null);
  }

  /**
   * Registers the function under {@code name} plus optional synonym names. Each synonym (given in
   * dotted {@code vector.xxx} form) is exposed both as-is and as its camelCase variant, e.g. passing
   * {@code "vector.l2Norm"} makes the function reachable as {@code vector.l2Norm} and {@code vectorL2Norm}
   * in addition to the primary {@code vector.magnitude} / {@code vectorMagnitude} names.
   *
   * @param name          the primary (dotted) function name
   * @param extraDottedNames optional additional dotted names to expose as aliases
   */
  protected SQLFunctionVectorAbstract(final String name, final String... extraDottedNames) {
    super(name);
    // Auto-generate alias for backward compatibility: vector.xxx -> vectorXxx
    this.alias = camelCaseAlias(name);
    if (extraDottedNames == null || extraDottedNames.length == 0) {
      this.aliases = List.of();
    } else {
      final List<String> a = new ArrayList<>(extraDottedNames.length * 2);
      for (final String extra : extraDottedNames) {
        a.add(extra);
        final String camel = camelCaseAlias(extra);
        if (camel != null && !camel.equals(extra))
          a.add(camel);
      }
      this.aliases = List.copyOf(a);
    }
  }

  private static String camelCaseAlias(final String name) {
    if (name != null && name.startsWith(VECTOR_PREFIX)) {
      final String suffix = name.substring(VECTOR_PREFIX.length());
      return "vector" + Character.toUpperCase(suffix.charAt(0)) + suffix.substring(1);
    }
    return null;
  }

  @Override
  public String getAlias() {
    return alias;
  }

  @Override
  public List<String> getAliases() {
    return aliases;
  }

  /**
   * Validates that two vectors have the same dimension.
   *
   * @param v1 First vector
   * @param v2 Second vector
   *
   * @throws CommandSQLParsingException if dimensions don't match
   */
  protected void validateSameDimension(final float[] v1, final float[] v2) {
    if (v1.length != v2.length) {
      throw new CommandSQLParsingException("Vectors must have the same dimension, found: " + v1.length + " and " + v2.length);
    }
  }

  /**
   * Validates that a parameter is not null.
   *
   * @param param     Parameter to validate
   * @param paramName Parameter name for error message
   *
   * @throws CommandSQLParsingException if parameter is null
   */
  protected void validateNotNull(final Object param, final String paramName) {
    if (param == null) {
      throw new CommandSQLParsingException(paramName + " cannot be null");
    }
  }

  /**
   * One int8 code from a boxed element of a quantized vector. A value that is not an integer in [-128, 127] is refused rather
   * than wrapped or truncated by {@code byteValue()}: 200 would otherwise silently become -56 and land on the opposite end of
   * the scale (#10931). The value is checked as it is, not through {@code doubleValue()}: a decimal whose fraction a double
   * cannot hold ({@code 1.00000000000000000001}) is refused as fractional, and NaN or an infinity is refused rather than
   * cast to 0.
   */
  protected static byte toInt8Code(final Object element) {
    if (!(element instanceof Number num))
      throw new CommandSQLParsingException("Quantized elements must be numbers, found: " + element);
    final long value;
    try {
      value = NumberUtils.toLongWhole(num);
    } catch (final ArithmeticException e) {
      throw new CommandSQLParsingException("Quantized elements must be integers in [-128, 127], found: " + element);
    }
    if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE)
      throw new CommandSQLParsingException("Quantized elements must be integers in [-128, 127], found: " + element);
    return (byte) value;
  }

  /**
   * The bytes of a quantization result map, as a stored record reads them back ({@code byte[]}) or as a client sends them (a
   * list or an array of numbers, each checked by {@link #toInt8Code(Object)}).
   */
  protected static byte[] resultBytes(final Map<?, ?> result, final String key, final String functionName) {
    final Object value = result.get(key);
    if (value instanceof byte[] bytes)
      return bytes;
    if (value instanceof List<?> list) {
      final byte[] bytes = new byte[list.size()];
      for (int i = 0; i < bytes.length; i++)
        bytes[i] = toInt8Code(list.get(i));
      return bytes;
    }
    if (value != null && value.getClass().isArray()) {
      // Any other array, e.g. the long[] an HTTP parameter brings
      final byte[] bytes = new byte[Array.getLength(value)];
      for (int i = 0; i < bytes.length; i++)
        bytes[i] = toInt8Code(Array.get(value, i));
      return bytes;
    }
    throw new CommandSQLParsingException("A " + functionName + "() result needs an array of bytes under '" + key + "', found: " + value);
  }

  /** A finite number of a quantization result map, which a stored record or a client may hold as any numeric type. */
  protected static float resultFloat(final Map<?, ?> result, final String key, final String functionName) {
    if (result.get(key) instanceof Number number && Float.isFinite(number.floatValue()))
      return number.floatValue();
    throw new CommandSQLParsingException(
        "A " + functionName + "() result needs a finite number under '" + key + "', found: " + result.get(key));
  }

  /**
   * Reads a positional argument that has to be an integer (a count, a beam width). {@code intValue()} would read
   * {@code 2.5} as 2 and {@code 3000000000} as a negative int, so a number that is not an int is refused, as is a text
   * that does not parse as one (issue #10611).
   *
   * @param param     the argument value
   * @param paramName the argument name, for the error message
   *
   * @throws CommandSQLParsingException if the argument is null or is not an integer
   */
  protected int parseInteger(final Object param, final String paramName) {
    validateNotNull(param, getName() + " " + paramName);
    try {
      if (param instanceof Number number)
        return NumberUtils.toIntWhole(number);
      return Integer.parseInt(param.toString().trim());
    } catch (final ArithmeticException | NumberFormatException e) {
      throw new CommandSQLParsingException(
          getName() + " " + paramName + " must be an integer, got " + NumberUtils.describeRejectedNumber(param));
    }
  }

  /**
   * Reads the {@code k} of a nearest-neighbour function. {@code 0} is a valid, empty request, as {@code LIMIT 0} is; a
   * negative {@code k} is a caller mistake, and answering no rows would read as "no neighbours" (issue #10611).
   *
   * @throws CommandSQLParsingException if {@code k} is null, not an integer, or negative
   */
  protected int parseNeighborCount(final Object param) {
    final int k = parseInteger(param, "k");
    if (k < 0)
      throw new CommandSQLParsingException(getName() + " k must not be negative, got " + k);
    return k;
  }

  /**
   * Reads the optional {@code efSearch} key of an options map, shared by every reader of it so that they cannot drift apart. The
   * search reads a beam {@code <= 0} as "not set" and walks with the default beam of the index, so an explicit value below 1 is
   * refused, as the index METADATA and the vector search service refuse it, instead of being silently replaced by the default
   * (issue #14489). An absent or {@code null} key is the default of the index.
   *
   * @param opts   the options map of the call
   * @param caller the function or procedure name, for the error message
   *
   * @return the beam, or {@code -1} when the option is absent
   *
   * @throws CommandSQLParsingException if the value is not an integer or is below 1
   */
  public static int readEfSearch(final FunctionOptions opts, final String caller) {
    if (opts.get("efSearch") == null)
      return -1;
    return checkEfSearch(opts.getInt("efSearch", -1), caller);
  }

  /**
   * Checks an {@code efSearch} the caller gave explicitly (see {@link #readEfSearch}).
   *
   * @throws CommandSQLParsingException if {@code efSearch} is below 1
   */
  public static int checkEfSearch(final int efSearch, final String caller) {
    if (efSearch < 1)
      throw new CommandSQLParsingException(caller + " efSearch must be >= 1, got " + efSearch);
    return efSearch;
  }

  /**
   * The SQL that resolves a vertex-identifier key to the vector stored on that vertex, shared by the two entry
   * points onto that lookup: {@code vector.neighbors} and the Neo4j-compatible
   * {@code db.index.vector.queryNodes} procedure. The key is bound as a parameter; all three schema names are
   * emitted through {@link Identifier#quote}.
   * <p>
   * Coming from the index metadata rather than from a caller's arguments does not make the names SQL-safe: a type
   * name is a Cypher label and openCypher creates a type for whatever label the query spells, so a vector index on
   * {@code `Person Node`} used to yield {@code ... FROM Person Node WHERE ...} (issue #8097).
   *
   * @param typeName       the indexed type's name, unquoted
   * @param vectorProperty the indexed vector property's name, unquoted
   * @param idProperty     the index's id property name, unquoted
   */
  public static String buildVectorByIdLookup(final String typeName, final String vectorProperty,
      final String idProperty) {
    return "SELECT " + Identifier.quote(vectorProperty) + " FROM " + Identifier.quote(typeName) + " WHERE "
        + Identifier.quote(idProperty) + " = ? LIMIT 1";
  }

  /**
   * Reads a (possibly dotted) property path from a record and returns the leaf value.
   * <p>
   * Supports flat property names ({@code "source"}) and dotted nested paths
   * ({@code "metadata.author"}, {@code "provenance.source.id"}). Each segment after the first
   * descends one level via {@link Map#get(Object)} for {@code Map}-typed values or
   * {@link Document#get(String)} for embedded documents. A missing segment short-circuits to
   * {@code null}; a segment that lands on a non-traversable value (e.g. a primitive in the middle
   * of the path) also returns {@code null}.
   * <p>
   * Used by the {@code groupBy} option on {@code vector.neighbors}, {@code vector.sparseNeighbors},
   * and {@code vector.fuse} (issue #4072).
   *
   * @param record the record to read from; {@code null} returns {@code null}
   * @param path   the property name or dotted path; {@code null} returns {@code null}
   *
   * @return the leaf value, or {@code null} if any segment of the path resolves to {@code null}
   *         or to a non-traversable intermediate value
   */
  protected static Object readNestedField(final Document record, final String path) {
    if (record == null || path == null || path.isEmpty())
      return null;

    final int firstDot = path.indexOf('.');
    if (firstDot < 0)
      return record.get(path);

    final String[] parts = path.split("\\.");
    Object current = record.get(parts[0]);
    for (int i = 1; i < parts.length && current != null; i++) {
      if (current instanceof Document doc)
        current = doc.get(parts[i]);
      else if (current instanceof Map<?, ?> map)
        current = map.get(parts[i]);
      else
        return null;
    }
    return current;
  }

  /**
   * Narrows {@code allowedBucketIds} (the per-type bucket allow-list assembled from
   * {@code DocumentType.getBuckets(true)}) to the partition-pruned subset stashed on the
   * {@link CommandContext} by {@code SelectExecutionPlanner.derivePartitionPrunedClusters}.
   * <p>
   * Returns the input unchanged when the planner did not stash a hint, when the hint was
   * derived from a different FROM type than the function's target, or when the hint is empty.
   * Builds a fresh {@link IntHashSet} (rather than mutating the input) so concurrent function
   * calls in the same projection do not stomp on each other's narrowed view.
   * <p>
   * Net effect: a query like {@code SELECT vector.neighbors('Doc[embedding]', ..., k) FROM Doc
   * WHERE tenant_id = 'X'} on a {@code partitioned('tenant_id')} type only enumerates the
   * vector sub-index for {@code X}'s bucket instead of the full N-bucket fan-out. Issue #4087
   * follow-up.
   */
  protected static IntHashSet narrowAllowedBucketIdsByPartitionHint(final IntHashSet allowedBucketIds,
      final String typeName, final CommandContext context) {
    if (allowedBucketIds == null || allowedBucketIds.isEmpty() || typeName == null || context == null)
      return allowedBucketIds;
    final Object hintTypeName = context.getVariable(CommandContext.PARTITION_PRUNED_TYPE_NAME_VAR);
    if (!(hintTypeName instanceof String hintType) || !hintType.equals(typeName))
      return allowedBucketIds;
    // The hint is derived from the buckets of the FROM type alone, while the allow-list now covers its sub-types too (issue #8958):
    // intersecting would drop their records, so a type with sub-types is not narrowed
    final DocumentType type = context.getDatabase().getSchema().getType(typeName);
    if (!type.getSubTypes().isEmpty())
      return allowedBucketIds;
    final Object hintIds = context.getVariable(CommandContext.PARTITION_PRUNED_BUCKET_FILE_IDS_VAR);
    if (!(hintIds instanceof IntHashSet hintSet) || hintSet.isEmpty())
      return allowedBucketIds;
    final IntHashSet narrowed = new IntHashSet(Math.min(allowedBucketIds.size(), hintSet.size()));
    allowedBucketIds.forEach(id -> {
      if (hintSet.contains(id))
        narrowed.add(id);
    });
    return narrowed;
  }

  /**
   * Reads the {@code @rid} of a candidate row produced by an upstream sparse / dense / fuse
   * vector pipeline. Accepts the three shapes those pipelines emit interchangeably:
   * a {@link Map} with an {@code @rid} or {@code rid} entry, a {@link com.arcadedb.query.sql.executor.Result}
   * with the same fields or with {@code Result#getIdentity()} set, or a bare {@link Identifiable}.
   * Returns {@code null} when no recognisable RID is present so callers can skip the row instead of
   * throwing on an unfamiliar shape.
   * <p>
   * The only reader of a row's RID in the vector functions: {@code vector.fuse}, {@code vector.mmr} and {@code vector.rerank}
   * read the rows a caller pipes in through it, and {@code vector.recommend} / {@code vector.discover} the rows of their own
   * inner {@code vector.neighbors} search. Diverging copies in earlier patches drifted silently (one variant did not check
   * {@code Result#getIdentity()}), and the last private copy, in {@code vector.fuse}, was removed by issue #10879: a new
   * function reads the RID through here, never through its own variant.
   */
  protected static RID extractRidFromRow(final Object row) {
    if (row == null)
      return null;
    if (row instanceof Map<?, ?> m) {
      Object v = m.get("@rid");
      if (v == null) v = m.get("rid");
      if (v instanceof RID r) return r;
      if (v instanceof Identifiable id) return id.getIdentity();
      return null;
    }
    if (row instanceof Result r) {
      if (r.getIdentity().isPresent())
        return r.getIdentity().get();
      Object v = r.getProperty("@rid");
      if (v == null) v = r.getProperty("rid");
      if (v instanceof RID rid) return rid;
      if (v instanceof Identifiable id) return id.getIdentity();
      return null;
    }
    if (row instanceof Identifiable id)
      return id.getIdentity();
    return null;
  }

  /**
   * The record object a candidate row holds for {@code rid}, or null when it holds none: the record of a {@link ScoredRecordRow}
   * (the output of {@code vector.neighbors}, {@code vector.fuse}, ...), a bare {@link Document}, the {@code record} entry of a map
   * row, or the element of a {@link Result}. The identity check keeps a user property that happens to be called {@code record}
   * from being taken for it.
   */
  protected static Document heldRecord(final Object row, final RID rid) {
    final Object carried;
    if (row instanceof ScoreOverrideRow override)
      // the output of `vector.boost` / `vector.discover` carries what the row it re-scored carried
      return heldRecord(override.getSource(), rid);
    if (row instanceof ScoredRecordRow scored)
      carried = scored.getRecord();
    else if (row instanceof Document document)
      carried = document;
    else if (row instanceof Map<?, ?> map)
      carried = map.get("record");
    else if (row instanceof Result result)
      carried = result.isElement() ? result.getElement().get() : result.getProperty("record");
    else
      carried = null;
    return carried instanceof Document document && rid.equals(document.getIdentity()) ? document : null;
  }

  /**
   * True when {@code row} carries a record for {@code rid}, or the verdict that the record ranked for it was replaced: what
   * {@link #candidateRecord} wants the row for. A row that carries neither is only its RID and its score.
   */
  protected static boolean carriesRecord(final Object row, final RID rid) {
    return heldRecord(row, rid) != null || saysItsRecordWasReplaced(row);
  }

  /** Whether the record the row of a vector search carries, read by now, is the one the search ranked (issue #15392). */
  protected static boolean carriesTheRankedRecord(final Object row) {
    if (row instanceof ScoreOverrideRow override)
      return carriesTheRankedRecord(override.getSource());
    return !(row instanceof ScoredRecordRow scored) || scored.isTheRankedRecord();
  }

  /**
   * Whether {@code row} is, or wraps, or was copied from, a row of a vector search that found its record replaced: such a row
   * answers its {@code record} key with null, as an entry ({@link ScoredRecordRow}, issue #14881).
   */
  protected static boolean saysItsRecordWasReplaced(final Object row) {
    if (row instanceof ScoreOverrideRow override)
      return saysItsRecordWasReplaced(override.getSource());
    if (row instanceof ScoredRecordRow)
      // it carries its record, and is asked through carriesTheRankedRecord once the record is read
      return false;
    if (row instanceof Map<?, ?> map)
      return map.get(ScoredRecordRow.RECORD) == null && map.containsKey(ScoredRecordRow.RECORD);
    if (row instanceof Result result)
      return !result.isElement() && result.getProperty(ScoredRecordRow.RECORD) == null && result.hasProperty(ScoredRecordRow.RECORD);
    return false;
  }

  /**
   * {@code held} as the current transaction sees it: null when the transaction deleted it, the transaction's own copy when it
   * wrote it, else {@code held} itself. A row can come from a variable or a sub-query evaluated BEFORE a write of the same
   * transaction, and then holds the record as it was: a deleted record came back in the result and an updated one with its
   * old values, where loading by RID answered the current state (issue #10217). Two hash probes of the transaction, no load.
   */
  protected static Document currentState(final BasicDatabase db, final Document held) {
    // Without a transaction there is no own write to see. Every database a SQL function runs on is a DatabaseInternal (the
    // engine evaluates server-side); the type test only guards the cast
    if (!(db instanceof DatabaseInternal database) || !database.isTransactionActive())
      return isReadable(held) ? held : null;
    final TransactionContext tx = database.getTransaction();
    final RID rid = held.getIdentity();
    if (tx.isDeletedInTransaction(rid))
      return null;
    // A RID that held a document holds a document: the written copy is never another kind of record
    if (tx.getWrittenRecord(rid) instanceof Document written)
      return written;
    return isReadable(held) ? held : null;
  }

  /**
   * False for a record {@code vector.neighbors} handed on without reading it (issue #10973) that the read now finds gone: removed
   * from its bucket behind the index's back, so the index still answered it. The read is the one the caller is about to make
   * anyway, since it asks for the record to read it; a record already read costs nothing here.
   */
  private static boolean isReadable(final Document held) {
    if (!(held instanceof ImmutableDocument unread) || unread.getBuffer() != null)
      return true;
    try {
      unread.getPropertyNames();
      return true;
    } catch (final RecordNotFoundException e) {
      return false;
    }
  }

  /**
   * The record of a candidate row: the one it carries, as the current transaction sees it now, else the one {@code rid} loads.
   * Null when the record is gone, or is not a document (an internal record such as an edge segment has no properties to read).
   * Reusing the carried record spares the reranker functions a lookup of every candidate the upstream stage has just loaded
   * (issues #10129, #10170); see {@link #heldRecord} for what a row can carry and {@link #currentState} for why the carried
   * object is not answered as it is. A carried record the transaction deleted goes to the load, which finds nothing and drops the
   * candidate: the rare case pays one failed lookup so that the common one stays a pair of hash probes.
   * <p>
   * Null as well when the row is of a vector search and its record is no longer the one the search ranked (issue #15392): a
   * commit deleted it and gave its RID to another record, or gave it another vector, since the search scored it. The score of the
   * row is then that of no vector the record has, so the candidate is dropped, and never loaded by its RID, which would answer
   * the other record under that score. {@code vector.neighbors} hands such a record on unread (issue #10973), and a function
   * that takes it off the row with {@link #heldRecord}, instead of reading it through the row, has to ask here.
   *
   * @param row the candidate row, or null to load the record of {@code rid}
   */
  protected static Document candidateRecord(final BasicDatabase db, final Object row, final RID rid) {
    final Document held = row != null ? heldRecord(row, rid) : null;
    if (held != null) {
      // reads a record handed on unread: the question below is asked after the read
      final Document current = currentState(db, held);
      if (current == held && !carriesTheRankedRecord(row))
        return null;
      if (current != null)
        return current;
    } else if (row != null && saysItsRecordWasReplaced(row))
      return null;
    try {
      return db.lookupByRID(rid, true) instanceof Document document ? document : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * Reads a candidate row's similarity score: prefer {@code score} or {@code $score}
   * (similarity-shaped, higher = better), fall back to the negated {@code distance} field that
   * {@code vector.neighbors} emits (distance-shaped, lower = better - we flip the sign so the
   * rest of the pipeline can assume one direction). Returns {@link Float#NaN} when no recognisable
   * score field is present so callers can either skip the row or treat NaN as "missing score".
   * <p>
   * Critical: every function that consumes vector function output ({@code vector.fuse}, {@code vector.mmr},
   * {@code vector.boost}) MUST go through this helper, not its own variant. A bare-{@code score}-only extractor will silently
   * drop every row piped in from {@code vector.neighbors} (which emits {@code distance}) - exactly the silent-data-loss bug the
   * consolidation was meant to prevent. {@code vector.fuse} kept a private copy until issue #10879.
   */
  protected static float extractScoreFromRow(final Object row) {
    if (row instanceof Map<?, ?> m) {
      final Object score = m.get("score");
      if (score instanceof Number n) return n.floatValue();
      final Object dollar = m.get("$score");
      if (dollar instanceof Number n) return n.floatValue();
      final Object distance = m.get("distance");
      if (distance instanceof Number n) return -n.floatValue();
      return Float.NaN;
    }
    if (row instanceof Result r) {
      final Object score = r.getProperty("score");
      if (score instanceof Number n) return n.floatValue();
      final Object dollar = r.getProperty("$score");
      if (dollar instanceof Number n) return n.floatValue();
      final Object distance = r.getProperty("distance");
      if (distance instanceof Number n) return -n.floatValue();
      return Float.NaN;
    }
    return Float.NaN;
  }

  /**
   * The pre-filter of a k-NN search: the allow-list the {@code filter} and {@code where} options build together, tested by the
   * index as it meets each candidate rather than on the k rows it answered. Shared by {@code vector.neighbors} and the
   * Cypher {@code db.index.vector.queryNodes} (issue #10685), so both read the two options the same way.
   *
   * @return {@code null} when neither option is set (no filter); an EMPTY set when no record can satisfy them, which the
   * caller must answer with no rows (issue #8959)
   */
  public static Set<RID> parsePreFilter(final List<?> filter, final Object where, final String functionName,
      final CommandContext context) {
    // `where` restricts the candidates by a predicate on their record, tested as the search meets them instead of listing
    // every RID in scope up front as a `filter` subquery has to (issue #10169)
    return RecordPredicateRidSet.of(where, parseRidFilter(filter, functionName, context), functionName, context);
  }

  /**
   * Reads the {@code filter} option into the set of RIDs the search is allowed to answer. Besides a bare {@link RID},
   * an {@link Identifiable} or a RID string, an element may be the row a subquery produced (issue #7125): a
   * {@link Result} that wraps a record, or that projects exactly one RID-valued column such as {@code SELECT @rid}. One
   * level of nesting is flattened, so {@code (SELECT list(@rid) AS l ...).l} is accepted as well. Anything else keeps
   * throwing, so a typo in the subquery projection stays loud rather than silently filtering nothing.
   * <p>
   * Returns {@code null} only when the option is absent (no filter). A filter that resolves to no RIDs returns an EMPTY set,
   * which callers must answer with an empty result: no record can satisfy it, and handing it to the index as-is would read as
   * "no filter" and return records outside it (issue #8959).
   */
  protected static Set<RID> parseRidFilter(final List<?> items, final String functionName, final CommandContext context) {
    if (items == null)
      return null;

    final BasicDatabase db = context.getDatabase();
    final Set<RID> out = new HashSet<>(items.size());
    for (final Object item : items) {
      if (item == null)
        continue;

      if (item instanceof Collection<?> nested) {
        // ONE LEVEL OF NESTING: A LIST OF LISTS OF RIDS. A DEEPER LEVEL IS REJECTED BY ridOf() BELOW
        for (final Object inner : nested)
          if (inner != null)
            out.add(ridOf(inner, functionName, db));
      } else
        out.add(ridOf(item, functionName, db));
    }
    return out;
  }

  private static RID ridOf(final Object item, final String functionName, final BasicDatabase db) {
    if (item instanceof RID rid)
      return rid;
    if (item instanceof Identifiable id)
      return id.getIdentity();
    if (item instanceof String s) {
      // VALIDATED UP FRONT: RID(String) THROWS A DIFFERENT EXCEPTION FOR EACH WAY A STRING CAN BE MALFORMED
      if (!RID.is(s))
        throw new CommandSQLParsingException(
            "Option 'filter' for function '" + functionName + "' must contain RIDs, got: '" + s + "'");
      return db.newRID(s);
    }
    if (item instanceof Result row) {
      // THE ROW A SUBQUERY PRODUCED: EITHER A RECORD (SELECT FROM ...) OR A SINGLE RID-VALUED PROJECTION (SELECT @rid ...)
      if (row.isElement())
        return row.getElement().get().getIdentity();
      final Set<String> columns = row.getPropertyNames();
      if (columns.size() == 1) {
        final Object value = row.getProperty(columns.iterator().next());
        if (value instanceof RID || value instanceof Identifiable || value instanceof String)
          return ridOf(value, functionName, db);
      }
      throw new CommandSQLParsingException(
          "Option 'filter' for function '" + functionName + "' must contain RIDs, got a row with columns " + columns
              + ": project the RID alone, e.g. (SELECT @rid FROM ...)");
    }
    throw new CommandSQLParsingException(
        "Option 'filter' for function '" + functionName + "' must contain RIDs, got: " + item.getClass().getSimpleName());
  }

  /**
   * The group-key resolver of one grouped search-and-emit pass (issue #10002). It reads the {@code groupBy} field of a
   * candidate's record, answers {@link GroupAdmissionState#UNRESOLVED} when the record cannot be read, and remembers
   * the key it gave each RID, so every search of the pass - the per-index searches, the #8002 planner and its second
   * phase - groups a candidate the same way, and reads its record once rather than once per search.
   * <p>
   * The emit asks {@link #rankedUnder} whether the record it is about to return still has the key the searches ranked
   * it under. A commit that lands in between can change it: it can update the field, or delete the record and hand its
   * RID to a record it inserts, which then reads as found. Such a row opened, at the caller's cap, a group the searches
   * never filled, and the answer came back short with no stale candidate counted. The emit counts it as stale instead,
   * which is what it is: the searches ranked a record that no longer exists in that form.
   * <p>
   * A record the first lookup of the pass could not read stays {@link GroupAdmissionState#UNRESOLVED} for the rest of the
   * pass, even once its commit publishes it: every search of the pass skips it, so none of them ranks it and the emit never
   * sees it. The next pass, if the answer needs one, reads it afresh.
   * <p>
   * Thread-safe: the sparse function runs the searches of a pass on pool workers. Bounded by the candidates the pass
   * resolves, which the searches' own budgets cap (a grouped walk's candidate budget, {@code MAX_FETCH_CANDIDATES} on the
   * SQL side), and dropped with the pass.
   */
  protected static final class GroupKeyMemo implements Function<RID, Object> {
    /** Stands for a {@code null} key, which a {@link ConcurrentHashMap} cannot hold. */
    private static final Object                      NULL_KEY = new Object();
    private final        BasicDatabase               database;
    private final        String                      groupBy;
    private final        ConcurrentHashMap<RID, Object> keys  = new ConcurrentHashMap<>();

    protected GroupKeyMemo(final BasicDatabase database, final String groupBy) {
      this.database = database;
      this.groupBy = groupBy;
    }

    @Override
    public Object apply(final RID rid) {
      final Object known = keys.get(rid);
      if (known != null)
        return known == NULL_KEY ? null : known;
      Object key;
      try {
        key = readNestedField((Document) database.lookupByRID(rid, true), groupBy);
      } catch (final RecordNotFoundException e) {
        // Deleted by an overlapping commit, not yet published by one whose index rows the search already sees, or a
        // stale entry left by a restore: it belongs to no group, so no search lets it take a group slot
        key = GroupAdmissionState.UNRESOLVED;
      }
      // The first answer wins, so two searches racing on the same RID still agree
      final Object previous = keys.putIfAbsent(rid, key == null ? NULL_KEY : key);
      if (previous != null)
        return previous == NULL_KEY ? null : previous;
      return key;
    }

    /**
     * Whether a record about to be emitted with group key {@code key} still belongs to the group the searches ranked it
     * under. A RID no search resolved has nothing to disagree with. Compared by content, arrays included: the emit reads the
     * record again, so a {@code groupBy} on an array property hands it a new array equal to the one the search read, and an
     * identity comparison would count every such row as stale.
     */
    protected boolean rankedUnder(final RID rid, final Object key) {
      final Object known = keys.get(rid);
      return known == null || Objects.deepEquals(known == NULL_KEY ? null : known, key);
    }
  }

  /**
   * One grouped search-and-emit pass, asking each index for {@code fetchGroups} groups of {@code fetchGroupSize} members
   * and capping the answer at the caller's own group budget. Adds to {@code staleRids} every candidate the emit had to
   * skip because its record no longer resolved, or no longer resolved to the group the search ranked it under.
   */
  @FunctionalInterface
  protected interface GroupedSearchPass {
    ArrayList<Object> run(int fetchGroups, int fetchGroupSize, Set<RID> staleRids);
  }

  /**
   * The candidate budget of a grouped search, as the memory guard of {@code vector.neighbors} and
   * {@code vector.sparseNeighbors} measures it (issue #4071): five candidates per member slot.
   */
  protected static long groupedFetchBudget(final int groups, final int groupSize) {
    return Math.max((long) groups * groupSize * GROUPED_CANDIDATES_PER_ROW, (long) groups);
  }

  /**
   * Runs a grouped search, topping up an answer that a stale candidate left short (issue #9697, the grouped twin of
   * #9368 / #9692). A record deleted by a commit that overlaps the search can still be in an index's answer; the emit
   * skips it, which can cost a group one member or a whole group its place. So can a record a commit changed since the
   * index ranked it (issue #10002, see {@link GroupKeyMemo}). Each stale record therefore needs at most one more group
   * and one more member per group, so a short answer re-runs the pass with both budgets widened by the stale count.
   * <p>
   * Stops when the answer is full ({@code groups * groupSize} rows) or when no stale candidate was seen: the corpus or
   * allow-list has nothing more to give. A stale candidate says a commit overlapped the pass, since a record that is gone for
   * good (a restore leftover) has no group key and no search ranks it. So a short answer with stale candidates is never
   * taken for the real one: another pass ranks the records as they are by then. It asks for more as long as that can help:
   * <ul>
   *   <li>a pass that met new stale candidates widens both budgets by their number, and at least doubles them when it did not
   *   grow: under steady churn every pass meets the records deleted while it ran (issue #10002);</li>
   *   <li>past {@code maxFetchCandidates} the widened budgets are scaled down to it (issue #15727). The stale count is added to
   *   both dimensions, so a few passes that race a writer get there whatever the corpus holds;</li>
   *   <li>a pass that did not grow and met only stale candidates the pass before had met keeps its budgets. They are not
   *   evidence of a lasting state either: an insert takes the RID a delete freed, and the next commit deletes it again.</li>
   * </ul>
   * The passes of the last two kinds are bounded by {@link #MAX_GROUPED_EXTRA_PASSES}, the ones that widen by the budget. So the
   * answer is short of what the corpus holds only when a writer overlapped every one of them.
   * <p>
   * The answer returned is the largest one seen, the fresher on a tie, so when a delete landing between two passes made
   * the later one smaller, the older answer that wins can hold a record deleted since - the same best-effort contract as
   * any answer read without a snapshot.
   */
  protected static ArrayList<Object> searchGroupedWithStaleTopUp(final int groups, final int groupSize,
      final int maxFetchCandidates, final GroupedSearchPass pass) {
    final long fullAnswer = (long) groups * groupSize;
    int fetchGroups = groups;
    int fetchGroupSize = groupSize;
    int extraPasses = 0;
    Set<RID> previousStale = Set.of();
    ArrayList<Object> best = null;
    while (true) {
      final Set<RID> stale = new HashSet<>();
      final ArrayList<Object> result = pass.run(fetchGroups, fetchGroupSize, stale);
      final boolean grew = best == null || result.size() > best.size();
      if (best == null || result.size() >= best.size())
        best = result;
      if (best.size() >= fullAnswer || stale.isEmpty())
        return best;
      final boolean metNewStale = !previousStale.containsAll(stale);
      previousStale = stale;
      if (!grew && !metNewStale) {
        if (++extraPasses > MAX_GROUPED_EXTRA_PASSES)
          return best;
        continue;
      }
      // A pass that grew needs only room for what it met. One that did not grow while meeting new stale candidates is
      // racing a writer that deletes what the searches rank: it at least doubles both budgets, so the passes such a race
      // costs grow with the log of the budget rather than with it
      int nextGroups = fetchGroups + (grew ? stale.size() : Math.max(stale.size(), fetchGroups));
      int nextGroupSize = fetchGroupSize + (grew ? stale.size() : Math.max(stale.size(), fetchGroupSize));
      if (groupedFetchBudget(nextGroups, nextGroupSize) > maxFetchCandidates) {
        if (++extraPasses > MAX_GROUPED_EXTRA_PASSES)
          return best;
        // Both scaled by the same factor, and neither below what the last pass asked for, which fits the cap
        final int maxRows = maxFetchCandidates / GROUPED_CANDIDATES_PER_ROW;
        final double scale = Math.sqrt(maxRows / ((double) nextGroups * nextGroupSize));
        nextGroups = Math.min(Math.max(fetchGroups, (int) (nextGroups * scale)), maxRows / fetchGroupSize);
        nextGroupSize = Math.max(fetchGroupSize, Math.min(nextGroupSize, maxRows / nextGroups));
      }
      fetchGroups = nextGroups;
      fetchGroupSize = nextGroupSize;
    }
  }
}
