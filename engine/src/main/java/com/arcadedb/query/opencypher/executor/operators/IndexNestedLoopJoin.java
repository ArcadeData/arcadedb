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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.RidHashSet;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Joins a node pattern onto the rows of the rest of the pattern by seeking an index for each row: {@code MATCH (a:T),
 * (b:T) WHERE b.y = a.x} with an index on {@code T.y} looks up, for every {@code a}, the {@code b} whose {@code y} is
 * {@code a.x}, instead of crossing every {@code a} with every {@code b} (issue #8584). Nothing is buffered: the memory
 * the join holds does not grow with either side.
 * <p>
 * The key columns cover a leading prefix of the index, each from a conjunct {@code b.p = expression}: an expression of
 * the left row, or a literal or a parameter. The rest of the WHERE is still evaluated above the join, and the
 * conjuncts on {@code b} alone before a sought row is merged, so the seek only has to never lose a row the WHERE
 * accepts. An index converts a key to the type of its property, which the Cypher {@code =} does not: a key it could
 * convert into a value the comparison would not call equal only adds rows the WHERE drops, and a key whose equality
 * the conversion cannot follow - a number against a string property, which equals a string spelling a RID, a temporal,
 * a list - reads the whole label for that row, as a product would. A DOUBLE or a FLOAT against a DECIMAL property equals every
 * decimal that narrows to it, each under a key of its own: the keys around it are read, as a range of the ordered index (#15794).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class IndexNestedLoopJoin extends AbstractPhysicalOperator {
  private enum KeyUse {SEEK, SCAN, NONE}

  /** 2^53: past it a double no longer tells consecutive longs apart. */
  private static final double MAX_EXACT_DOUBLE_INTEGER = 9_007_199_254_740_992.0;

  private final String            variable;
  private final String            label;
  private final String            indexName;
  /** Every property of the index, in key order. */
  private final List<String>      indexProperties;
  /** The value of each leading key column: {@link EquiJoinKey#evaluateLeft} reads it from the left row. */
  private final EquiJoinKey[]     keys;
  /** The WHERE conjuncts that read the sought node alone, or null. */
  private final BooleanExpression rightFilter;
  /** Whether the statement can write a key of the index, see {@link #setStatementWritesKey}. */
  private       boolean           statementWritesKey;
  /** Per key, the comparison it was written as when the join decides it, see {@link #decideKeys}; null otherwise. */
  private       ComparisonExpression[] keyComparisons;

  public IndexNestedLoopJoin(final PhysicalOperator left, final String variable, final String label, final String indexName,
      final List<String> indexProperties, final EquiJoinKey[] keys, final BooleanExpression rightFilter,
      final double estimatedCost, final long estimatedCardinality) {
    super(left, estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.label = label;
    this.indexName = indexName;
    this.indexProperties = indexProperties;
    this.keys = keys;
    this.rightFilter = rightFilter;
  }

  /**
   * Tells the join that the statement can write a key of the index it seeks (issue #10251, the Halloween problem): a key
   * shorter than the index walks the entries sharing that prefix, and a write of a trailing key moves the entry ahead of
   * the cursor, so each left row then serves each vertex once. That holds the vertices of one left row's prefix as RIDs,
   * forgotten at the next row. The keys around a DOUBLE or FLOAT sought in a DECIMAL key are such a walk too, whole key or not
   * (#15794). An exact whole key is answered at once and needs nothing.
   */
  public void setStatementWritesKey(final boolean statementWritesKey) {
    this.statementWritesKey = statementWritesKey;
  }

  /**
   * Makes the join decide the keys read from the left row (#15778): each key is evaluated once per left row, as the steps resolve an
   * inline value once per row (#12179), and every row the join hands on holds it by the Cypher {@code =} it was written as, so the
   * WHERE above does not evaluate it again. A null entry is a key the join does not decide (a constant, decided with the node).
   */
  public void decideKeys(final ComparisonExpression[] comparisons) {
    this.keyComparisons = comparisons;
  }

  public List<String> getIndexProperties() {
    return indexProperties;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    // A user who may not read the label is refused whatever the keys are, as the walk of its buckets does (issue #11904)
    requireReadable(context, label);
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private ResultSet leftResults;
      private boolean   initialized = false;
      private boolean   finished    = false;

      private TypeIndex index;
      private boolean   inheritedIndex;
      private boolean   wholeKey;
      // Whether the cursor of the current left row walks a range of the index, which a write of the statement can move entries along
      private boolean   walksRange;
      private Type[]    keyTypes;
      // Per key: the indexed property's declaration, which reads a text written into it as its own type, and stores a boolean
      // written into a STRING as its text
      private Property[] declared;
      private Schema    schema;

      private Result                         currentLeft;
      private IndexCursor                    cursor;
      private Iterator<? extends Identifiable> scan;
      // The vertices the range of the current left row served, when the statement writes a key of the index
      private RidHashSet                     servedForLeftRow;
      // ... charged to the heap budget all queries share (issue #9792), and given back at the next left row
      private OperationHeapLimit             servedHeapLimit;
      private Result                         pending;
      // The row handed on next, when the join decides its keys and so merged it to test them
      private Result                         pendingMerged;
      // The values the keys evaluated to on the current left row
      private Object[]                       leftValues;
      // The last row the conjuncts on the node rejected, rebound to the next vertex instead of a new row (issue #10818)
      private ResultInternal                 rejectedRight;

      @Override
      public boolean hasNext() {
        if (pending != null)
          return true;
        if (finished)
          return false;
        if (!initialized)
          initialize();
        return advance();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result rightRow = pending;
        pending = null;
        if (pendingMerged != null) {
          final Result merged = pendingMerged;
          pendingMerged = null;
          return merged;
        }
        return merge(rightRow);
      }

      // The sought node's variable is bound by no other part of the pattern, so it overwrites nothing
      private Result merge(final Result rightRow) {
        final ResultInternal merged = new ResultInternal();
        for (final String property : currentLeft.getPropertyNames())
          merged.setProperty(property, currentLeft.getProperty(property));
        merged.setProperty(variable, rightRow.getProperty(variable));
        return merged;
      }

      private void initialize() {
        initialized = true;
        schema = context.getDatabase().getSchema();
        final DocumentType type = schema.getTypeOrNull(label);
        // A non-vertex type with the same name matches no node pattern (issue #5194)
        if (!(type instanceof VertexType)) {
          finish();
          return;
        }
        // The very index the planner chose, by name: one dropped and created again with other properties or of another
        // kind since the plan was made (a hash index cannot walk the key prefix a range seek needs) asks for a new plan
        index = namedIndex();
        if (index == null)
          throw new StaleIndexException(
              "Index '" + indexName + "' on type '" + label + "' is no longer available: re-plan the query");
        inheritedIndex = Labels.isInheritedIndex(index, label);
        wholeKey = keys.length == index.getPropertyNames().size();
        keyTypes = index.getKeyTypes();
        declared = new Property[keys.length];
        final DocumentType indexedType = schema.existsType(index.getTypeName()) ? schema.getType(index.getTypeName()) : null;
        for (int i = 0; i < keys.length && indexedType != null; i++)
          declared[i] = indexedType.getPolymorphicPropertyIfExists(indexProperties.get(i));
        leftResults = child.execute(context, nRecords);
      }

      private boolean advance() {
        while (!finished) {
          final Result rightRow = nextRight();
          if (rightRow != null) {
            if (keyComparisons != null) {
              final Result merged = merge(rightRow);
              if (!EquiJoinKey.holds(keys, keyComparisons, leftValues, merged, context))
                continue;
              pendingMerged = merged;
            }
            pending = rightRow;
            return true;
          }

          if (!leftResults.hasNext()) {
            finish();
            break;
          }
          currentLeft = leftResults.next();
          openRight();
        }
        return false;
      }

      // The next row of the node sought for the current left row that passes the conjuncts on the node alone
      private Result nextRight() {
        while (true) {
          guard.check();
          final Identifiable identifiable;
          if (cursor != null && cursor.hasNext())
            identifiable = cursor.next();
          else if (scan != null && scan.hasNext())
            identifiable = scan.next();
          else {
            closeRight();
            return null;
          }

          // A range answers null at its tail when the keys left are all deleted
          if (identifiable == null)
            continue;

          // A record of another type in the hierarchy is rejected without loading it (issue #7021)
          if (cursor != null && inheritedIndex && !Labels.carriesLabel(schema, identifiable, label))
            continue;

          // An entry the statement moved further along the range it walks: the vertex was served already (issue #10251)
          if (cursor != null && servedForLeftRow != null && walksRange) {
            if (!servedForLeftRow.add(identifiable.getIdentity()))
              continue;
            servedHeapLimit.charge(RidHashSet.BYTES_PER_ENTRY);
          }

          final Vertex vertex;
          try {
            vertex = identifiable.asVertex();
          } catch (final RecordNotFoundException e) {
            // DELETED BY A CONCURRENT COMMIT SINCE THE INDEX ANSWERED: NOTHING TO MATCH (ISSUE #14058)
            continue;
          }
          // OUTSIDE THE CATCH: A RECORD THE PUSHED PREDICATE READS AND FINDS GONE FAILS THE QUERY, AS IN A FILTER (ISSUE #11873)
          ResultInternal row = rejectedRight;
          rejectedRight = null;
          if (row == null || !row.rebindSingleProperty(variable, vertex)) {
            row = new ResultInternal();
            row.setProperty(variable, vertex);
          }
          if (rightFilter == null || Boolean.TRUE.equals(rightFilter.evaluateTernary(row, context)))
            return row;
          rejectedRight = row;
        }
      }

      private void openRight() {
        final Object[] key = new Object[keys.length];
        if (keyComparisons != null && leftValues == null)
          leftValues = new Object[keys.length];
        KeyUse use = KeyUse.SEEK;
        for (int i = 0; i < keys.length; i++) {
          key[i] = keys[i].evaluateLeft(currentLeft, context);
          if (leftValues != null)
            leftValues[i] = key[i];
          key[i] = declaredKey(declared[i], key[i], context.getDatabase());
          final KeyUse keyUse = keyUse(key[i], keyTypes[i]);
          if (keyUse == KeyUse.NONE)
            // The WHERE cannot hold for this left row
            return;
          if (keyUse == KeyUse.SCAN)
            use = KeyUse.SCAN;
          else if (key[i] instanceof Float f && keyTypes[i] != Type.DECIMAL)
            // Cypher reads a float through its decimal form: the index would widen its bits instead. A DECIMAL key is sought around
            // the float itself: the decimals that narrow to it spread wider than the ones that narrow to its double
            key[i] = Type.widenFloat(f);
        }

        if (use == KeyUse.SEEK && (index != null || reresolveIndex())) {
          try {
            cursor = seek(key);
            if (cursor != null)
              return;
          } catch (final IndexException e) {
            // A DROP or REBUILD INDEX since the statement began, after rows were handed out: this row reads the label, as the steps
            // do (#9651), and a later row seeks the index of that name again once one is ready (#15778)
            index = null;
          } catch (final IllegalArgumentException e) {
            // A key the index refuses to convert, or a sub-index a drop deleted under the read: read the label, where the comparison
            // decides
            if (TypeIndex.isStaleRead(index, e))
              index = null;
          }
        }
        @SuppressWarnings("unchecked")
        final Iterator<? extends Identifiable> all = (Iterator<? extends Identifiable>) (Object) context.getDatabase()
            .iterateType(label, true);
        scan = all;
      }

      // The index the planner chose, by name and properties: one dropped and created again with other properties since the plan
      // was made is not it
      private TypeIndex namedIndex() {
        final Index named = schema.existsIndex(indexName) ? schema.getIndexByName(indexName) : null;
        return named instanceof TypeIndex typeIndex && typeIndex.getPropertyNames().equals(indexProperties) ? typeIndex : null;
      }

      // After the index went stale under the statement: whether an index of that name is ready again, a rebuilt one
      private boolean reresolveIndex() {
        final TypeIndex named = namedIndex();
        if (named == null || !named.isReadyForQueries())
          return false;
        index = named;
        inheritedIndex = Labels.isInheritedIndex(named, label);
        return true;
      }

      // A key covering every index property is a single-entry lookup; a prefix is a range of the ordered index. Both read through the
      // guarded readers: an index a concurrent CREATE, REBUILD or DROP INDEX is changing answers short with no error otherwise
      // (issue #14062). Null when the index cannot answer the key and the label has to be read
      private IndexCursor seek(final Object[] key) {
        // A DOUBLE or a FLOAT equals every decimal that narrows to it: the keys around it are read and the comparison keeps the equal
        // ones (#15794). An index with no key order, one created again under the name of the one planned on, cannot read them
        final boolean aroundDecimal = FloatingKeyBound.hasLossyDecimal(keyTypes, key);
        if (aroundDecimal && !index.supportsOrderedIterations())
          return null;
        walksRange = aroundDecimal || !wholeKey;
        if (!walksRange)
          return ConsistentKeyLookup.getForQuery(context.getDatabase(), index, key);
        if (statementWritesKey)
          // Each left row walks its range afresh, so what it has served is forgotten with the row before
          if (servedForLeftRow == null) {
            servedForLeftRow = new RidHashSet();
            servedHeapLimit = OperationHeapLimit.of(context, "record addresses", "IndexNestedLoopJoin");
          } else {
            servedForLeftRow.clear();
            servedHeapLimit.release();
          }
        return aroundDecimal ?
            index.rangeForQuery(true, FloatingKeyBound.widenedDecimals(keyTypes, key, false), true,
                FloatingKeyBound.widenedDecimals(keyTypes, key, true), true) :
            index.rangeForQuery(true, key, true, key, true);
      }

      private void closeRight() {
        if (cursor != null) {
          // An index cursor holds its file until closed (issue #5635)
          cursor.close();
          cursor = null;
        }
        scan = null;
      }

      private void finish() {
        finished = true;
        currentLeft = null;
        rejectedRight = null;
        closeRight();
        servedForLeftRow = null;
        if (servedHeapLimit != null) {
          servedHeapLimit.release();
          servedHeapLimit = null;
        }
        if (leftResults != null) {
          leftResults.close();
          leftResults = null;
        }
      }

      @Override
      public void close() {
        pending = null;
        pendingMerged = null;
        finish();
      }
    };
  }

  /**
   * The key a value is sought under in the index of {@code property}: what a write of the value stores there, when the
   * declaration converts it through the text form. A boolean is stored in a property declared STRING as "true" or "false"
   * (issue #9695), and a text written into any other declaration as that type, 5 for '5' in an INTEGER (issue #9794). A
   * number against a STRING stays itself: it also equals a text spelling the RID it encodes, which no single key covers.
   */
  private static Object declaredKey(final Property property, final Object value, final Database database) {
    if (property == null || value == null)
      return value;
    if (property.getType() == Type.STRING)
      return value instanceof Boolean b ? b.toString() : value;
    if (!(value instanceof String text) || RID.is(text))
      return value;
    final Object stored = InlineProperties.declaredValue(property, database, text);
    return stored != null ? stored : value;
  }

  /**
   * How a key value can be looked up in an index of the given key type: sought, never equal to what the property
   * holds, or only found by reading every record, when the index conversion cannot follow the Cypher equality.
   */
  private static KeyUse keyUse(final Object value, final Type keyType) {
    if (value == null)
      return KeyUse.NONE;

    switch (keyType) {
    case STRING:
      // A boolean too: a declared STRING arrives here as its stored text, and where nothing is declared (a Cypher index
      // created before the data) the index keys the boolean by its text, which the seek converts to as well. A text
      // spelling it found that way is dropped by the comparison (issue #11587)
      if (value instanceof String || value instanceof Boolean)
        return KeyUse.SEEK;
      // A number equals a string spelling the RID it encodes as well as the text it was stored as in a property declared
      // STRING (issue #9695): no single text key covers both, so the label is read and the comparison decides
      return KeyUse.SCAN;
    case BYTE:
    case SHORT:
    case INTEGER:
    case LONG:
      if (value instanceof Number number)
        return integralKeyUse(number, keyType);
      if (value instanceof String string)
        return RID.is(string) ? KeyUse.SCAN : KeyUse.NONE;
      if (value instanceof Boolean)
        return KeyUse.NONE;
      return KeyUse.SCAN;
    case FLOAT:
    case DOUBLE:
      if (value instanceof Number number)
        return number instanceof Double d && d.isNaN() || number instanceof Float f && f.isNaN() ? KeyUse.NONE : KeyUse.SEEK;
      if (value instanceof String string)
        return RID.is(string) ? KeyUse.SCAN : KeyUse.NONE;
      if (value instanceof Boolean)
        return KeyUse.NONE;
      return KeyUse.SCAN;
    case DECIMAL:
      if (value instanceof Number number)
        return decimalKeyUse(number);
      // A text the declaration reads as a decimal arrives here as that decimal
      if (value instanceof String string)
        return RID.is(string) ? KeyUse.SCAN : KeyUse.NONE;
      if (value instanceof Boolean)
        return KeyUse.NONE;
      return KeyUse.SCAN;
    case BOOLEAN:
      if (value instanceof Boolean)
        return KeyUse.SEEK;
      if (value instanceof String || value instanceof Number)
        return KeyUse.NONE;
      return KeyUse.SCAN;
    default:
      return KeyUse.SCAN;
    }
  }

  /**
   * A number against an integral property: the property only holds integers of its type's range, so a fraction or a
   * number out of the range equals none of them - and the index would refuse to narrow it. A double past 2^53 stands
   * for several longs the Cypher equality, which compares a long and a double as doubles, calls equal to it - and so does
   * 2^53 itself, which the long 2^53 + 1 rounds to.
   */
  private static KeyUse integralKeyUse(final Number number, final Type keyType) {
    final long value;
    if (number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte)
      value = number.longValue();
    else if (number instanceof Double || number instanceof Float || number instanceof BigDecimal) {
      final double d = number instanceof Float f ? Type.widenFloat(f) : number.doubleValue();
      if (Double.isNaN(d) || d != Math.rint(d))
        return KeyUse.NONE;
      // 2^53 itself too: the long 2^53 + 1 widens to it
      if (Math.abs(d) >= MAX_EXACT_DOUBLE_INTEGER)
        return KeyUse.SCAN;
      value = (long) d;
    } else
      return KeyUse.SCAN;

    final long min;
    final long max;
    switch (keyType) {
    case BYTE -> {
      min = Byte.MIN_VALUE;
      max = Byte.MAX_VALUE;
    }
    case SHORT -> {
      min = Short.MIN_VALUE;
      max = Short.MAX_VALUE;
    }
    case INTEGER -> {
      min = Integer.MIN_VALUE;
      max = Integer.MAX_VALUE;
    }
    default -> {
      min = Long.MIN_VALUE;
      max = Long.MAX_VALUE;
    }
    }
    return value < min || value > max ? KeyUse.NONE : KeyUse.SEEK;
  }

  /**
   * A number against a DECIMAL property: an integer or a decimal is its exact key, a finite DOUBLE or FLOAT is sought through the keys
   * around it ({@link FloatingKeyBound}). An infinity is no decimal and has no key, yet the comparison, made in double precision,
   * calls a decimal past the range of a double equal to it: the label is read (#15794).
   */
  private static KeyUse decimalKeyUse(final Number number) {
    if (number instanceof Double || number instanceof Float) {
      final double d = number.doubleValue();
      if (Double.isNaN(d))
        return KeyUse.NONE;
      return Double.isInfinite(d) ? KeyUse.SCAN : KeyUse.SEEK;
    }
    return number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte
        || number instanceof BigDecimal || number instanceof BigInteger ? KeyUse.SEEK : KeyUse.SCAN;
  }

  /**
   * Whether this join can seek a key column of the given type in an index of the given kind: the types of {@link #isSeekableKeyType},
   * and a DECIMAL in an index that walks its keys in order, which finds the decimals a DOUBLE or a FLOAT equals around it (#15794). A
   * hash index finds one key at a time: a DOUBLE of the left row would read the whole label, once per row.
   */
  public static boolean canSeek(final Type keyType, final Schema.INDEX_TYPE indexType) {
    return isSeekableKeyType(keyType) || keyType == Type.DECIMAL && indexType == Schema.INDEX_TYPE.LSM_TREE;
  }

  /**
   * The index key types every seek by a value of the left row can use, the one across the indexes of several types included: the others
   * go through a conversion the Cypher equality does not make. See {@link #canSeek} for what this join seeks besides.
   */
  public static boolean isSeekableKeyType(final Type type) {
    return switch (type) {
      case STRING, BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, BOOLEAN -> true;
      default -> false;
    };
  }

  @Override
  public String getOperatorType() {
    return "IndexNestedLoopJoin";
  }

  @Override
  public String explain(final int depth) {
    final String indent = getIndent(depth);
    final StringBuilder sb = new StringBuilder();
    sb.append(indent).append("+ IndexNestedLoopJoin(").append(variable).append(":").append(label).append(")");
    sb.append(" [index=").append(indexName);
    for (int i = 0; i < keys.length; i++)
      sb.append(", ").append(indexProperties.get(i)).append("=").append(keys[i].left().getText());
    sb.append("]");
    if (rightFilter != null)
      sb.append(" [filter: ").append(rightFilter.getText()).append("]");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    return sb.toString();
  }

  public String getVariable() {
    return variable;
  }

  public String getLabel() {
    return label;
  }
}
