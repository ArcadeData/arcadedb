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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * The vertices of a label whose property may satisfy a {@code CONTAINS}, {@code STARTS WITH} or {@code ENDS WITH}, found with the
 * Cypher TEXT index on the property (issue #13472). The index holds the case-sensitive trigrams of each value, so a value matching
 * the pattern holds every trigram of the pattern: the records holding them all are the candidates. A candidate may hold them
 * without matching ({@code 'abcXbcd'} holds both trigrams of {@code 'abcd'}), so the predicate is evaluated on each of them, as a
 * pushed-down filter here or the Filter above: the answer is the one of a label scan.
 * <p>
 * A pattern shorter than a trigram cannot be narrowed by the index, and its search is the scan of the label. So is a pattern holding
 * half a surrogate pair: Cypher compares strings by chars, the index splits them by code points, so such a pattern can match a value
 * whose trigrams it does not hold. A pattern that is not a string answers no row, as the predicate does.
 */
public class NodeTextIndexSearch extends AbstractPhysicalOperator {
  private final String                          variable;
  private final String                          label;
  private final String                          propertyName;
  private final StringMatchExpression.MatchType matchType;
  private final Expression                      pattern;
  private final String                          indexName;
  private       BooleanExpression               whereFilter;
  private       Map<String, Object>             patternProperties;

  public NodeTextIndexSearch(final String variable, final String label, final String propertyName,
      final StringMatchExpression.MatchType matchType, final Expression pattern, final String indexName, final double estimatedCost,
      final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.label = label;
    this.propertyName = propertyName;
    this.matchType = matchType;
    this.pattern = pattern;
    this.indexName = indexName;
  }

  /**
   * Adds a predicate the search decides per candidate, the one it was built from included: a candidate holding every trigram of the
   * pattern may still not match it. Several pushed predicates are ANDed together.
   */
  public void pushDownFilter(final BooleanExpression filter) {
    this.whereFilter = whereFilter == null ? filter : new LogicalExpression(LogicalExpression.Operator.AND, whereFilter, filter);
  }

  public BooleanExpression getWhereFilter() {
    return whereFilter;
  }

  /**
   * The node pattern's inline property map, handed to the label scan a pattern too short for a trigram falls back to: it lets a
   * partitioned type be read through the one bucket the map pins.
   */
  public void setPatternProperties(final Map<String, Object> patternProperties) {
    this.patternProperties = patternProperties;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final DocumentType type = context.getDatabase().getSchema().getTypeOrNull(label);
    // A non-vertex type with the same name (edge/document type) matches no node pattern (issue #5194)
    if (!(type instanceof VertexType))
      return emptyResultSet();

    // A user who may not read the label is refused whatever the pattern is, as the walk of its buckets does (issue #11904)
    requireReadable(context, label);

    final Object resolved = RowIndependentValues.resolve(pattern, context);
    // CONTAINS of a pattern that is not a string is null, which no row satisfies
    if (!(resolved instanceof String text))
      return emptyResultSet();

    final Set<String> trigrams = hasUnpairedSurrogate(text) ? Set.of() : TextTrigramAnalyzer.distinctTrigrams(text);
    if (trigrams.isEmpty()) {
      // nothing the index can narrow: every vertex of the label is a candidate
      final NodeByLabelScan scan = new NodeByLabelScan(variable, label, estimatedCost, estimatedCardinality, whereFilter);
      scan.setPatternProperties(patternProperties);
      return scan.execute(context, nRecords);
    }

    final TypeIndex index = resolveIndex(context);
    final boolean inheritedIndex = Labels.isInheritedIndex(index, label);
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      // the candidates, as parallel arrays of their bucket and position: no RID object per candidate
      private       int[]              bucketIds;
      private       long[]             positions;
      private       int                next        = 0;
      private       OperationHeapLimit heapLimit   = null;
      private final List<Result>       buffer      = new ArrayList<>();
      private       int                bufferIndex = 0;
      private       boolean            initialized = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        fetchMore(nRecords > 0 ? nRecords : 100);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;
        if (!initialized) {
          initialized = true;
          try {
            collectCandidates();
          } catch (final RuntimeException | Error e) {
            // what the collection charged goes back to the budget all queries share, not when the caller closes the set
            releaseCandidates();
            throw e;
          }
        }

        final DatabaseInternal database = context.getDatabase();
        while (buffer.size() < n && bucketIds != null && next < bucketIds.length) {
          guard.checkPeriodically(next);
          final RID rid = new RID(bucketIds[next], positions[next]);
          ++next;

          // Reject a record of another type in the hierarchy without loading it: its bucket says which type it belongs to (#7021)
          if (inheritedIndex && !Labels.carriesLabel(database.getSchema(), rid, label))
            continue;

          final Vertex vertex;
          try {
            vertex = (Vertex) database.lookupByRID(rid, true);
          } catch (final RecordNotFoundException e) {
            // deleted by a commit since its postings were read: it is no answer any more
            continue;
          }
          final ResultInternal result = new ResultInternal();
          result.setProperty(variable, vertex);

          // the predicate the candidate may hold every trigram of without satisfying, and the other pushed-down ones
          if (whereFilter != null && !whereFilter.evaluate(result, context))
            continue;

          buffer.add(result);
        }
        if (bucketIds != null && next >= bucketIds.length)
          releaseCandidates();
      }

      /**
       * The records holding every trigram: the postings of the first trigram, narrowed by those of each other one. Read from one
       * set of sub-indexes, and only when the index is whole: one a concurrent CREATE, REBUILD or DROP INDEX is changing holds the
       * postings of the buckets it has built so far, or of the sub-indexes a drop has not taken away yet, and answers short with no
       * error otherwise (issue #14062).
       */
      private void collectCandidates() {
        // the snapshot first, then the readiness: a build that completes between the two is then caught by isUnchangedSince below
        final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
        if (!index.isReadyForQueries())
          throw new StaleIndexException("Index '" + indexName + "' is not ready for queries: it is being built, rebuilt or dropped");
        heapLimit = OperationHeapLimit.of(context, "record addresses", "NodeTextIndexSearch");
        RidHashSet candidates = null;
        long chargedBytes = 0L;
        for (final String trigram : trigrams) {
          guard.check();
          final RidHashSet narrowed = new RidHashSet();
          long narrowedBytes = 0L;
          for (final IndexInternal bucketIndex : subIndexes) {
            if (!(bucketIndex instanceof LSMTreeFullTextIndex fullText))
              continue;
            try (final IndexCursor cursor = fullText.getToken(trigram)) {
              int read = 0;
              while (cursor.hasNext()) {
                guard.checkPeriodically(++read);
                final Identifiable posting = cursor.next();
                if (posting == null)
                  continue;
                final RID rid = posting.getIdentity();
                if ((candidates == null || candidates.contains(rid.getBucketId(), rid.getPosition()))
                    && !narrowed.contains(rid.getBucketId(), rid.getPosition())) {
                  // the elements held at once: the candidates so far, reachable while the set narrowing them is built
                  heapLimit.check(narrowed.size() + 1L + (candidates == null ? 0 : candidates.size()));
                  narrowed.add(rid.getBucketId(), rid.getPosition());
                  heapLimit.charge(RidHashSet.BYTES_PER_ENTRY);
                  narrowedBytes += RidHashSet.BYTES_PER_ENTRY;
                }
              }
            } catch (final IllegalArgumentException e) {
              // a drop under way deletes the file of a sub-index under the read: "File with id n was not found"
              if (TypeIndex.isStaleRead(index, e))
                throw new StaleIndexException("Index '" + indexName + "' was dropped or rebuilt while it was read", e);
              throw e;
            }
          }
          if (chargedBytes > 0L)
            heapLimit.release(chargedBytes);
          candidates = narrowed;
          chargedBytes = narrowedBytes;
          if (candidates.isEmpty())
            break;
        }

        // every posting list was read, so the answer is short when the sub-indexes it came from are not the index's any more
        if (!index.isUnchangedSince(subIndexes))
          throw new StaleIndexException("Index '" + indexName + "' was dropped or rebuilt while it was read");

        final int size = candidates == null ? 0 : candidates.size();
        // the arrays are charged before the set is released: both are held while it is copied
        heapLimit.charge((long) size * (Integer.BYTES + Long.BYTES));
        bucketIds = new int[size];
        positions = new long[size];
        if (size > 0) {
          final int[] i = { 0 };
          candidates.forEach((bucketId, offset) -> {
            bucketIds[i[0]] = bucketId;
            positions[i[0]++] = offset;
          });
        }
        // the set goes, the arrays stay
        heapLimit.release(chargedBytes);
      }

      private void releaseCandidates() {
        bucketIds = null;
        positions = null;
        if (heapLimit != null) {
          heapLimit.release();
          heapLimit = null;
        }
      }

      @Override
      public void close() {
        releaseCandidates();
      }
    };
  }

  /** The TEXT index the plan was built with, or a refusal when the schema no longer offers it: no row would be a wrong answer. */
  private TypeIndex resolveIndex(final CommandContext context) {
    final Index index = context.getDatabase().getSchema().existsIndex(indexName) ?
        context.getDatabase().getSchema().getIndexByName(indexName) :
        null;
    if (!(index instanceof TypeIndex typeIndex) || !TextTrigramAnalyzer.isTextIndex(typeIndex) || !typeIndex.getPropertyNames()
        .equals(List.of(propertyName)))
      throw new CommandExecutionException(
          "Index '" + indexName + "' on type '" + label + "' is no longer available: re-plan the query");
    return typeIndex;
  }

  /** Whether {@code text} holds half a surrogate pair, which the trigrams of the index, split by code points, cannot hold. */
  private static boolean hasUnpairedSurrogate(final String text) {
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (Character.isHighSurrogate(c)) {
        if (i + 1 >= text.length() || !Character.isLowSurrogate(text.charAt(i + 1)))
          return true;
        ++i;
      } else if (Character.isLowSurrogate(c))
        return true;
    }
    return false;
  }

  private static ResultSet emptyResultSet() {
    return new ResultSet() {
      @Override
      public boolean hasNext() {
        return false;
      }

      @Override
      public Result next() {
        throw new NoSuchElementException();
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "NodeTextIndexSearch";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ NodeTextIndexSearch");
    sb.append("(").append(variable).append(":").append(label).append(")");
    sb.append(" [index=").append(indexName);
    sb.append(", ").append(propertyName).append(' ').append(matchType.name().replace('_', ' ')).append(' ').append(pattern.getText());
    if (whereFilter != null)
      sb.append(", filter: ").append(whereFilter.getText());
    sb.append(", cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    return sb.toString();
  }

  public String getVariable() {
    return variable;
  }

  public String getLabel() {
    return label;
  }

  public String getPropertyName() {
    return propertyName;
  }

  public String getIndexName() {
    return indexName;
  }
}
