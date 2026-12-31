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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.ImmutableVertex;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.executor.operators.CartesianProduct;
import com.arcadedb.query.opencypher.executor.operators.EquiJoinKey;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelScan;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.executor.operators.RowBuffer;
import com.arcadedb.query.opencypher.executor.operators.ValueHashJoin;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.BiPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the openCypher {@code CartesianProduct} operator: closing the product closes both inputs, the right
 * input is not drained before the first row, and the buffer it replays the right input from holds large inputs by RID
 * while answering the same rows.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherCartesianProductTest {
  /**
   * Issue #7010: two defects in the openCypher {@code CartesianProduct} physical operator.
   * <ol>
   *   <li>its {@code ResultSet.close()} was an empty method, so it never reached either child and an
   *       index-backed child kept its cursor open for as long as the plan was retained (the chaining
   *       contract established by #5635);</li>
   *   <li>the right input was drained into a list in full before the first row was emitted, so a
   *       {@code LIMIT 1} probe over a big type paid for the whole type in heap and in scan work.</li>
   * </ol>
   * The operator is exercised directly here: the row counts and the close calls of a Cartesian product
   * are not observable from the outside of a query, and the end-to-end tests at the bottom only pin the
   * result semantics that the streaming rewrite must not change.
   */
  @Nested
  class ProductCloseAndStreaming {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/CypherCartesianProductTest-productClose").create();
      database.getSchema().createVertexType("Item");
      database.transaction(() -> {
        for (int i = 0; i < 4; i++)
          database.newVertex("Item").set("id", i).save();
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---------------------------------------------------------------------------------------------
    // 1. close() must reach both children
    // ---------------------------------------------------------------------------------------------

    // Regression: #7010
    @Test
    void closeReachesBothChildren() {
      final RecordingOperator left = new RecordingOperator("a", 3);
      final RecordingOperator right = new RecordingOperator("b", 3);
      final ResultSet rs = product(left, right).execute(context(), -1);

      assertThat(rs.hasNext()).isTrue();
      rs.next();
      rs.close();

      assertThat(left.closeCount).as("left child result set closed exactly once").isEqualTo(1);
      assertThat(right.closeCount).as("right child result set closed exactly once").isEqualTo(1);
    }

    // Regression: #7010
    @Test
    void closeIsIdempotentAndSafeBeforeTheFirstRow() {
      final RecordingOperator left = new RecordingOperator("a", 3);
      final RecordingOperator right = new RecordingOperator("b", 3);
      final ResultSet rs = product(left, right).execute(context(), -1);

      // Closing without ever pulling must not blow up on the not-yet-created child result sets.
      rs.close();
      rs.close();

      assertThat(left.closeCount).isZero();
      assertThat(right.closeCount).isZero();

      final ResultSet pulled = product(left, right).execute(context(), -1);
      pulled.next();
      pulled.close();
      pulled.close();

      assertThat(left.closeCount).as("a second close() must not re-close the children").isEqualTo(1);
      assertThat(right.closeCount).as("a second close() must not re-close the children").isEqualTo(1);
    }

    // Regression: #7010
    @Test
    void aClosedResultSetDoesNotReopenItsChildren() {
      // close() before the first pull leaves initialized == false, so a later hasNext() used to run
      // ensureInitialized() and execute both children again - two cursors nothing would ever close,
      // the very leak this issue is about.
      final RecordingOperator left = new RecordingOperator("a", 3);
      final RecordingOperator right = new RecordingOperator("b", 3);
      final ResultSet rs = product(left, right).execute(context(), -1);

      rs.close();

      assertThat(rs.hasNext()).as("a closed result set is exhausted").isFalse();
      assertThat(left.executeCount).as("the left child must not be executed by a closed result set").isZero();
      assertThat(right.executeCount).as("the right child must not be executed by a closed result set").isZero();

      // Same guarantee once the rows have been consumed and close() has already run.
      final ResultSet consumed = product(left, right).execute(context(), -1);
      drainPairs(consumed);
      consumed.close();
      assertThat(consumed.hasNext()).isFalse();
      assertThat(left.executeCount).as("no re-execution after a drained-then-closed result set").isEqualTo(1);
      assertThat(right.executeCount).as("no re-execution after a drained-then-closed result set").isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------
    // 2. the right input must not be materialized before the first row
    // ---------------------------------------------------------------------------------------------

    // Regression: #7010
    @Test
    void firstRowDoesNotDrainTheRightInput() {
      final RecordingOperator left = new RecordingOperator("a", 500);
      final RecordingOperator right = new RecordingOperator("b", 500);
      final ResultSet rs = product(left, right).execute(context(), -1);

      assertThat(rs.hasNext()).isTrue();
      final Result first = rs.next();

      assertThat(first.<Integer>getProperty("a")).isEqualTo(0);
      assertThat(first.<Integer>getProperty("b")).isEqualTo(0);
      assertThat(right.rowsProduced).as("only the right rows the consumer actually needed were pulled").isEqualTo(1);
      rs.close();
    }

    // Regression: #7010
    @Test
    void abandonedScanPullsOnlyTheRowsItConsumed() {
      // This is the shape of "MATCH (a:Big), (b:Big) RETURN a, b LIMIT 3": the consumer stops after 3
      // rows, so exactly 3 right rows may be touched, not the whole right input.
      final RecordingOperator left = new RecordingOperator("a", 500);
      final RecordingOperator right = new RecordingOperator("b", 500);
      final ResultSet rs = product(left, right).execute(context(), -1);

      for (int i = 0; i < 3; i++)
        rs.next();
      rs.close();

      assertThat(right.rowsProduced).isEqualTo(3);
      assertThat(left.rowsProduced).as("a single left row covers the first 3 pairs").isEqualTo(1);
    }

    // Regression: #7010
    @Test
    void everyPairIsStillProducedInOrder() {
      final RecordingOperator left = new RecordingOperator("a", 3);
      final RecordingOperator right = new RecordingOperator("b", 2);
      final ResultSet rs = product(left, right).execute(context(), -1);

      final List<String> pairs = drainPairs(rs);
      rs.close();

      // The right input is re-iterated for every left row even though it is pulled lazily.
      assertThat(pairs).containsExactly("0/0", "0/1", "1/0", "1/1", "2/0", "2/1");
      assertThat(right.rowsProduced).as("the right input is pulled once and replayed from the buffer").isEqualTo(2);
    }

    // Regression: #7010
    @Test
    void pairFilterStillSkipsRejectedPairs() {
      final RecordingOperator left = new RecordingOperator("a", 3);
      final RecordingOperator right = new RecordingOperator("b", 3);
      final BiPredicate<Result, Result> sameId =
          (l, r) -> l.<Integer>getProperty("a").equals(r.<Integer>getProperty("b"));
      final ResultSet rs = new CartesianProduct(left, right, 1.0, 9L, sameId).execute(context(), -1);

      final List<String> pairs = drainPairs(rs);
      rs.close();

      assertThat(pairs).containsExactly("0/0", "1/1", "2/2");
    }

    // Regression: #7010
    @Test
    void anEmptyLeftInputProducesNoRowsAndClosesBothChildren() {
      final RecordingOperator left = new RecordingOperator("a", 0);
      final RecordingOperator right = new RecordingOperator("b", 3);
      final ResultSet rs = product(left, right).execute(context(), -1);

      assertThat(rs.hasNext()).isFalse();
      assertThat(right.rowsProduced).as("an empty left input must not pull the right input at all").isZero();
      rs.close();

      assertThat(left.closeCount).isEqualTo(1);
      // Issue #15455: the cheaper left side is asked first, and its emptiness ends the product before the right is opened
      assertThat(right.executeCount).as("a side that is never needed is never opened").isZero();
      assertThat(right.closeCount).isZero();
    }

    // Regression: #7010
    @Test
    void anEmptyRightInputProducesNoRows() {
      final RecordingOperator left = new RecordingOperator("a", 3);
      final RecordingOperator right = new RecordingOperator("b", 0);
      final ResultSet rs = product(left, right).execute(context(), -1);

      assertThat(rs.hasNext()).isFalse();
      rs.close();

      // Issue #15455: the cheaper right side is asked first, and its emptiness ends the product before the left is opened
      assertThat(left.executeCount).as("a side that is never needed is never opened").isZero();
      assertThat(left.closeCount).isZero();
      assertThat(right.closeCount).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------
    // 3. end-to-end semantics the rewrite must not change
    // ---------------------------------------------------------------------------------------------

    // Regression: #7010
    @Test
    void queryLevelCartesianProductKeepsEveryPair() {
      final List<String> pairs = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:Item) MATCH (b:Item) RETURN a.id AS x, b.id AS y ORDER BY x, y")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          pairs.add(row.<Object>getProperty("x") + "/" + row.<Object>getProperty("y"));
        }
      }

      assertThat(pairs).hasSize(16);
      assertThat(pairs).startsWith("0/0", "0/1", "0/2", "0/3", "1/0");
      assertThat(pairs).endsWith("3/3");
    }

    // Regression: #7010
    @Test
    void queryLevelLimitReturnsTheSameRowsAsTheUnlimitedQuery() {
      final List<String> unlimited = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:Item) MATCH (b:Item) RETURN a.id AS x, b.id AS y")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          unlimited.add(row.<Object>getProperty("x") + "/" + row.<Object>getProperty("y"));
        }
      }

      final List<String> limited = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:Item) MATCH (b:Item) RETURN a.id AS x, b.id AS y LIMIT 3")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          limited.add(row.<Object>getProperty("x") + "/" + row.<Object>getProperty("y"));
        }
      }

      assertThat(limited).hasSize(3);
      assertThat(limited).isEqualTo(unlimited.subList(0, 3));
    }

    // ---------------------------------------------------------------------------------------------

    private static CartesianProduct product(final PhysicalOperator left, final PhysicalOperator right) {
      return new CartesianProduct(left, right, 1.0, 1L);
    }

    private BasicCommandContext context() {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      return context;
    }

    private static List<String> drainPairs(final ResultSet rs) {
      final List<String> pairs = new ArrayList<>();
      while (rs.hasNext()) {
        final Result row = rs.next();
        pairs.add(row.<Object>getProperty("a") + "/" + row.<Object>getProperty("b"));
      }
      return pairs;
    }

    /**
     * A leaf operator producing {@code rowCount} single-property rows lazily, recording how many rows
     * were actually pulled out of it and how many times its result set was closed.
     */
    private static final class RecordingOperator implements PhysicalOperator {
      private final String propertyName;
      private final int    rowCount;
      private final double estimatedCost;
      int rowsProduced;
      int closeCount;
      int executeCount;

      RecordingOperator(final String propertyName, final int rowCount) {
        this(propertyName, rowCount, rowCount);
      }

      RecordingOperator(final String propertyName, final int rowCount, final double estimatedCost) {
        this.propertyName = propertyName;
        this.rowCount = rowCount;
        this.estimatedCost = estimatedCost;
      }

      @Override
      public ResultSet execute(final CommandContext context, final int nRecords) {
        ++executeCount;
        return new ResultSet() {
          private int emitted = 0;

          @Override
          public boolean hasNext() {
            return emitted < rowCount;
          }

          @Override
          public Result next() {
            if (!hasNext())
              throw new NoSuchElementException();
            final ResultInternal row = new ResultInternal();
            row.setProperty(propertyName, emitted++);
            ++rowsProduced;
            return row;
          }

          @Override
          public void close() {
            ++closeCount;
          }
        };
      }

      @Override
      public double getEstimatedCost() {
        return estimatedCost;
      }

      @Override
      public long getEstimatedCardinality() {
        return rowCount;
      }

      @Override
      public String getOperatorType() {
        return "Recording";
      }

      @Override
      public String explain(final int depth) {
        return "  ".repeat(depth) + "+ Recording[" + propertyName + "]\n";
      }

      @Override
      public PhysicalOperator getChild() {
        return null;
      }

      @Override
      public void setChild(final PhysicalOperator child) {
        throw new UnsupportedOperationException();
      }
    }
  }

  /**
   * Issue #8583: the buffer a {@code CartesianProduct} replays its right input from held every right row as the operator
   * produced it, a vertex with its whole record, about 1.25 KB each, so one product over a large label held gigabytes.
   * Past a few thousand rows a read-only statement's buffer now holds its records by RID, in arrays of primitives, and
   * loads them again when a row is replayed: the rows it answers must be the ones it was given.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ProductRightBuffer extends TestHelper {
    private static final int ITEMS = 20;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("Item");
        database.getSchema().createVertexType("Other");
        database.getSchema().createEdgeType("LINK");
        MutableVertex previous = null;
        for (int i = 0; i < ITEMS; i++) {
          final MutableVertex item = database.newVertex("Item").set("id", i).set("name", "item" + i).set("x", i % 3).save();
          if (previous != null)
            previous.newEdge("LINK", item).set("w", i).save();
          previous = item;
        }
        for (int i = 0; i < 3; i++)
          database.newVertex("Other").set("id", i).save();
      });
    }

    // Regression: #8583
    @Test
    void compactBufferGivesBackTheRowsItWasGiven() {
      final List<Result> given = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Item)-[r:LINK]->(b:Item) RETURN a, r, b.id AS id")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final ResultInternal copy = new ResultInternal();
          copy.setProperty("a", row.getProperty("a"));
          copy.setProperty("r", row.getProperty("r"));
          copy.setProperty("id", row.getProperty("id"));
          copy.setProperty("nothing", null);
          given.add(copy);
        }
      }
      assertThat(given).hasSize(ITEMS - 1);

      final RowBuffer buffer = new RowBuffer(database, OperationHeapLimit.of(context(), "test"), 5);
      for (int i = 0; i < given.size(); i++) {
        buffer.add(given.get(i));
        assertThat(buffer.isCompact()).as("compact past 5 rows, after %s", i + 1).isEqualTo(i + 1 > 5);
      }
      assertThat(buffer.size()).isEqualTo(given.size());

      for (int i = 0; i < given.size(); i++) {
        final Result expected = given.get(i);
        final Result actual = buffer.get(i);
        assertThat(actual.getPropertyNames()).containsExactly("a", "r", "id", "nothing");
        final Vertex vertex = actual.getProperty("a");
        assertThat(vertex).isInstanceOf(ImmutableVertex.class);
        assertThat(vertex.getIdentity()).isEqualTo(((Vertex) expected.getProperty("a")).getIdentity());
        assertThat(vertex.getInteger("id")).isEqualTo(((Vertex) expected.getProperty("a")).getInteger("id"));
        final Edge edge = actual.getProperty("r");
        assertThat(edge.getIdentity()).isEqualTo(((Edge) expected.getProperty("r")).getIdentity());
        assertThat(edge.getInteger("w")).isEqualTo(((Edge) expected.getProperty("r")).getInteger("w"));
        assertThat(actual.<Integer>getProperty("id")).isEqualTo(expected.<Integer>getProperty("id"));
        assertThat(actual.<Object>getProperty("nothing")).isNull();
      }
    }

    // Regression: #8583
    @Test
    void aRowOfAnotherShapeIsHeldAsItCame() {
      final RowBuffer buffer = new RowBuffer(database, OperationHeapLimit.of(context(), "test"), 1);
      final Vertex vertex = firstItem();
      buffer.add(row("v", vertex));
      buffer.add(row("v", vertex));
      final ResultInternal other = new ResultInternal();
      other.setProperty("w", 42);
      buffer.add(other);
      buffer.add(row("v", "not a record"));

      assertThat(buffer.isCompact()).isTrue();
      assertThat(buffer.get(2)).isSameAs(other);
      assertThat(((Vertex) buffer.get(1).getProperty("v")).getIdentity()).isEqualTo(vertex.getIdentity());
      assertThat(buffer.get(3).<String>getProperty("v")).isEqualTo("not a record");
    }

    // Regression: #8583
    @Test
    void aRecordDeletedSinceItWasBufferedDropsItsRow() {
      final RowBuffer buffer = new RowBuffer(database, OperationHeapLimit.of(context(), "test"), 1);
      final List<RID> rids = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (o:Other) RETURN o")) {
        while (rs.hasNext()) {
          final Vertex vertex = rs.next().getProperty("o");
          rids.add(vertex.getIdentity());
          buffer.add(row("o", vertex));
        }
      }
      assertThat(buffer.isCompact()).isTrue();

      database.transaction(() -> rids.get(1).asVertex().delete());

      assertThat(buffer.get(0)).isNotNull();
      assertThat(buffer.get(1)).as("the record is gone, and so is its row").isNull();
      assertThat(buffer.get(2)).isNotNull();
      assertThat(buffer.size()).isEqualTo(3);
      assertThat(buffer.liveSize()).as("a row found deleted is not replayed again").isEqualTo(2);
      assertThat(buffer.get(1)).isNull();
      assertThat(buffer.liveSize()).isEqualTo(2);
    }

    // Regression: #8583
    @Test
    void aProductStopsOnceEveryCompactRightRowIsDeleted() {
      final List<RID> others = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (o:Other) RETURN o")) {
        while (rs.hasNext())
          others.add(rs.next().<Vertex>getProperty("o").getIdentity());
      }
      final CartesianProduct product = new CartesianProduct(new NodeByLabelScan("a", "Item", 1, ITEMS),
          new NodeByLabelScan("b", "Other", 1, 3), 1, 3L * ITEMS);
      product.setCompactAfterRows(1);
      int rows = 0;
      try (final ResultSet rs = product.execute(context(), 100)) {
        // The first Item crosses every Other, which fills the buffer; then another transaction deletes them all
        for (int i = 0; i < 3; i++) {
          rs.next();
          ++rows;
        }
        database.transaction(() -> others.forEach(rid -> rid.asVertex().delete()));
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(3);
    }

    // Regression: #8583
    @Test
    void aBufferThatMayNotCompactHoldsTheRowsItself() {
      final RowBuffer buffer = new RowBuffer(null, OperationHeapLimit.of(context(), "test"), 1);
      final Result first = row("v", firstItem());
      buffer.add(first);
      buffer.add(row("v", firstItem()));
      assertThat(buffer.isCompact()).isFalse();
      assertThat(buffer.get(0)).isSameAs(first);
    }

    // Regression: #8583
    @Test
    void compactCartesianProductProducesTheSamePairs() {
      assertThat(productPairs(3)).isEqualTo(productPairs(0)).hasSize(ITEMS * ITEMS);
    }

    // Regression: #8583
    @Test
    void compactHashJoinProducesTheSamePairs() {
      assertThat(hashJoinPairs(3)).isEqualTo(hashJoinPairs(0));
      // Built on the left, the same pairs come out probe-major: the same set, and still left properties first
      assertThat(sorted(hashJoinPairs(3, true))).isEqualTo(sorted(hashJoinPairs(0))).isEqualTo(sorted(hashJoinPairs(0, true)));
      // 20 items with x = i % 3: 7 + 7 + 6 of each value, paired within their value
      assertThat(hashJoinPairs(3)).hasSize(7 * 7 + 7 * 7 + 6 * 6);
    }

    // Regression: #8583
    @Test
    void onlyAStatementThatCannotChangeARecordCompactsItsBuffer() {
      assertThat(plan("MATCH (a:Item), (b:Other) RETURN a, b")).contains("CartesianProduct [compact buffer]");
      // Adding entities changes no property of a buffered record
      assertThat(plan("MATCH (a:Item), (b:Other) CREATE (a)-[:SEEN]->(b)")).contains("CartesianProduct [compact buffer]");
      assertThat(plan("MATCH (a:Item), (b:Other) MERGE (a)-[:SEEN]->(b)")).contains("CartesianProduct [compact buffer]");
      // A write between the buffering and the replay could change what a reloaded record reads
      for (final String write : List.of("MATCH (a:Item), (b:Other) SET b.seen = true", "MATCH (a:Item), (b:Other) REMOVE b.id",
          "MATCH (a:Item), (b:Other) MERGE (a)-[r:SEEN]->(b) ON MATCH SET b.seen = true"))
        assertThat(plan(write)).as(write).contains("CartesianProduct").doesNotContain("compact buffer");
    }

    // Regression: #8583
    @Test
    void aCreateOverACompactProductSeesEveryRecord() {
      database.transaction(() -> {
        final CartesianProduct product = new CartesianProduct(new NodeByLabelScan("a", "Other", 1, 3),
            new NodeByLabelScan("b", "Item", 1, ITEMS), 1, 3L * ITEMS);
        product.setCompactAfterRows(2);
        try (final ResultSet rs = product.execute(context(), 100)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            // Creating the edge rewrites the Item record the buffer reloads for the next Other
            row.<Vertex>getProperty("a").modify().newEdge("LINK", row.<Vertex>getProperty("b")).save();
          }
        }
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Other)-[:LINK]->(b:Item) RETURN count(*) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(3L * ITEMS);
      }
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private List<String> productPairs(final int compactAfterRows) {
      final CartesianProduct product = new CartesianProduct(new NodeByLabelScan("a", "Item", 1, ITEMS),
          new NodeByLabelScan("b", "Item", 1, ITEMS), 1, ITEMS * ITEMS);
      product.setCompactAfterRows(compactAfterRows);
      return pairs(product.execute(context(), 100));
    }

    private List<String> hashJoinPairs(final int compactAfterRows) {
      return hashJoinPairs(compactAfterRows, false);
    }

    private List<String> hashJoinPairs(final int compactAfterRows, final boolean buildLeft) {
      final ValueHashJoin join = new ValueHashJoin(new NodeByLabelScan("a", "Item", 1, ITEMS),
          new NodeByLabelScan("b", "Item", 1, ITEMS),
          new EquiJoinKey[] { EquiJoinKey.of(new PropertyAccessExpression("a", "x"), new PropertyAccessExpression("b", "x")) },
          1, ITEMS, null, buildLeft);
      join.setCompactAfterRows(compactAfterRows);
      return pairs(join.execute(context(), 100));
    }

    private static List<String> sorted(final List<String> pairs) {
      final List<String> copy = new ArrayList<>(pairs);
      Collections.sort(copy);
      return copy;
    }

    private static List<String> pairs(final ResultSet rs) {
      final List<String> pairs = new ArrayList<>();
      try (rs) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          pairs.add(((Vertex) row.getProperty("a")).getInteger("id") + "/" + ((Vertex) row.getProperty("b")).getInteger("id"));
        }
      }
      return pairs;
    }

    private Vertex firstItem() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:Item {id: 0}) RETURN a")) {
        return rs.next().getProperty("a");
      }
    }

    private static ResultInternal row(final String name, final Object value) {
      final ResultInternal row = new ResultInternal();
      row.setProperty(name, value);
      return row;
    }

    private BasicCommandContext context() {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      return context;
    }
  }

  /**
   * Issue #15455: the product took the first row of its left side before it asked the right side for any. With an
   * expensive filtered scan on the left (an {@code EXISTS} nesting a {@code COUNT}, one candidate in a hundred passing)
   * and a right side that is empty at run time (an indexed range no value falls in), the whole left scan ran, and every
   * subquery in it, for an answer the empty right side alone already gave. The side the planner estimates cheaper is now
   * asked first, and the other side is opened only once the first one has a row.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class EmptySideAskedFirst extends TestHelper {
    private static final int SESSIONS  = 122;
    private static final int RESOURCES = 40;

    private static final String NESTED_EXISTS = """
        MATCH (w:Session_3)
        WHERE EXISTS {
          MATCH (w:Session_3)-[:CONNECTS_5]->(sc_e1:Resource_2)
          WHERE EXISTS {
            MATCH (w:Session_3)-[:CONNECTS_5]->(sc_e2:Resource_2)-[:BELONGS_3]->(sc_e3:Session_3)
            WHERE (COUNT { MATCH (sc_e3:Session_3) WHERE (sc_e3.token_5 = "state_2") } = 0)
          }
        }
        """;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("Session_3").createProperty("state_2", Type.INTEGER);
        database.getSchema().getType("Session_3").createProperty("token_5", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Session_3", "state_2");
        database.getSchema().createVertexType("Resource_2");
        database.getSchema().createEdgeType("CONNECTS_5");
        database.getSchema().createEdgeType("BELONGS_3");
      });
      database.transaction(() -> {
        final List<Vertex> sessions = new ArrayList<>();
        for (int i = 0; i < SESSIONS; i++)
          sessions.add(database.newVertex("Session_3").set("state_2", i).set("token_5", "t" + (i % 7)).save());
        final List<Vertex> resources = new ArrayList<>();
        for (int i = 0; i < RESOURCES; i++)
          resources.add(database.newVertex("Resource_2").set("id", i).save());
        for (int i = 0; i < SESSIONS; i++)
          for (int j = 0; j < 10; j++)
            ((MutableVertex) sessions.get(i)).newEdge("CONNECTS_5", resources.get((i * 7 + j) % RESOURCES));
        for (int r = 0; r < RESOURCES; r++)
          for (int k = 0; k < 5; k++)
            ((MutableVertex) resources.get(r)).newEdge("BELONGS_3", sessions.get((r * 3 + k) % SESSIONS));
      });
    }

    // Regression: #15455
    @Test
    void anAnchorEmptyAtRunTimeEndsTheProductBeforeTheFilteredScanRuns() {
      final String query = "MATCH (a:Session_3) WHERE (a.state_2 > 1000) " + NESTED_EXISTS + "RETURN 0 AS c";

      // The shape of the report, or the test measures nothing: the expensive scan drives, the empty range is buffered
      final String plan = explain(query);
      assertThat(plan).contains("CartesianProduct");
      assertThat(plan.indexOf("NodeByLabelScan(w:Session_3)")).as(plan).isPositive()
          .isLessThan(plan.indexOf("(a:Session_3)"));

      final long before = readRecords();
      assertThat(count(query)).isZero();
      assertThat(readRecords() - before).as("records read by a product whose anchor side is empty").isZero();
    }

    // Regression: #15455
    @Test
    void theSameProductWithAnchorRowsStillCrossesThemAll() {
      // The anchor side is asked first and buffered: the pairs it then crosses must be every pair, as before
      final long scanRows = count(NESTED_EXISTS + "RETURN w");
      assertThat(scanRows).as("the filtered scan has rows, or the product below is vacuous").isPositive();
      assertThat(count("MATCH (a:Session_3) WHERE (a.state_2 >= 100) " + NESTED_EXISTS + "RETURN a, w"))
          .isEqualTo(scanRows * (SESSIONS - 100));
    }

    // Regression: #15455
    @Test
    void anEmptyRightSideEstimatedCheaperIsAskedBeforeTheLeftPaysForARow() {
      final ProductCloseAndStreaming.RecordingOperator left = new ProductCloseAndStreaming.RecordingOperator("a", 500, 500);
      final ProductCloseAndStreaming.RecordingOperator right = new ProductCloseAndStreaming.RecordingOperator("b", 0, 10);
      try (final ResultSet rs = new CartesianProduct(left, right, 510, 1L).execute(context(), -1)) {
        assertThat(rs.hasNext()).isFalse();
      }
      assertThat(left.executeCount).as("the left side is not even opened").isZero();
      assertThat(left.rowsProduced).isZero();
      assertThat(right.executeCount).isEqualTo(1);
      assertThat(right.closeCount).isEqualTo(1);
    }

    // Regression: #15455
    @Test
    void anEmptyLeftSideEstimatedCheaperIsStillAskedFirst() {
      // The symmetric case the report left open: the left side is the cheap one, so it is the one asked first
      final ProductCloseAndStreaming.RecordingOperator left = new ProductCloseAndStreaming.RecordingOperator("a", 0, 10);
      final ProductCloseAndStreaming.RecordingOperator right = new ProductCloseAndStreaming.RecordingOperator("b", 500, 500);
      try (final ResultSet rs = new CartesianProduct(left, right, 510, 1L).execute(context(), -1)) {
        assertThat(rs.hasNext()).isFalse();
      }
      assertThat(right.executeCount).as("the right side is not even opened").isZero();
      assertThat(left.executeCount).isEqualTo(1);
      assertThat(left.closeCount).isEqualTo(1);
    }

    // Regression: #15455
    @Test
    void theRightRowAskedFirstIsTheFirstOneTheFirstLeftRowCrosses() {
      final ProductCloseAndStreaming.RecordingOperator left = new ProductCloseAndStreaming.RecordingOperator("a", 3, 100);
      final ProductCloseAndStreaming.RecordingOperator right = new ProductCloseAndStreaming.RecordingOperator("b", 2, 1);
      final List<String> pairs = new ArrayList<>();
      try (final ResultSet rs = new CartesianProduct(left, right, 101, 6L).execute(context(), -1)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          pairs.add(row.<Object>getProperty("a") + "/" + row.<Object>getProperty("b"));
        }
      }
      assertThat(pairs).containsExactly("0/0", "0/1", "1/0", "1/1", "2/0", "2/1");
      assertThat(right.rowsProduced).as("the right side is pulled once and replayed from the buffer").isEqualTo(2);
      assertThat(left.closeCount).isEqualTo(1);
      assertThat(right.closeCount).isEqualTo(1);
    }

    // Regression: #15455
    @Test
    void aLimitStillPullsOnlyTheRightRowsItConsumes() {
      final ProductCloseAndStreaming.RecordingOperator left = new ProductCloseAndStreaming.RecordingOperator("a", 500, 500);
      final ProductCloseAndStreaming.RecordingOperator right = new ProductCloseAndStreaming.RecordingOperator("b", 500, 1);
      try (final ResultSet rs = new CartesianProduct(left, right, 501, 1L).execute(context(), -1)) {
        rs.next();
      }
      assertThat(right.rowsProduced).as("asking the right side first takes one row, not the side").isEqualTo(1);
      assertThat(left.rowsProduced).isEqualTo(1);
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private long count(final String query) {
      long rows = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          ++rows;
        }
      }
      return rows;
    }

    private long readRecords() {
      return (long) database.getStats().get("readRecord");
    }

    private BasicCommandContext context() {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      return context;
    }
  }
}
