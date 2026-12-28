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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.Function;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for {@code x IN <list>}: an index seek over a constant list expression, and the hash a list that is the same on
 * every row (a parameter, a literal list) is answered from, which must give the answers of the walk, and the equality IN shares
 * with {@code =} (NaN, maps holding nulls, arrays).
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherInListRegressionTest {
  /**
   * Issue #11890: {@code WHERE n.prop IN <list>} is answered by an index seek when the list is a constant expression of the
   * statement ({@code range(a, b)}, a list concatenation, a list comprehension over constants), as it is for a literal list or a
   * parameter, and gives the answer the scan of an unindexed label gives.
   */
  @Nested
  class InConstantListIndexSeek extends TestHelper {
    private static final int NODES = 600;

    @BeforeEach
    void createGraph() {
      for (final String label : new String[] { "P", "Plain" })
        database.getSchema().createVertexType(label);
      database.command("sql", "CREATE PROPERTY P.id LONG");
      database.command("sql", "CREATE PROPERTY P.g LONG");
      database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
      database.command("sql", "CREATE INDEX ON P (g) NOTUNIQUE");
      database.transaction(() -> {
        for (int i = 0; i < NODES; i++) {
          database.newVertex("P").set("id", (long) i).set("g", (long) (i % 50)).save();
          database.newVertex("Plain").set("id", (long) i).set("g", (long) (i % 50)).save();
        }
      });
    }

    // Regression: #11890
    @Test
    void aConstantListExpressionIsSoughtOnTheIndex() {
      final String[] predicates = {
          "p.g IN range(1, 3)",
          "p.id IN range(100, 102)",
          "p.id IN [100, 101, 102] + [103]",
          "p.id IN [x IN range(1, 3) | x * 10]",
          "p.id IN [x IN range(1, 30) WHERE x % 10 = 0 | x]",
          "p.id IN range(100, 400)",
          "p.id IN reverse(range(5, 8))",
          "p.id IN [toInteger('7'), 8]",
          "p.id IN range($from, $to)" };
      final Map<String, Object> parameters = Map.of("from", 10L, "to", 12L);

      for (final String predicate : predicates) {
        final String query = "MATCH (p:P) WHERE " + predicate + " RETURN count(p) AS c";
        assertThat(plan(query, parameters)).as(predicate).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
        assertThat(count(query, parameters)).as(predicate).isEqualTo(count(query.replace("(p:P)", "(p:Plain)"), parameters));
      }

      assertThat(count("MATCH (p:P) WHERE p.g IN range(1, 3) RETURN count(p) AS c", Map.of())).isEqualTo(36L);
      assertThat(count("MATCH (p:P) WHERE p.id IN range(100, 400) RETURN count(p) AS c", Map.of())).isEqualTo(301L);
      assertThat(count("MATCH (p:P) WHERE p.id IN [100, 101, 102] + [103] RETURN count(p) AS c", Map.of())).isEqualTo(4L);
      assertThat(count("MATCH (p:P) WHERE p.id IN [x IN range(1, 3) | x * 10] RETURN count(p) AS c", Map.of())).isEqualTo(3L);
    }

    // Regression: #11890
    @Test
    void aConstantListInAnOrOfSeeksIsSoughtOnTheIndex() {
      final String query = "MATCH (p:P) WHERE p.id IN range(1, 3) OR p.id = 10 RETURN count(p) AS c";
      assertThat(plan(query, Map.of())).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
      assertThat(count(query, Map.of())).isEqualTo(4L);
    }

    // Regression: #11890
    @Test
    void aConstantListSeedsTheSeekOfAPattern() {
      database.getSchema().createEdgeType("L");
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:P), (b:P) WHERE a.id IN [1, 2] AND b.id = a.id + 1 CREATE (a)-[:L]->(b)").close());

      final String query = "MATCH (a:P)-[:L]->(b:P) WHERE a.id IN range(1, 2) RETURN count(b) AS c";
      assertThat(plan(query, Map.of())).contains("NodeIndexSeek");
      assertThat(count(query, Map.of())).isEqualTo(2L);

      // The far end keyed by a constant list on a UNIQUE index is sought per key from the bound end, as an IN-list is (#11715),
      // the count(*) of the hop included: its chain count steps aside for the seek as it does for a literal list
      final String ordered = "MATCH (a:P {id: 1})-[:L]->(b:P) WHERE b.id IN range(1, 3) RETURN b.id AS c ORDER BY c";
      assertThat(plan(ordered, Map.of())).contains("SeekOrWalkExpand(a)").contains("NodeIndexSeek(b:P)");
      assertThat(count(ordered, Map.of())).isEqualTo(2L);

      final String counted = "MATCH (a:P {id: 1})-[:L]->(b:P) WHERE b.id IN range(1, 3) RETURN count(*) AS c";
      assertThat(plan(counted, Map.of())).contains("SeekOrWalkExpand(a)").contains("NodeIndexSeek(b:P)");
      assertThat(count(counted, Map.of())).isEqualTo(1L);
    }

    // Regression: #11890
    @Test
    void aListThatIsNotConstantStaysWithTheFilter() {
      // rand() answers differently on each call, a temporal constructor reaches the index as a Cypher value: both keep the filter
      for (final String predicate : new String[] { "p.id IN [x IN range(1, 3) | toInteger(x * rand())]",
          "p.id IN [date('2024-01-01')]" }) {
        final String query = "MATCH (p:P) WHERE " + predicate + " RETURN count(p) AS c";
        assertThat(plan(query, Map.of())).as(predicate).doesNotContain("NodeIndexSeek");
      }
    }

    // Regression: #11890
    @Test
    void aConstantListThatIsNoListIsRefusedWithAndWithoutTheIndex() {
      // toInteger('5') is a number, not a list: the seek refuses it as the scan does (issue #10541)
      for (final String label : new String[] { "P", "Plain" })
        assertThatThrownBy(() -> count("MATCH (p:" + label + ") WHERE p.id IN toInteger('5') RETURN count(p) AS c", Map.of())).as(label)
            .hasStackTraceContaining("IN requires a list");
    }

    // Regression: #11890
    /**
     * A list the statement computes can be far longer than the label ({@code range(0, $max)}), where the filter of a scan answers it in
     * constant time per vertex and no key is built: the seek then reads the label instead, and gives the same answer.
     */
    @Test
    void aConstantListLongerThanTheLabelIsAnsweredByReadingTheLabel() {
      for (final String predicate : new String[] { "p.id IN range(-10, 1000000)", "p.id IN range(0, 1000000) OR p.id = -1",
          "p.g IN range(5, 1000000, 10)", "p.id IN range(1000000, 590, -1)" }) {
        final String query = "MATCH (p:P) WHERE " + predicate + " RETURN count(p) AS c";
        assertThat(count(query, Map.of())).as(predicate).isEqualTo(count(query.replace("(p:P)", "(p:Plain)"), Map.of()));
      }
      assertThat(count("MATCH (p:P) WHERE p.id IN range(-10, 1000000) RETURN count(p) AS c", Map.of())).isEqualTo(NODES);
      assertThat(count("MATCH (p:P) WHERE p.id IN range(1000000, 590, -1) RETURN count(p) AS c", Map.of())).isEqualTo(10L);
      // PROFILE names the scan that answered in place of the seek
      assertThat(plan("MATCH (p:P) WHERE p.id IN range(-10, 1000000) RETURN p.id AS c", Map.of()))
          .contains("NodeIndexSeek(p:P)").contains("read by NodeByLabelScan: the computed IN list is longer than the label");

      database.transaction(() -> {
        final BasicCommandContext context = new BasicCommandContext();
        context.setDatabase(database);
        // The count push-down of #11889 reads a seek's entries up to a cap: a scan of the label reads at least as many
        assertThat(rangeSeek(0, 1_000_000).countEntries(context, 10_000L)).isEqualTo(10_000L);
        assertThat(rangeSeek(0, 99).countEntries(context, 10_000L)).isEqualTo(100L);

        assertThat(rangeSeek(0, 1_000_000).execute(context, -1).stream().count()).isEqualTo(NODES);
        assertThat(rangeSeek(100, 102).execute(context, -1).stream().count()).isEqualTo(3L);
      });
    }

    // Regression: #11890
    /**
     * A long computed list is costed by the items it yields, at most the label: costed as one key, {@code a.id IN range(0, 100000)} tied
     * with the single equality on {@code b} and took the anchor, seeking the whole label and expanding from every vertex of it.
     */
    @Test
    void aLongConstantListDoesNotTakeTheAnchorFromAnEquality() {
      database.getSchema().createEdgeType("L");
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:P), (b:P) WHERE a.id IN [1, 2] AND b.id = a.id + 1 CREATE (a)-[:L]->(b)").close());

      final String query = "MATCH (a:P)-[:L]->(b:P) WHERE a.id IN range(0, 100000) AND b.id = 2 RETURN count(*) AS c";
      final String plan = plan(query, Map.of());
      // b anchors and the pattern is walked from it: a is reached by the expansion, sought only as the per-key alternative
      assertThat(plan).contains("SeekOrWalkExpand(b)").contains("ExpandAll(b)-[:L]-<(a:P)").doesNotContain("SeekOrWalkExpand(a)");
      assertThat(count(query, Map.of())).isEqualTo(1L);

      // A short one is still the more selective anchor
      final String shortList = "MATCH (a:P)-[:L]->(b:P) WHERE a.id IN range(1, 1) AND b.g IN range(0, 49) RETURN count(*) AS c";
      assertThat(plan(shortList, Map.of())).contains("NodeIndexSeek(a:P)");
      assertThat(count(shortList, Map.of())).isEqualTo(1L);
    }

    // Regression: #11890
    /**
     * The seek of a composite index prefix reads the label too when its computed list is longer than the label, rather than build one
     * key per item, and still checks the trailing key values, from the WHERE or from an inline property map. PROFILE says so.
     */
    @Test
    void aLongConstantListOnACompositePrefixReadsTheLabel() {
      for (final String label : new String[] { "C", "CPlain" })
        database.getSchema().createVertexType(label);
      database.command("sql", "CREATE PROPERTY C.id LONG");
      database.command("sql", "CREATE PROPERTY C.k LONG");
      database.command("sql", "CREATE INDEX ON C (id, k) NOTUNIQUE");
      database.transaction(() -> {
        for (int i = 0; i < NODES; i++)
          for (final String label : new String[] { "C", "CPlain" })
            database.newVertex(label).set("id", (long) i).set("k", (long) (i % 3)).save();
      });

      for (final String query : new String[] { "MATCH (c:C) WHERE c.id IN range(-5, 1000000) AND c.k = 1 RETURN count(c) AS c",
          "MATCH (c:C {k: 1}) WHERE c.id IN range(-5, 1000000) RETURN count(c) AS c" }) {
        assertThat(plan(query, Map.of())).as(query).contains("NodeIndexSeek(c:C)")
            .contains("read by NodeByLabelScan: the computed IN list is longer than the label");
        assertThat(count(query, Map.of())).as(query).isEqualTo(200L).isEqualTo(count(query.replace("(c:C", "(c:CPlain"), Map.of()));
      }

      final String shortList = "MATCH (c:C) WHERE c.id IN range(0, 8) AND c.k = 1 RETURN count(c) AS c";
      assertThat(plan(shortList, Map.of())).contains("NodeIndexSeek(c:C)").doesNotContain("read by NodeByLabelScan");
      assertThat(count(shortList, Map.of())).isEqualTo(3L);
    }

    private static NodeIndexSeek rangeSeek(final long from, final long to) {
      final Expression range = new FunctionCallExpression("range",
          List.of(new LiteralExpression(from, String.valueOf(from)), new LiteralExpression(to, String.valueOf(to))), false);
      final InListValues values = new InListValues(List.of(range), Set.of(), Set.of(range));
      return new NodeIndexSeek("p", "P", "id", values, "P[id]", 1.0, 1L);
    }

    private long count(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = database.query("opencypher", query, new HashMap<>(parameters))) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private String plan(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, new HashMap<>(parameters))) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression test for issue #11682: {@code x IN $list} walked the whole list on every row, even for a list that is the same
   * on every row, so an index seek on {@code c.key IN $ids}, which re-checks each id it found against the list, was quadratic
   * in the list (16,000 ids took 2.1 s). A list met again on a later row is now answered from a hash built once.
   * <p>
   * The hash has to answer exactly as the walk does, so the semantics below run over three rows: the first is answered by the
   * walk, the later ones by the lookup once the list is long enough to have one. Each case runs on a short list, which is
   * always walked, and on a long one.
   */
  @Nested
  class InListLookup extends TestHelper {
    private static final int ROWS = 3;

    /** A list that counts the elements read from it, by index or through its iterator. */
    private static final class CountingList extends AbstractList<Object> {
      private final List<Object> elements;
      private long               reads;

      private CountingList(final List<Object> elements) {
        this.elements = elements;
      }

      @Override
      public Object get(final int index) {
        reads++;
        return elements.get(index);
      }

      @Override
      public int size() {
        return elements.size();
      }
    }

    // Regression: #11682
    @ParameterizedTest
    @ValueSource(ints = { 3, 100 })
    void numbersAreEqualAcrossTheirTypes(final int size) {
      assertAnswer(1L, padded(size, i -> (double) i, 1.0, 2.0), true);
      assertAnswer(2.0, padded(size, i -> (long) i, 2L, 3L), true);
      assertAnswer(2.5, padded(size, i -> (long) i, 2L, 3L), false);
      assertAnswer(5, padded(size, i -> (long) i, 5L, 6L), true);
      assertAnswer(7L, padded(size, i -> (long) i + 1000, 5, 6), false);
      // Past 2^53 a double no longer tells adjacent longs apart: = compares them exactly
      assertAnswer(9007199254740993L, padded(size, i -> (double) i, 9007199254740992.0), false);
      assertAnswer(9007199254740993L, padded(size, i -> (long) i, 9007199254740993L), true);
      assertAnswer(Double.NaN, padded(size, i -> (double) i, Double.NaN, 1.0), false);
    }

    // Regression: #11682
    @ParameterizedTest
    @ValueSource(ints = { 3, 100 })
    void textsBooleansAndOtherKinds(final int size) {
      assertAnswer("a", padded(size, i -> "s" + i, "a", "c"), true);
      assertAnswer("b", padded(size, i -> "s" + i, "a", "c"), false);
      // A number is never equal to its text
      assertAnswer(1L, padded(size, i -> "s" + i, "1", "2"), false);
      assertAnswer("1", padded(size, i -> (long) i + 1000, 1L, 2L), false);
      // A boolean is equal to a boolean only
      assertAnswer(true, padded(size, i -> (long) i, 1L, 0L), false);
      assertAnswer(true, padded(size, i -> (long) i, false, true), true);
      assertAnswer(1L, padded(size, i -> (long) i + 1000, false, true), false);
      assertAnswer(List.of(1L), padded(size, i -> List.of((long) i), List.of(1L), List.of(2L)), true);
      assertAnswer(List.of(5L), padded(size, i -> List.of((long) i + 1000), List.of(1L), List.of(2L)), false);
    }

    // Regression: #11682
    /**
     * = compares texts holding an isolated surrogate by their UTF-8 bytes, where the surrogate is the replacement byte '?', so
     * a lone U+D800 = '?' is true: the lookup walks such a text, as a probe and as a member, instead of answering with
     * String.equals.
     */
    @ParameterizedTest
    @ValueSource(ints = { 3, 100 })
    void aTextWithAnIsolatedSurrogateIsEqualAsTheComparisonHasIt(final int size) {
      assertAnswer("\uD800", padded(size, i -> "s" + i, "?", "c"), true);
      assertAnswer("?", padded(size, i -> "s" + i, "\uD800", "c"), true);
      assertAnswer("a\uDC00b", padded(size, i -> "s" + i, "a?b"), true);
      assertAnswer("a?b", padded(size, i -> "s" + i, "a\uDBFFb"), true);
      assertAnswer("\uD800", padded(size, i -> "s" + i, "!", "c"), false);
    }

    // Regression: #11682
    @ParameterizedTest
    @ValueSource(ints = { 3, 100 })
    void nullsKeepThreeValuedLogic(final int size) {
      assertAnswer("a", padded(size, i -> "s" + i, "a", null), true);
      assertAnswer("b", padded(size, i -> "s" + i, "a", null), null);
      assertAnswer(null, padded(size, i -> "s" + i, "a", "b"), null);
      assertAnswer(7L, padded(size, i -> (long) i + 1000, 1L, null), null);
    }

    // Regression: #11682
    /** A list literal of literals is one list on every row, and is answered as a parameter is. */
    @ParameterizedTest
    @ValueSource(ints = { 3, 100 })
    void aLiteralListAnswersAsTheParameter(final int size) {
      final StringBuilder doubles = new StringBuilder("1.0, 2.0");
      final StringBuilder texts = new StringBuilder("'a', 'c'");
      for (int i = 2; i < size; i++) {
        doubles.append(", ").append(i + 1000).append(".0");
        texts.append(", 's").append(i).append("'");
      }
      assertRows("UNWIND range(1, " + ROWS + ") AS i RETURN 1 IN [" + doubles + "] AS r", Map.of(), true);
      assertRows("UNWIND range(1, " + ROWS + ") AS i RETURN 2.5 IN [" + doubles + "] AS r", Map.of(), false);
      assertRows("UNWIND range(1, " + ROWS + ") AS i RETURN 'a' IN [" + texts + "] AS r", Map.of(), true);
      assertRows("UNWIND range(1, " + ROWS + ") AS i RETURN 'b' IN [" + texts + ", null] AS r", Map.of(), null);
    }

    // Regression: #11682
    /**
     * A declared property compares its stored value with what each element would be stored as (issues #9695, #9794): a text
     * against a number and a number against a text are still answered so on a long list.
     */
    @ParameterizedTest
    @ValueSource(ints = { 3, 100 })
    void aDeclaredPropertyStillConvertsTheElements(final int size) {
      database.command("sql", "CREATE VERTEX TYPE D");
      database.command("sql", "CREATE PROPERTY D.n INTEGER");
      database.command("sql", "CREATE PROPERTY D.s STRING");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:D {n: 5, s: '1'})").close();
        for (int i = 0; i < 4; i++)
          database.command("opencypher", "CREATE (:D {n: $n, s: $s})", Map.of("n", 100 + i, "s", "t" + i)).close();
      });

      final Map<String, Object> texts = Map.of("list", padded(size, i -> "x" + i, "5", "6"));
      assertThat(count("MATCH (d:D) WHERE d.n IN $list RETURN count(d) AS c", texts)).isEqualTo(1L);
      final Map<String, Object> numbers = Map.of("list", padded(size, i -> (long) i + 1000, 1L, 2L));
      assertThat(count("MATCH (d:D) WHERE d.s IN $list RETURN count(d) AS c", numbers)).isEqualTo(1L);
    }

    // Regression: #11682
    /** The same list object, changed between two executions of the cached plan, is answered from what it holds now. */
    @Test
    void aListChangedBetweenExecutionsIsAnsweredFromItsNewContent() {
      final List<Object> list = padded(100, i -> "s" + i, "a", "c");
      assertAnswer("a", list, true);
      list.set(0, "z");
      assertAnswer("a", list, false);
      list.set(0, "a");
      assertAnswer("a", list, true);
    }

    // Regression: #11682
    /**
     * The cost: an index seek on {@code key IN $ids} re-checks every key it found against the list, and a scan checks every
     * record. The list counts the elements read from it: walked per row it was read about rows times half its size, answered
     * from a hash it is read a few times over, whatever the number of rows.
     */
    @Test
    void aListMetOnEveryRowIsReadOnce() {
      final int records = 2000;
      final int ids = 1000;
      database.command("sql", "CREATE VERTEX TYPE Chunk");
      database.command("sql", "CREATE PROPERTY Chunk.key STRING");
      database.command("sql", "CREATE INDEX ON Chunk (key) UNIQUE");
      database.transaction(() -> database.command("opencypher",
          "UNWIND range(0, $last) AS i CREATE (:Chunk {key: 'c' + toString(i), grp: i % 2})", Map.of("last", records - 1)).close());

      final List<Object> keys = new ArrayList<>(ids);
      for (int i = 0; i < ids; i++)
        keys.add("c" + i * 2);

      assertReads("MATCH (c:Chunk) WHERE c.key IN $ids RETURN count(c) AS c", keys, ids);
      assertReads("MATCH (c:Chunk) WHERE c.grp = 0 AND NOT c.key IN $ids RETURN count(c) AS c", keys, 0);
      assertReads("MATCH (c:Chunk) RETURN sum(CASE WHEN c.key IN $ids THEN 1 ELSE 0 END) AS c", keys, ids);
    }

    private void assertReads(final String query, final List<Object> keys, final long expected) {
      final CountingList list = new CountingList(keys);
      assertThat(count(query, Map.of("ids", list))).as(query).isEqualTo(expected);
      assertThat(list.reads).as("elements of a %d-element list read by %s", keys.size(), query).isLessThanOrEqualTo(4L * keys.size());
    }

    private static List<Object> padded(final int size, final IntFunction<Object> filler, final Object... head) {
      final List<Object> list = new ArrayList<>(Arrays.asList(head));
      for (int i = list.size(); i < size; i++)
        list.add(filler.apply(i));
      return list;
    }

    // Regression: #11682
    /** A primitive array parameter (issue #4284) is boxed for the lookup and must answer as the walk does, over several rows. */
    @Test
    void aPrimitiveArrayIsAnsweredAsTheWalk() {
      final long[] longs = new long[100];
      for (int i = 0; i < longs.length; i++)
        longs[i] = i + 1000;
      longs[0] = 1L;
      longs[1] = 2L;
      assertAnswer(1L, longs, true);
      assertAnswer(2.0, longs, true);
      assertAnswer(2.5, longs, false);
      assertAnswer(7L, longs, false);

      final double[] doubles = new double[100];
      for (int i = 0; i < doubles.length; i++)
        doubles[i] = i + 1000.0;
      doubles[0] = Double.NaN;
      doubles[1] = 1.0;
      assertAnswer(1L, doubles, true);
      assertAnswer(Double.NaN, doubles, false);
      assertAnswer(2.5, doubles, false);
      assertAnswer(1005L, doubles, true);
      assertAnswer("a", doubles, false);

      final double[] exact = new double[100];
      for (int i = 0; i < exact.length; i++)
        exact[i] = i + 1000.0;
      exact[0] = 3.0;
      assertAnswer(3L, exact, true);
      assertAnswer(4L, exact, false);
    }

    private void assertAnswer(final Object value, final Object list, final Boolean expected) {
      final Map<String, Object> params = new HashMap<>();
      params.put("v", value);
      params.put("list", list);
      assertRows("UNWIND range(1, " + ROWS + ") AS i RETURN $v IN $list AS r", params, expected);
    }

    private void assertRows(final String query, final Map<String, Object> params, final Boolean expected) {
      final List<Object> answers = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext())
          answers.add(rs.next().getProperty("r"));
      }
      final List<Object> expectedRows = new ArrayList<>();
      for (int i = 0; i < ROWS; i++)
        expectedRows.add(expected);
      assertThat(answers).as("%s with %s", query, params).isEqualTo(expectedRows);
    }

    private long count(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        final Result row = rs.next();
        return ((Number) row.getProperty("c")).longValue();
      }
    }
  }

  /**
   * Regression test for issue #12725: {@code p.name IN ['name1', ..., 'name100']} was ten times slower than {@code p.name IN $names}.
   * The literal extraction of the plan cache turns every element of the list into a generated parameter, so the right side was no
   * longer a list of literals: every row built the list again, one parameter lookup per element, and walked it, because a list
   * built per row is never met twice and never gets the hash an {@code IN $names} gets (issue #11682). A right side that holds only
   * literals and parameters is the same on every row of an execution: it is now evaluated once per execution and answered from that
   * hash, so the semantics below are pinned on a short list (always walked) and a long one (answered from the hash), and the
   * parameters of one execution must never answer another.
   */
  @Nested
  class InLiteralList extends TestHelper {
    private static final int ROWS = 3;

    /** A parameter map that counts the reads of each key, to see how often the right side is evaluated. */
    private static final class CountingMap extends HashMap<String, Object> {
      private final Map<Object, Integer> reads = new HashMap<>();

      @Override
      public Object get(final Object key) {
        reads.merge(key, 1, Integer::sum);
        return super.get(key);
      }

      int reads(final String key) {
        return reads.getOrDefault(key, 0);
      }
    }

    // Regression: #12725
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void nullsKeepThreeValuedLogic(final int size) {
      assertRows("'a' IN " + literal(size, i -> "'s" + i + "'", "'a'", "null"), true);
      assertRows("'b' IN " + literal(size, i -> "'s" + i + "'", "'a'", "null"), null);
      assertRows("null IN " + literal(size, i -> "'s" + i + "'", "'a'", "'b'"), null);
      assertRows("7 IN " + literal(size, i -> String.valueOf(i + 1000), "1", "null"), null);
      assertRows("1 IN " + literal(size, i -> String.valueOf(i + 1000), "1", "null"), true);
    }

    // Regression: #12725
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void numbersAreEqualAcrossTheirTypes(final int size) {
      assertRows("1 IN " + literal(size, i -> (i + 1000) + ".0", "1.0", "2.0"), true);
      assertRows("2.0 IN " + literal(size, i -> String.valueOf(i + 1000), "2", "3"), true);
      assertRows("2.5 IN " + literal(size, i -> String.valueOf(i + 1000), "2", "3"), false);
      // A number is never equal to its text, a boolean to a number
      assertRows("1 IN " + literal(size, i -> "'s" + i + "'", "'1'", "'2'"), false);
      assertRows("'1' IN " + literal(size, i -> String.valueOf(i + 1000), "1", "2"), false);
      assertRows("true IN " + literal(size, i -> String.valueOf(i + 1000), "1", "0"), false);
      assertRows("true IN " + literal(size, i -> String.valueOf(i + 1000), "false", "true"), true);
    }

    // Regression: #12725
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void duplicatesAreMembersOnce(final int size) {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.transaction(() -> database.command("opencypher", "UNWIND range(0, 99) AS i CREATE (:P {name: 'n' + toString(i % 10)})").close());

      final String names = literal(size, i -> "'x" + i + "'", "'n1'", "'n1'", "'n2'", "'n2'", "'n1'");
      assertThat(count("MATCH (p:P) WHERE p.name IN " + names + " RETURN count(p) AS c", Map.of())).isEqualTo(20L);
      assertThat(count("MATCH (p:P) WHERE NOT p.name IN " + names + " RETURN count(p) AS c", Map.of())).isEqualTo(80L);
    }

    // Regression: #12725
    /**
     * A declared property compares its stored value with what each element would be stored as (issues #9695, #9794): a text
     * against an INTEGER and a number against a STRING are still answered so when the list comes from the literals of the text.
     */
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void aDeclaredPropertyStillConvertsTheElements(final int size) {
      database.command("sql", "CREATE VERTEX TYPE D");
      database.command("sql", "CREATE PROPERTY D.n INTEGER");
      database.command("sql", "CREATE PROPERTY D.s STRING");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:D {n: 5, s: '1'})").close();
        for (int i = 0; i < 4; i++)
          database.command("opencypher", "CREATE (:D {n: $n, s: $s})", Map.of("n", 100 + i, "s", "t" + i)).close();
      });

      assertThat(count("MATCH (d:D) WHERE d.n IN " + literal(size, i -> "'x" + i + "'", "'5'", "'6'") + " RETURN count(d) AS c",
          Map.of())).isEqualTo(1L);
      assertThat(count("MATCH (d:D) WHERE d.s IN " + literal(size, i -> String.valueOf(i + 1000), "1", "2") + " RETURN count(d) AS c",
          Map.of())).isEqualTo(1L);
      assertThat(count("MATCH (d:D) WHERE d.n IN " + literal(size, i -> String.valueOf(i + 1000), "5", "6") + " RETURN count(d) AS c",
          Map.of())).isEqualTo(1L);
      assertThat(count("MATCH (d:D) WHERE d.s IN " + literal(size, i -> "'x" + i + "'", "'t1'", "'t2'") + " RETURN count(d) AS c",
          Map.of())).isEqualTo(2L);
    }

    // Regression: #12725
    /**
     * Texts differing only in their literal values share one cached plan, whose list is built from the parameters the literals
     * were extracted into: each execution answers from its own values, never from those of an execution before it.
     */
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void theCachedPlanAnswersEachExecutionFromItsOwnLiterals(final int size) {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.transaction(() -> database.command("opencypher", "UNWIND range(0, 99) AS i CREATE (:P {name: 'n' + toString(i % 10)})").close());

      final String first = "MATCH (p:P) WHERE p.name IN " + literal(size, i -> "'x" + i + "'", "'n1'", "'n2'") + " RETURN count(p) AS c";
      final String second = "MATCH (p:P) WHERE p.name IN " + literal(size, i -> "'y" + i + "'", "'n3'", "'z'") + " RETURN count(p) AS c";
      final String none = "MATCH (p:P) WHERE p.name IN " + literal(size, i -> "'w" + i + "'", "'q1'", "'q2'") + " RETURN count(p) AS c";
      assertThat(count(first, Map.of())).isEqualTo(20L);
      assertThat(count(second, Map.of())).isEqualTo(10L);
      assertThat(count(none, Map.of())).isEqualTo(0L);
      assertThat(count(first, Map.of())).isEqualTo(20L);
      assertThat(count(second, Map.of())).isEqualTo(10L);
    }

    // Regression: #12725
    /** The same parameter map, changed between two executions, is answered from what it holds now. */
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void aParameterMapChangedBetweenExecutionsIsAnsweredFromItsNewContent(final int size) {
      final Map<String, Object> params = new HashMap<>();
      params.put("rows", List.of(1, 2, 3));
      params.put("v", "a");
      final String query = "UNWIND $rows AS i RETURN $v IN " + parameters(size, params, i -> "s" + i) + " AS r";

      params.put("a0", "a");
      assertThat(answers(query, params)).containsExactly(true, true, true);
      params.put("a0", "z");
      assertThat(answers(query, params)).containsExactly(false, false, false);
      params.put("a0", null);
      assertThat(answers(query, params)).containsExactly(null, null, null);
      params.put("a0", "a");
      assertThat(answers(query, params)).containsExactly(true, true, true);
    }

    // Regression: #12725
    /**
     * The cost: the right side reads the same parameters on every row, so it is evaluated once per execution, not once per row.
     * Counted on the reads of one of its parameters, whatever the number of rows.
     */
    @ParameterizedTest
    @ValueSource(ints = { 3, 40 })
    void aListOfParametersIsEvaluatedOncePerExecution(final int size) {
      final int rows = 1000;
      final CountingMap params = new CountingMap();
      final List<Object> rowValues = new ArrayList<>(rows);
      for (int i = 0; i < rows; i++)
        rowValues.add("s" + i);
      params.put("rows", rowValues);
      final String query = "UNWIND $rows AS r RETURN count(CASE WHEN r IN " + parameters(size, params, i -> "s" + i * 2) + " THEN 1 END) AS c";

      assertThat(count(query, params)).isEqualTo(size);
      // At least one read: a copy of the map would make the count vacuous
      assertThat(params.reads("a0")).as("reads of an element of the right side over %d rows", rows).isBetween(1, 4);
    }

    // Regression: #12725
    /**
     * A right side that reads no variable of the row, only literals, parameters and functions of them, is the same on every row too:
     * a comprehension over {@code range()} is evaluated once per execution. One that reads a variable of the row is evaluated on
     * every row, and so is one whose own iteration variable shadows nothing.
     */
    @Test
    void aComprehensionReadingNoRowVariableIsEvaluatedOncePerExecution() {
      final int rows = 1000;
      final CountingMap params = new CountingMap();
      final List<Object> rowValues = new ArrayList<>(rows);
      for (int i = 0; i < rows; i++)
        rowValues.add("name" + i);
      params.put("rows", rowValues);
      params.put("prefix", "name");
      params.put("last", 100);
      final String query = "UNWIND $rows AS r RETURN count(CASE WHEN r IN [x IN range(1, $last) | $prefix + toString(x)] THEN 1 END) AS c";

      assertThat(count(query, params)).isEqualTo(100L);
      assertThat(params.reads("prefix")).as("reads of a parameter of the comprehension over %d rows", rows).isBetween(100, 4 * 100);
      params.put("prefix", "nam");
      assertThat(count(query, params)).isEqualTo(0L);
    }

    // Regression: #12725
    /**
     * Two executions of one cached plan with different lists, read in turns: each keeps the value it evaluated, and neither makes
     * the other evaluate, and hash, its right side again. A single memo on the shared plan node took the slot from the other
     * execution at every batch, which then paid the evaluation and the hash again (more than the walk it replaced).
     */
    @Test
    void interleavedExecutionsOfOneCachedPlanEachEvaluateTheirRightSideOnce() {
      final int rows = 1000;
      final int size = 40;
      final List<Object> rowValues = new ArrayList<>(rows);
      for (int i = 0; i < rows; i++)
        rowValues.add("s" + i);

      final CountingMap evens = new CountingMap();
      evens.put("rows", rowValues);
      final CountingMap odds = new CountingMap();
      odds.put("rows", rowValues);
      final String query = "UNWIND $rows AS r RETURN r IN " + parameters(size, evens, i -> "s" + i * 2) + " AS r";
      parameters(size, odds, i -> "s" + (i * 2 + 1));

      int evenHits = 0;
      int oddHits = 0;
      int read = 0;
      try (final ResultSet a = database.query("opencypher", query, evens);
          final ResultSet b = database.query("opencypher", query, odds)) {
        while (a.hasNext() && b.hasNext()) {
          if (Boolean.TRUE.equals(a.next().getProperty("r")))
            ++evenHits;
          if (Boolean.TRUE.equals(b.next().getProperty("r")))
            ++oddHits;
          ++read;
        }
        assertThat(a.hasNext()).isFalse();
        assertThat(b.hasNext()).isFalse();
      }

      assertThat(read).isEqualTo(rows);
      assertThat(evenHits).isEqualTo(size);
      assertThat(oddHits).isEqualTo(size);
      assertThat(evens.reads("a0")).as("reads of the first execution's right side over %d interleaved rows", rows).isEqualTo(1);
      assertThat(odds.reads("a0")).as("reads of the second execution's right side over %d interleaved rows", rows).isEqualTo(1);
    }

    // Regression: #12725
    /**
     * The allow-list of what is evaluated once per execution holds only what answers from its operands alone. A function that does
     * not ({@code rand()}) is evaluated on every row, and so is one reading the content of a parameter ({@code keys()}), and an
     * index into a parameter, which can read a property of a record.
     */
    @Test
    void aRightSideOutsideTheAllowListIsEvaluatedOnEveryRow() {
      final List<Object> answers = answers("UNWIND range(1, 200) AS i RETURN 1 IN [toInteger(rand() * 2)] AS r", Map.of());
      assertThat(answers).hasSize(200).contains(true, false);

      final int rows = 100;
      final List<Object> rowValues = new ArrayList<>(rows);
      for (int i = 0; i < rows; i++)
        rowValues.add("k" + i);

      final CountingMap keys = new CountingMap();
      keys.put("rows", rowValues);
      keys.put("m", Map.of("k1", 1, "k2", 2));
      assertThat(count("UNWIND $rows AS r RETURN count(CASE WHEN r IN [k IN keys($m) | k] THEN 1 END) AS c", keys)).isEqualTo(2L);
      assertThat(keys.reads("m")).as("reads of the map whose keys are the right side").isGreaterThanOrEqualTo(rows);

      final CountingMap indexed = new CountingMap();
      indexed.put("rows", rowValues);
      indexed.put("m", Map.of("names", List.of("k1", "k2")));
      assertThat(count("UNWIND $rows AS r RETURN count(CASE WHEN r IN [$m['names'][0], 'k3'] THEN 1 END) AS c", indexed)).isEqualTo(2L);
      assertThat(indexed.reads("m")).as("reads of the parameter indexed by the right side").isGreaterThanOrEqualTo(rows);
    }

    // Regression: #12725
    /**
     * An application can bind a function of its own to the name of an allowed one: that function is no longer known to answer from
     * its arguments alone, so the right side calling it is evaluated on every row.
     */
    @Test
    void aReplacedAllowedFunctionIsEvaluatedOnEveryRow() {
      final StatelessFunction originalCypher = CypherFunctionRegistry.get("reverse");
      final Function originalUnified = FunctionRegistry.get("reverse");
      final AtomicInteger calls = new AtomicInteger();
      CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
        @Override
        public String getName() {
          return "reverse";
        }

        @Override
        public Object execute(final Object[] args, final CommandContext context) {
          return List.of((long) calls.incrementAndGet());
        }
      });
      try {
        assertThat(answers("UNWIND [10, 20, 30] AS i RETURN 2 IN reverse([12725]) AS r", Map.of())).containsExactly(false, true, false);
        assertThat(calls.get()).isEqualTo(3);
      } finally {
        if (originalCypher != null)
          CypherFunctionRegistry.registerOrReplace(originalCypher);
        else
          CypherFunctionRegistry.unregister("reverse");
        if (originalUnified != null)
          FunctionRegistry.registerOrReplace(originalUnified);
        else
          FunctionRegistry.unregister("reverse");
      }
    }

    // Regression: #12725
    @Test
    void aRightSideReadingTheRowIsEvaluatedOnEveryRow() {
      assertThat(answers("UNWIND [1, 2, 3] AS i RETURN 2 IN [x IN range(1, i) | x] AS r", Map.of())).containsExactly(false, true, true);
      assertThat(answers("UNWIND [1, 2, 3] AS x RETURN 4 IN [y IN range(1, 3) | y * x] AS r", Map.of())).containsExactly(false, true, false);
      // The comprehension binds the name of the row's variable for itself: it reads no variable of the row
      assertThat(answers("UNWIND [1, 2] AS x RETURN 4 IN [x IN range(1, 3) | x * x] AS r", Map.of())).containsExactly(true, true);
      assertThat(answers("UNWIND [1, 2, 3] AS i RETURN i IN [1, i + 1, 3] AS r", Map.of())).containsExactly(true, false, true);
      assertThat(answers("UNWIND [1, 2, 3] AS i RETURN 3 IN range(i, 3) AS r", Map.of())).containsExactly(true, true, true);
      assertThat(answers("UNWIND [1, 2, 3] AS i RETURN 1 IN range(i, 3) AS r", Map.of())).containsExactly(true, false, false);
    }

    /** A list literal written with the parameters and literals the caller chose, the first {@code head} then filled up to size. */
    private static String literal(final int size, final IntFunction<String> filler, final String... head) {
      final StringBuilder text = new StringBuilder("[");
      for (int i = 0; i < Math.max(size, head.length); i++) {
        if (i > 0)
          text.append(", ");
        text.append(i < head.length ? head[i] : filler.apply(i));
      }
      return text.append(']').toString();
    }

    /** A list literal of {@code size} parameters {@code $a0..}, bound in {@code params} to the filler's values. */
    private static String parameters(final int size, final Map<String, Object> params, final IntFunction<Object> filler) {
      final StringBuilder text = new StringBuilder("[");
      for (int i = 0; i < size; i++) {
        if (i > 0)
          text.append(", ");
        text.append("$a").append(i);
        params.put("a" + i, filler.apply(i));
      }
      return text.append(']').toString();
    }

    private void assertRows(final String predicate, final Boolean expected) {
      final String query = "UNWIND range(1, " + ROWS + ") AS i RETURN " + predicate + " AS r";
      final List<Object> expectedRows = new ArrayList<>();
      for (int i = 0; i < ROWS; i++)
        expectedRows.add(expected);
      assertThat(answers(query, Map.of())).as(query).isEqualTo(expectedRows);
    }

    private List<Object> answers(final String query, final Map<String, Object> params) {
      final List<Object> answers = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext())
          answers.add(rs.next().getProperty("r"));
      }
      return answers;
    }

    private long count(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        final Result row = rs.next();
        return ((Number) row.getProperty("c")).longValue();
      }
    }
  }

  /**
   * Regression test for issue #5293: the IN operator must use the same equality semantics as the =
   * operator. IN had its own hand-rolled comparator that tried {@code a.equals(b)} before dispatching on
   * type, so it inherited Java's Double.equals contract where NaN equals itself: {@code NaN IN [NaN]}
   * returned true while {@code NaN = NaN} returned false. Neo4j and Memgraph both return false for both.
   * The same divergence made IN disagree with = on maps holding nulls (Java's Map.equals treats
   * null == null as true, Cypher requires 3VL null propagation) and on array-typed elements.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class InEqualitySemantics {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-in5293").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private Result querySingleRow(final String cypher) {
      final ResultSet rs = database.query("opencypher", cypher);
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(rs.hasNext()).isFalse();
      return row;
    }

    // Regression: #5293
    @Test
    void nanInListOfNanMustMatchEqualsSemantics() {
      // The exact reproducer from the issue: both must be false, like Neo4j and Memgraph.
      final Result row = querySingleRow(
          "RETURN sqrt(-1) = sqrt(-1) AS equalsResult, sqrt(-1) IN [sqrt(-1)] AS inResult");
      assertThat((Boolean) row.getProperty("equalsResult")).isFalse();
      assertThat((Boolean) row.getProperty("inResult")).isFalse();
    }

    // Regression: #5293
    @Test
    void nanNotInListOfNanIsTrue() {
      final Result row = querySingleRow("RETURN NOT (sqrt(-1) IN [sqrt(-1)]) AS result");
      assertThat((Boolean) row.getProperty("result")).isTrue();
    }

    // Regression: #5293
    @Test
    void nanInNonNanListIsFalse() {
      final Result row = querySingleRow("RETURN sqrt(-1) IN [1.0, 2.0, 3.0] AS result");
      assertThat((Boolean) row.getProperty("result")).isFalse();
    }

    // Regression: #5293
    @Test
    void nanInListAlsoContainingNanAmongNumbersIsFalse() {
      final Result row = querySingleRow("RETURN sqrt(-1) IN [1.0, sqrt(-1), 3.0] AS result");
      assertThat((Boolean) row.getProperty("result")).isFalse();
    }

    // Regression: #5293
    @Test
    void nanInsideNestedListIsFalse() {
      // List equality is element-wise, so a NaN element must make the enclosing lists unequal too.
      final Result row = querySingleRow("RETURN [1.0, sqrt(-1)] IN [[1.0, sqrt(-1)]] AS result");
      assertThat((Boolean) row.getProperty("result")).isFalse();
    }

    // Regression: #5293
    @Test
    void storedNanPropertyIsNotInListOfItself() {
      database.transaction(() -> database.command("opencypher", "CREATE (:NaNTest {value: sqrt(-1)})"));

      // Control: ordinary equality does not consider the stored NaN equal to itself.
      final ResultSet equalsRs = database.query("opencypher",
          "MATCH (n:NaNTest) WHERE n.value = n.value RETURN n.value AS v");
      assertThat(equalsRs.hasNext()).isFalse();

      // IN must agree with =.
      final ResultSet inRs = database.query("opencypher",
          "MATCH (n:NaNTest) WHERE n.value IN [n.value] RETURN n.value AS v");
      assertThat(inRs.hasNext()).isFalse();
    }

    // Regression: #5293
    @Test
    void mapWithNullValueInListPropagatesNullLikeEquals() {
      // Java's Map.equals treats null == null as true; Cypher must propagate null (3VL).
      final Result row = querySingleRow(
          "RETURN {a: null} = {a: null} AS equalsResult, {a: null} IN [{a: null}] AS inResult");
      assertThat((Boolean) row.getProperty("equalsResult")).isNull();
      assertThat((Boolean) row.getProperty("inResult")).isNull();
    }

    // Regression: #5293
    @Test
    void positiveAndNegativeZeroAreEqualUnderIn() {
      // Java's Double.equals says -0.0 != 0.0, but Cypher (and =) compare them numerically as equal.
      final Result row = querySingleRow(
          "RETURN 0.0 = -0.0 AS equalsResult, -0.0 IN [0.0] AS inResult");
      assertThat((Boolean) row.getProperty("equalsResult")).isTrue();
      assertThat((Boolean) row.getProperty("inResult")).isTrue();
    }

    // Regression: #5293
    @Test
    void nonNanMembershipStillWorks() {
      final Result row = querySingleRow(
          "RETURN 5 IN [1, 5, 9] AS found, 7 IN [1, 5, 9] AS notFound, 1 IN [1.0] AS crossNumeric, "
              + "'b' IN ['a', 'b'] AS str, true IN [false, true] AS bool");
      assertThat((Boolean) row.getProperty("found")).isTrue();
      assertThat((Boolean) row.getProperty("notFound")).isFalse();
      assertThat((Boolean) row.getProperty("crossNumeric")).isTrue();
      assertThat((Boolean) row.getProperty("str")).isTrue();
      assertThat((Boolean) row.getProperty("bool")).isTrue();
    }

    // Regression: #5293
    @Test
    void numberIsNotEqualToItsStringForm() {
      // Cypher TCK invariant: 5 IN ["5"] is false, consistently with 5 = "5".
      final Result row = querySingleRow("RETURN 5 = '5' AS equalsResult, 5 IN ['5'] AS inResult");
      assertThat((Boolean) row.getProperty("equalsResult")).isFalse();
      assertThat((Boolean) row.getProperty("inResult")).isFalse();
    }

    // Regression: #5293
    @Test
    void nullSemanticsOfInArePreserved() {
      final Result row = querySingleRow(
          "RETURN null IN [1, 2] AS nullLeft, 5 IN [1, null, 3] AS nullElementNotFound, "
              + "1 IN [1, null] AS nullElementFound, 3 IN null AS nullList");
      assertThat((Boolean) row.getProperty("nullLeft")).isNull();
      assertThat((Boolean) row.getProperty("nullElementNotFound")).isNull();
      assertThat((Boolean) row.getProperty("nullElementFound")).isTrue();
      assertThat((Boolean) row.getProperty("nullList")).isNull();
    }

    // Regression: #5293
    @Test
    void listMembershipWithNestedListsStillWorks() {
      final Result row = querySingleRow(
          "RETURN [1, 2] IN [[1, 2], [3]] AS found, [1, 2] IN [[2, 1]] AS notFound, "
              + "[1, null] IN [[1, null]] AS nullElement");
      assertThat((Boolean) row.getProperty("found")).isTrue();
      assertThat((Boolean) row.getProperty("notFound")).isFalse();
      assertThat((Boolean) row.getProperty("nullElement")).isNull();
    }

    // Regression: #5293
    @Test
    void inWithParameterListStillWorks() {
      final ResultSet rs = database.query("opencypher", "RETURN 2 IN $values AS result",
          Map.of("values", List.of(1, 2, 3)));
      assertThat(rs.hasNext()).isTrue();
      assertThat((Boolean) rs.next().getProperty("result")).isTrue();
    }

    // Regression: #5293
    /**
     * Cypher has no {@code NOT IN} operator - Neo4j has none either - so the negation is a NOT around the whole
     * membership test, and {@code InExpression} has no negated form to build. It carried an {@code isNot} flag that
     * both of its construction sites fixed at false, which read as a choice the parser was making and never was.
     */
    @Test
    void negationIsWrittenAroundInBecauseThereIsNoNotInOperator() {
      final Result row = querySingleRow(
          "RETURN NOT 2 IN [1, 2, 3] AS notFound, NOT 9 IN [1, 2, 3] AS notMissing, "
              + "NOT (2 IN [1, 2, 3]) AS parenthesised, NOT null IN [1] AS unknown, NOT null IN [] AS emptyList");
      assertThat((Boolean) row.getProperty("notFound")).isFalse();
      assertThat((Boolean) row.getProperty("notMissing")).isTrue();
      assertThat((Boolean) row.getProperty("parenthesised")).isFalse();
      assertThat((Boolean) row.getProperty("unknown")).isNull();
      assertThat((Boolean) row.getProperty("emptyList")).isTrue();
    }

    // Regression: #5293
    /** The form the flag would have stood for is not a query at all: the parser refuses it, as Neo4j does. */
    @Test
    void notInIsNotAnOperator() {
      for (final String query : new String[] {
          "RETURN 2 NOT IN [1, 2, 3] AS r",
          "MATCH (n:Item) WHERE n.name NOT IN ['a'] RETURN n" }) {
        final Throwable thrown = catchThrowable(() -> database.query("opencypher", query));
        assertThat(thrown).as("%s", query).isInstanceOf(CommandParsingException.class);
      }
    }

    // Regression: #5293
    @Test
    void whereInFiltersRowsConsistentlyWithEquals() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Item {name: 'a'}), (:Item {name: 'b'}), (:Item {name: 'c'})"));

      final ResultSet rs = database.query("opencypher",
          "MATCH (n:Item) WHERE n.name IN ['a', 'c'] RETURN n.name AS name ORDER BY name");
      assertThat(rs.hasNext()).isTrue();
      assertThat((String) rs.next().getProperty("name")).isEqualTo("a");
      assertThat(rs.hasNext()).isTrue();
      assertThat((String) rs.next().getProperty("name")).isEqualTo("c");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * Issue #13966: the legacy node seek ({@code MatchNodeStep}, which every OPTIONAL MATCH takes) and the relationship seek
   * ({@code MatchEdgeByIndexStep}) built one key per item of a list the statement computes, whatever its length, so
   * {@code p.id IN range(0, $max)} over a label of a few hundred vertices built and sought every value of the range. A computed list
   * longer than the label or relationship type now reads the type with the IN filter instead, as {@code NodeIndexSeek} does since
   * #11890, and gives the same answer.
   */
  @Nested
  class InLongComputedListReadsTheType extends TestHelper {
    private static final int NODES = 300;

    @BeforeEach
    void createGraph() {
      for (final String label : new String[] { "P", "Q", "Plain" })
        database.getSchema().createVertexType(label);
      for (final String type : new String[] { "T", "TPlain" })
        database.getSchema().createEdgeType(type);
      database.command("sql", "CREATE PROPERTY P.id LONG");
      database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
      database.command("sql", "CREATE PROPERTY Q.id LONG");
      database.command("sql", "CREATE INDEX ON Q (id) UNIQUE");
      database.command("sql", "CREATE PROPERTY T.k LONG");
      database.command("sql", "CREATE INDEX ON T (k) NOTUNIQUE");
      database.transaction(() -> {
        Vertex previous = null;
        Vertex previousPlain = null;
        for (int i = 0; i < NODES; i++) {
          final MutableVertex p = database.newVertex("P").set("id", (long) i).save();
          database.newVertex("Q").set("id", (long) (i + NODES)).save();
          final MutableVertex plain = database.newVertex("Plain").set("id", (long) i).save();
          if (previous != null) {
            previous.newEdge("T", p).set("k", (long) i).save();
            previousPlain.newEdge("TPlain", plain).set("k", (long) i).save();
          }
          previous = p;
          previousPlain = plain;
        }
      });
    }

    // Regression: #13966
    @Test
    void theLegacyNodeSeekReadsTheLabelForAComputedListLongerThanIt() {
      for (final String query : new String[] { "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN range(-10, 1000000) RETURN count(p) AS c",
          "WITH range(-10, 1000000) AS ids OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN ids RETURN count(p) AS c",
          "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN range(1000000, 290, -1) RETURN count(p) AS c" }) {
        final String plan = plan(query);
        assertThat(plan).as(query).contains("MATCH NODE").doesNotContain("[index: P[id]]");
        assertThat(count(query)).as(query).isEqualTo(count(query.replace("(p:P)", "(p:Plain)")));
      }
      assertThat(count("OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN range(-10, 1000000) RETURN count(p) AS c")).isEqualTo(NODES);
      assertThat(count("OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN range(1000000, 290, -1) RETURN count(p) AS c")).isEqualTo(10L);

      // A short computed list, and a list the caller passed, are still sought on the index
      final String shortList = "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN range(5, 7) RETURN count(p) AS c";
      assertThat(plan(shortList)).contains("[index: P[id]]");
      assertThat(count(shortList)).isEqualTo(3L);
      final List<Long> longParameter = new ArrayList<>();
      for (long i = 0; i < NODES * 2; i++)
        longParameter.add(i);
      final String parameter = "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN $ids RETURN count(p) AS c";
      assertThat(plan(parameter, Map.of("ids", longParameter))).contains("[index: P[id]]");
      assertThat(count(parameter, Map.of("ids", longParameter))).isEqualTo(NODES);
    }

    // Regression: #13966
    @Test
    void theLegacySeekAcrossTypesReadsTheTypesForAComputedListLongerThanThem() {
      final String query = "OPTIONAL MATCH /*steps*/ (p:P|Q) WHERE p.id IN range(-10, 1000000) RETURN count(p) AS c";
      assertThat(plan(query)).contains("MATCH NODE").doesNotContain("[index:");
      assertThat(count(query)).isEqualTo(2L * NODES);

      final String shortList = "OPTIONAL MATCH /*steps*/ (p:P|Q) WHERE p.id IN range(" + (NODES - 2) + ", " + (NODES + 1) + ") RETURN count(p) AS c";
      assertThat(plan(shortList)).contains("[index:");
      assertThat(count(shortList)).isEqualTo(4L);
    }

    // Regression: #13966
    @Test
    void theRelationshipSeekReadsTheTypeForAComputedListLongerThanIt() {
      for (final String query : new String[] { "MATCH ()-[r:T]->() WHERE r.k IN range(-10, 1000000) RETURN count(r) AS c",
          "MATCH ()-[r:T]->() WHERE r.k IN range(1000000, 290, -1) RETURN count(r) AS c",
          "MATCH (a)-[r:T]->(b) WHERE r.k IN range(0, 1000000) AND b.id >= 100 RETURN count(r) AS c" }) {
        final String plan = plan(query);
        assertThat(plan).as(query).contains("MATCH EDGE BY INDEX").contains("read by a scan of the type");
        assertThat(count(query)).as(query).isEqualTo(count(query.replace(":T]", ":TPlain]")));
      }
      assertThat(count("MATCH ()-[r:T]->() WHERE r.k IN range(-10, 1000000) RETURN count(r) AS c")).isEqualTo(NODES - 1L);
      assertThat(count("MATCH ()-[r:T]->() WHERE r.k IN range(1000000, 290, -1) RETURN count(r) AS c")).isEqualTo(10L);

      // The cost-based plan runs the same step under its EdgeIndexSeek, which names the scan too, with the IN filter above it
      final String labelled = "MATCH (a:P)-[r:T]->(b:P) WHERE r.k IN range(250, 1000000) RETURN count(r) AS c";
      assertThat(plan(labelled)).contains("EdgeIndexSeek").contains("read by a scan of the type");
      assertThat(count(labelled)).isEqualTo(NODES - 250L);

      // A short computed list, and a list the caller passed, are still sought on the index
      final String shortList = "MATCH ()-[r:T]->() WHERE r.k IN range(5, 7) RETURN count(r) AS c";
      assertThat(plan(shortList)).contains("MATCH EDGE BY INDEX").doesNotContain("read by a scan of the type");
      assertThat(count(shortList)).isEqualTo(3L);
      final List<Long> longParameter = new ArrayList<>();
      for (long i = 0; i < NODES * 2; i++)
        longParameter.add(i);
      final String parameter = "MATCH ()-[r:T]->() WHERE r.k IN $ks RETURN count(r) AS c";
      assertThat(plan(parameter, Map.of("ks", longParameter))).contains("MATCH EDGE BY INDEX").doesNotContain("read by a scan of the type");
      assertThat(count(parameter, Map.of("ks", longParameter))).isEqualTo(NODES - 1L);
    }

    // Regression: #13966
    /**
     * The start of a pattern comprehension is sought on the index too (#13622), with one key per item of the list: a computed list
     * longer than the label reads the label instead, which the database counts as the iteration of the type.
     */
    @Test
    void thePatternComprehensionStartReadsTheLabelForAComputedListLongerThanIt() {
      final String longList = "RETURN size([(p:P)-[:T]->() WHERE p.id IN range(-10, 1000000) | p.id]) AS c";
      long before = iteratedTypes();
      assertThat(count(longList)).isEqualTo(NODES - 1L);
      assertThat(iteratedTypes()).isGreaterThan(before);
      assertThat(count(longList.replace("(p:P)-[:T]", "(p:Plain)-[:TPlain]"))).isEqualTo(NODES - 1L);
      assertThat(count("RETURN size([(p:P)-[:T]->() WHERE p.id IN range(1000000, 290, -1) | p.id]) AS c")).isEqualTo(9L);

      // A short computed list, and a list the caller passed, are still sought on the index: the label is not iterated
      final List<Long> longParameter = new ArrayList<>();
      for (long i = 0; i < NODES * 2; i++)
        longParameter.add(i);
      before = iteratedTypes();
      assertThat(count("RETURN size([(p:P)-[:T]->() WHERE p.id IN range(5, 7) | p.id]) AS c")).isEqualTo(3L);
      assertThat(count("RETURN size([(p:P)-[:T]->() WHERE p.id IN $ids | p.id]) AS c", Map.of("ids", longParameter)))
          .isEqualTo(NODES - 1L);
      assertThat(iteratedTypes()).isEqualTo(before);
    }

    // Regression: #13966
    /**
     * A computed list the IN filter cannot hash (one holding a null) is walked by the filter for every record a scan reads, so
     * trading its seek for a scan would cost label x list: it is still sought, on each of the three paths, however long it is.
     */
    @Test
    void aComputedListTheFilterCannotHashIsStillSought() {
      final String nullable = "[x IN range(0, 999) | CASE WHEN x % 100 = 0 THEN null ELSE x END]";

      final String node = "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN " + nullable + " RETURN count(p) AS c";
      assertThat(plan(node)).contains("[index: P[id]]");
      assertThat(count(node)).isEqualTo(NODES - 3L).isEqualTo(count(node.replace("(p:P)", "(p:Plain)")));

      // The cost-based NodeIndexSeek (#11890) keeps its seek for such a list too
      final String costBased = "MATCH (p:P) WHERE p.id IN range(0, 999) + [null] RETURN p.id AS c";
      assertThat(plan(costBased)).contains("NodeIndexSeek(p:P)").doesNotContain("read by NodeByLabelScan");
      final String costBasedCount = "MATCH (p:P) WHERE p.id IN range(0, 999) + [null] RETURN count(p) AS c";
      assertThat(count(costBasedCount)).isEqualTo((long) NODES).isEqualTo(count(costBasedCount.replace("(p:P)", "(p:Plain)")));

      // The relationship seek plans only a list it can evaluate without a row: a function of literals
      final String edge = "MATCH ()-[r:T]->() WHERE r.k IN range(0, 999) + [null] RETURN count(r) AS c";
      assertThat(plan(edge)).contains("MATCH EDGE BY INDEX").doesNotContain("read by a scan of the type");
      assertThat(count(edge)).isEqualTo(NODES - 1L).isEqualTo(count(edge.replace(":T]", ":TPlain]")));

      final long before = iteratedTypes();
      assertThat(count("RETURN size([(p:P)-[:T]->() WHERE p.id IN " + nullable + " | p.id]) AS c")).isEqualTo(NODES - 4L);
      assertThat(iteratedTypes()).isEqualTo(before);
    }

    // Regression: #13966
    /**
     * A list of texts meets a LONG property as a text meets a number: compared as the declared property stores it, which the hash
     * of the IN filter does not answer, so the filter walks it for every record. Such a list is still sought, where a list of
     * numbers the filter evaluates once per execution reads the label.
     */
    @Test
    void aComputedListOfAnotherKindThanThePropertyIsStillSought() {
      final String texts = "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN [x IN range(0, 999) | toString(x)] RETURN count(p) AS c";
      assertThat(plan(texts)).contains("[index: P[id]]");

      final String numbers = "OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN [x IN range(0, 999) | x * 1] RETURN count(p) AS c";
      assertThat(plan(numbers)).contains("MATCH NODE").doesNotContain("[index: P[id]]");
      assertThat(count(numbers)).isEqualTo((long) NODES).isEqualTo(count(numbers.replace("(p:P)", "(p:Plain)")));

      final String costBased = "MATCH (p:P) WHERE p.id IN [x IN range(0, 999) | toString(x)] RETURN p.id AS c";
      assertThat(plan(costBased)).doesNotContain("read by NodeByLabelScan");
    }

    // Regression: #13966
    /**
     * A comprehension that reads the row is built anew by the IN filter for every record a scan reads: it is still sought, once per
     * row, however long it is.
     */
    @Test
    void aComputedListThatReadsTheRowIsStillSought() {
      final String query = "UNWIND [0, 1] AS offset OPTIONAL MATCH /*steps*/ (p:P) WHERE p.id IN [x IN range(0, 999) | x + offset] RETURN count(p) AS c";
      assertThat(plan(query)).contains("[index: P[id]]");
      assertThat(count(query)).isEqualTo(2L * NODES - 1L).isEqualTo(count(query.replace("(p:P)", "(p:Plain)")));
    }

    // Regression: #13966
    /**
     * The filter of a pattern comprehension start evaluates every source of the property for each vertex: a long computed list
     * beside one the filter walks keeps the seek, as the walk would cost label x list.
     */
    @Test
    void aPatternComprehensionStartWithAWalkedListBesideTheComputedOneIsStillSought() {
      final long before = iteratedTypes();
      assertThat(count("RETURN size([(p:P)-[:T]->() WHERE p.id IN range(-10, 1000000) OR p.id IN range(0, 999) + [null] | p.id]) AS c"))
          .isEqualTo(NODES - 1L);
      assertThat(iteratedTypes()).isEqualTo(before);
    }

    // Regression: #13966
    /**
     * A composite relationship seek whose keys are the product of a computed range and of a list the filter walks keeps the seek: the
     * filter would walk the second list for every edge a scan reads.
     */
    @Test
    void aCompositeRelationshipSeekWithAWalkedColumnIsStillSought() {
      database.getSchema().createEdgeType("TC");
      database.command("sql", "CREATE PROPERTY TC.a LONG");
      database.command("sql", "CREATE PROPERTY TC.b LONG");
      database.command("sql", "CREATE INDEX ON TC (a, b) NOTUNIQUE");
      database.transaction(() -> {
        final Vertex from = database.newVertex("Plain").set("id", -1L).save();
        for (int i = 0; i < 50; i++)
          from.newEdge("TC", database.newVertex("Plain").set("id", -2L).save()).set("a", (long) (i % 3), "b", (long) i).save();
      });

      final String walked = "MATCH ()-[r:TC]->() WHERE r.a IN range(0, 2) AND r.b IN range(0, 999) + [null] RETURN count(r) AS c";
      assertThat(plan(walked)).contains("MATCH EDGE BY INDEX").doesNotContain("read by a scan of the type");
      assertThat(count(walked)).isEqualTo(50L);

      final String hashed = "MATCH ()-[r:TC]->() WHERE r.a IN range(0, 2) AND r.b IN range(0, 999) RETURN count(r) AS c";
      assertThat(plan(hashed)).contains("MATCH EDGE BY INDEX").contains("read by a scan of the type");
      assertThat(count(hashed)).isEqualTo(50L);
    }

    // Regression: #13966
    /**
     * A DOUBLE property can hold a number from 2^53 up, which the IN filter answers by walking the range: a range over such a property
     * is still sought, on the cost-based and on the legacy path, where the same range over a LONG property reads the label.
     */
    @Test
    void aRangeOverAFractionalPropertyIsStillSought() {
      database.getSchema().createVertexType("D");
      database.getSchema().createVertexType("DPlain");
      database.command("sql", "CREATE PROPERTY D.id DOUBLE");
      database.command("sql", "CREATE INDEX ON D (id) UNIQUE");
      database.transaction(() -> {
        for (int i = 0; i < NODES; i++) {
          database.newVertex("D").set("id", (double) i).save();
          database.newVertex("DPlain").set("id", (double) i).save();
        }
      });

      final String costBased = "MATCH (d:D) WHERE d.id IN range(-10, 1000000) RETURN d.id AS c";
      assertThat(plan(costBased)).contains("NodeIndexSeek(d:D)").doesNotContain("read by NodeByLabelScan");
      // The same range over a LONG property reads the label
      assertThat(plan(costBased.replace("(d:D)", "(d:P)"))).contains("read by NodeByLabelScan");

      final String costBasedCount = "MATCH (d:D) WHERE d.id IN range(-10, 1000000) RETURN count(d) AS c";
      assertThat(count(costBasedCount)).isEqualTo((long) NODES).isEqualTo(count(costBasedCount.replace("(d:D)", "(d:DPlain)")));

      final String legacy = "OPTIONAL MATCH /*steps*/ (d:D) WHERE d.id IN range(-10, 1000000) RETURN count(d) AS c";
      assertThat(plan(legacy)).contains("[index: D[id]]");
      assertThat(count(legacy)).isEqualTo((long) NODES).isEqualTo(count(legacy.replace("(d:D)", "(d:DPlain)")));
    }

    // Regression: #13966
    /**
     * An OR of two IN lists on the property merges them into one seek. A list the filter walks for every vertex keeps the seek even
     * when the long range that would trade it for a scan of the label comes first, where two ranges read the label.
     */
    @Test
    void aWalkedListAnOrMergesAfterALongRangeIsStillSought() {
      final String walked = "MATCH (p:P) WHERE p.id IN range(0, 999) OR p.id IN (range(1000, 1999) + [null]) RETURN p.id AS c";
      assertThat(plan(walked)).contains("NodeIndexSeek(p:P)").doesNotContain("read by NodeByLabelScan");
      final String walkedCount = "MATCH (p:P) WHERE p.id IN range(0, 999) OR p.id IN (range(1000, 1999) + [null]) RETURN count(p) AS c";
      assertThat(count(walkedCount)).isEqualTo((long) NODES).isEqualTo(count(walkedCount.replace("(p:P)", "(p:Plain)")));

      final String hashed = "MATCH (p:P) WHERE p.id IN range(0, 999) OR p.id IN range(1000, 1999) RETURN p.id AS c";
      assertThat(plan(hashed)).contains("read by NodeByLabelScan");
    }

    private long iteratedTypes() {
      return ((Number) database.getStats().get("iterateType")).longValue();
    }

    private long count(final String query) {
      return count(query, Map.of());
    }

    private long count(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, query, new HashMap<>(parameters))) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private String plan(final String query) {
      return plan(query, Map.of());
    }

    private String plan(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = LegacySteps.queryAsMarked(database, "PROFILE " + query, new HashMap<>(parameters))) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }
}
