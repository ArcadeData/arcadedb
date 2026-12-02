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
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #11890: {@code WHERE n.prop IN <list>} is answered by an index seek when the list is a constant expression of the
 * statement ({@code range(a, b)}, a list concatenation, a list comprehension over constants), as it is for a literal list or a
 * parameter, and gives the answer the scan of an unindexed label gives.
 */
class CypherInConstantListIndexSeekIssue11890Test extends TestHelper {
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

  @Test
  void aConstantListInAnOrOfSeeksIsSoughtOnTheIndex() {
    final String query = "MATCH (p:P) WHERE p.id IN range(1, 3) OR p.id = 10 RETURN count(p) AS c";
    assertThat(plan(query, Map.of())).contains("NodeIndexSeek").doesNotContain("NodeByLabelScan");
    assertThat(count(query, Map.of())).isEqualTo(4L);
  }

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

  @Test
  void aListThatIsNotConstantStaysWithTheFilter() {
    // rand() answers differently on each call, a temporal constructor reaches the index as a Cypher value: both keep the filter
    for (final String predicate : new String[] { "p.id IN [x IN range(1, 3) | toInteger(x * rand())]",
        "p.id IN [date('2024-01-01')]" }) {
      final String query = "MATCH (p:P) WHERE " + predicate + " RETURN count(p) AS c";
      assertThat(plan(query, Map.of())).as(predicate).doesNotContain("NodeIndexSeek");
    }
  }

  @Test
  void aConstantListThatIsNoListIsRefusedWithAndWithoutTheIndex() {
    // toInteger('5') is a number, not a list: the seek refuses it as the scan does (issue #10541)
    for (final String label : new String[] { "P", "Plain" })
      assertThatThrownBy(() -> count("MATCH (p:" + label + ") WHERE p.id IN toInteger('5') RETURN count(p) AS c", Map.of())).as(label)
          .hasStackTraceContaining("IN requires a list");
  }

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
