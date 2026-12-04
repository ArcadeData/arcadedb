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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for Cypher 25 dynamic labels {@code $(expr)}: interpolation in SET and REMOVE, a null value on the write
 * paths, the value type a read path accepts, and every label consumer besides the node scan (hop targets, predicates,
 * relationship types).
 *
 * The tests of the issues whose setup is compatible are flat in this class, each group preceded by the description of
 * its issue; a nested class keeps its own fixture.
 */
class CypherDynamicLabelRegressionTest extends TestHelper {
  /*
   * Issue #7059: Neo4j 5 dynamic-label syntax {@code SET n:$(expression)} was parsed by the grammar
   * but never interpolated. {@code CypherASTBuilder.visitSetClause} flattened the whole {@code nodeLabels}
   * subtree with {@code getText()} and split the result on {@code [:&|]}, so the <i>source text</i> of the
   * expression became the label: a vertex type literally named {@code $(node.labels)} was created and
   * attached to every affected node, with no error at write time.
   * <p>
   * {@code visitRemoveClause} carried the mirror-image defect with the opposite symptom - it iterated
   * {@code nodeLabels().labelType()} only, so a dynamic label was silently dropped and {@code REMOVE n:$(x)}
   * was a no-op.
   * <p>
   * Node <i>patterns</i> already resolved {@code $(expr)} labels per row, so the gap was confined to the
   * two write clauses.
   */
  // Regression: #7059
  /** The exact shape graphiti emits for bulk node saves. */
  @Test
  void bulkMergeWithDynamicLabelAppliesTheInterpolatedLabel() {
    final List<Map<String, Object>> nodes = List.of(
        Map.of("uuid", "a", "labels", "Finding", "name", "x"),
        Map.of("uuid", "b", "labels", "Finding", "name", "y"));

    database.transaction(() -> database.command("opencypher", """
        UNWIND $nodes AS node
        MERGE (n:Entity {uuid: node.uuid})
        SET n:$(node.labels)
        SET n = node
        RETURN n.uuid
        """, Map.of("nodes", nodes)).close());

    // No junk type named after the uninterpolated expression, in any composite position.
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));

    // Both nodes carry Entity AND the interpolated Finding label.
    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity) RETURN n.uuid AS uuid, labels(n) AS l ORDER BY uuid");
    final List<String> uuids = new ArrayList<>();
    while (rs.hasNext()) {
      final Result row = rs.next();
      uuids.add(row.getProperty("uuid"));
      final List<String> labels = row.getProperty("l");
      assertThat(labels).containsExactlyInAnyOrder("Entity", "Finding");
    }
    assertThat(uuids).containsExactly("a", "b");
  }

  // Regression: #7059
  /** A dynamic label reachable through the {@code Finding} label proves the type really was created. */
  @Test
  void theInterpolatedLabelIsMatchable() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Entity {uuid: 'a'})").close();
      database.command("opencypher", "MATCH (n:Entity {uuid: 'a'}) SET n:$($label)", Map.of("label", "Finding")).close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:Finding) RETURN count(n) AS c");
    assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
  }

  // Regression: #7059
  /** A dynamic label expression may yield a list: every entry becomes a label, as in a node pattern. */
  @Test
  void aListValuedDynamicLabelAddsEveryLabel() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Entity {uuid: 'a'})").close();
      database.command("opencypher", "MATCH (n:Entity {uuid: 'a'}) SET n:$($labels)",
          Map.of("labels", List.of("Finding", "Claim"))).close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("Entity", "Finding", "Claim");
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));
  }

  // Regression: #7059
  /** Static and dynamic labels mix in one SET item, in either order. */
  @Test
  void staticAndDynamicLabelsCombineInOneSetItem() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Entity {uuid: 'a'})").close();
      database.command("opencypher", "MATCH (n:Entity {uuid: 'a'}) SET n:Audited:$($label):Reviewed",
          Map.of("label", "Finding")).close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l"))
        .containsExactlyInAnyOrder("Entity", "Audited", "Finding", "Reviewed");
  }

  // Regression: #7059
  /** The {@code IS} spelling of the same syntax: {@code SET n IS $(expr)}. */
  @Test
  void theIsSpellingInterpolatesToo() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Entity {uuid: 'a'})").close();
      database.command("opencypher", "MATCH (n:Entity {uuid: 'a'}) SET n IS $($label)", Map.of("label", "Finding")).close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("Entity", "Finding");
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));
  }

  // Regression: #7059
  /** REMOVE had the opposite symptom - the dynamic label was dropped from the AST, so the clause no-op'd. */
  @Test
  void removeWithADynamicLabelActuallyRemovesIt() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Entity:Finding {uuid: 'a'})").close();
      database.command("opencypher", "MATCH (n:Entity {uuid: 'a'}) REMOVE n:$($label)", Map.of("label", "Finding")).close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactly("Entity");
  }

  // Regression: #7059
  /** A per-row expression, not just a parameter: each row contributes its own label. */
  @Test
  void theExpressionIsEvaluatedPerRow() {
    database.transaction(() -> database.command("opencypher", """
        UNWIND [{uuid: 'a', labels: 'Finding'}, {uuid: 'b', labels: 'Claim'}] AS node
        CREATE (n:Entity {uuid: node.uuid})
        SET n:$(node.labels)
        """).close());

    assertThat(database.query("opencypher", "MATCH (n:Finding) RETURN count(n) AS c").next().<Long>getProperty("c"))
        .isEqualTo(1L);
    assertThat(database.query("opencypher", "MATCH (n:Claim) RETURN count(n) AS c").next().<Long>getProperty("c"))
        .isEqualTo(1L);
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));
  }

  // Regression: #7059
  /**
   * A label expression that resolves to something that is not a usable label name is rejected rather
   * than {@code toString()}-ed into a junk type: silently creating a type named {@code 42} or {@code {a=1}}
   * is the same class of schema corruption this issue is about.
   */
  @Test
  void anUnusableDynamicLabelValueIsRejected() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a'})").close());

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "MATCH (n:Entity {uuid: 'a'}) SET n:$($label)", Map.of("label", 42)).close()))
        .hasMessageContaining("label");

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "MATCH (n:Entity {uuid: 'a'}) SET n:$($label)", Map.of("label", "")).close()))
        .hasMessageContaining("label");

    assertThat(schemaTypeNames()).noneMatch(name -> name.equals("42"));
  }

  // Regression: #7059
  /**
   * The label expression can be the <i>only</i> place a binding is read. {@code CypherVariableUsage} decides which
   * bindings a write clause keeps alive, and it looked at the SET target and the value/target expressions only - so
   * an edge read solely from a dynamic label would have been dropped, the expression would have evaluated to null,
   * and the clause would have silently written nothing. Issues #5137 and #5013 are the same defect on the other
   * right-hand sides.
   */
  @Test
  void anEdgeReadOnlyByTheLabelExpressionStaysBound() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:Entity {uuid: 'a'})-[:LINK {kind: 'Finding'}]->(b:Entity {uuid: 'b'})").close());

    database.transaction(() -> database.command("opencypher",
        "MATCH (a:Entity {uuid: 'a'})-[r:LINK]->(b) SET a:$(r.kind)").close());

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("Entity", "Finding");
  }

  // Regression: #7059
  /** The same, for the REMOVE side. */
  @Test
  void anEdgeReadOnlyByTheRemoveLabelExpressionStaysBound() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:Entity:Finding {uuid: 'a'})-[:LINK {kind: 'Finding'}]->(b:Entity {uuid: 'b'})").close());

    database.transaction(() -> database.command("opencypher",
        "MATCH (a:Entity {uuid: 'a'})-[r:LINK]->(b) REMOVE a:$(r.kind)").close());

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactly("Entity");
  }

  // Regression: #7059
  /**
   * A label item is evaluated after the items before it were applied and before the items after it (issue #12832), so a
   * label expression reading a property the clause overwrites later still sees the value it had.
   */
  @Test
  void theLabelExpressionReadsTheValueBeforeALaterItem() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a', kind: 'Finding'})").close());

    database.transaction(() -> database.command("opencypher",
        "MATCH (n:Entity {uuid: 'a'}) SET n:$(n.kind), n.kind = 'Claim'").close());

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l, n.kind AS k");
    final Result row = rs.next();
    assertThat(row.<List<String>>getProperty("l")).containsExactlyInAnyOrder("Entity", "Finding");
    assertThat(row.<String>getProperty("k")).isEqualTo("Claim");
  }

  // Regression: #7059
  /** ...and one reading a property an earlier item of the clause wrote sees the written value (issue #12832). */
  @Test
  void theLabelExpressionReadsTheValueAnEarlierItemWrote() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a', kind: 'Finding'})").close());

    database.transaction(() -> database.command("opencypher",
        "MATCH (n:Entity {uuid: 'a'}) SET n.kind = 'Claim', n:$(n.kind)").close());

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l, n.kind AS k");
    final Result row = rs.next();
    assertThat(row.<List<String>>getProperty("l")).containsExactlyInAnyOrder("Entity", "Claim");
    assertThat(row.<String>getProperty("k")).isEqualTo("Claim");
  }

  // Regression: #7059
  /**
   * The REMOVE counterpart of {@link #theLabelExpressionReadsThePreClauseState()}. A clause assigns
   * simultaneously in Cypher, so a label expression reading a property the same clause removes must still
   * see the pre-clause value - {@code RemoveStep} applied its items in source order, so the property was
   * already gone and the expression evaluated to null, making the label removal a silent no-op.
   */
  @Test
  void theRemoveLabelExpressionReadsThePreClauseState() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Entity {uuid: 'a', kind: 'Finding'})").close();
      database.command("opencypher", "MATCH (n:Entity {uuid: 'a'}) SET n:$(n.kind)").close();
    });

    database.transaction(() -> database.command("opencypher",
        "MATCH (n:Entity {uuid: 'a'}) REMOVE n.kind, n:$(n.kind)").close());

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l, n.kind AS k");
    final Result row = rs.next();
    assertThat(row.<List<String>>getProperty("l")).containsExactly("Entity");
    assertThat(row.<String>getProperty("k")).isNull();
  }

  // Regression: #7059
  /**
   * {@code visitNodePattern} strips the backticks off an escaped variable, and so does the REMOVE side of
   * this clause pair, so a SET that keeps them cannot find the row value and drops the label write.
   */
  @Test
  void aBacktickEscapedVariableAcceptsADynamicLabel() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Entity {uuid: 'a'})").close());

    database.transaction(() -> database.command("opencypher",
        "MATCH (`my node`:Entity {uuid: 'a'}) SET `my node`:$($label)", Map.of("label", "Finding")).close());

    final ResultSet rs = database.query("opencypher", "MATCH (n:Entity {uuid: 'a'}) RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("Entity", "Finding");
  }

  // Regression: #7059
  /**
   * Issue #7151, reported against a snapshot that predated the fix above: the dynamic label written as a bare
   * <i>string literal</i>, {@code SET n:$('W')}, rather than as a parameter or a property read. It is the one
   * shape of the expression whose source text is a plausible label on its own, so a regression here would land a
   * type literally named {@code $('W')} exactly as the report describes. Neo4j 2026.06 yields {@code [U, W]}.
   */
  @Test
  void aStringLiteralDynamicLabelInterpolates() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:U {id: 1})").close();
      database.command("opencypher", "MATCH (n:U) WHERE n.id = 1 SET n:$('W')").close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:U) WHERE n.id = 1 RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("U", "W");
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));
  }

  // Regression: #7059
  /** The label the literal produced has to be reachable by name, not merely present in {@code labels()}. */
  @Test
  void theStringLiteralLabelIsMatchable() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:U {id: 1})").close();
      database.command("opencypher", "MATCH (n:U) WHERE n.id = 1 SET n:$('W')").close();
    });

    assertThat(database.query("opencypher", "MATCH (n:W) RETURN count(n) AS c").next().<Long>getProperty("c")).isEqualTo(1L);
  }

  // Regression: #7059
  /**
   * The reporter drove this over the HTTP command API, which runs each statement on its own implicit transaction
   * rather than inside a caller-opened one. Label writes rewrite the record, so the two paths commit differently.
   */
  @Test
  void aStringLiteralDynamicLabelInterpolatesUnderAutocommit() {
    database.command("opencypher", "CREATE (n:U {id: 1})").close();
    database.command("opencypher", "MATCH (n:U) WHERE n.id = 1 SET n:$('W')").close();

    final ResultSet rs = database.query("opencypher", "MATCH (n:U) WHERE n.id = 1 RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("U", "W");
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));
  }

  // Regression: #7059
  /** The REMOVE mirror of the literal form, the shape issue #7093 reported. */
  @Test
  void aStringLiteralDynamicLabelIsRemovable() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:U:W {id: 1})").close();
      database.command("opencypher", "MATCH (n:U) WHERE n.id = 1 REMOVE n:$('W')").close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:U) WHERE n.id = 1 RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactly("U");
  }

  // Regression: #7059
  /**
   * An expression, not just a literal: {@code $('W' + 'X')} has to be evaluated, and its source text is not a
   * label at all. Neo4j applies {@code WX}.
   */
  @Test
  void aComputedStringExpressionDynamicLabelInterpolates() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:U {id: 1})").close();
      database.command("opencypher", "MATCH (n:U) WHERE n.id = 1 SET n:$('W' + 'X')").close();
    });

    final ResultSet rs = database.query("opencypher", "MATCH (n:U) WHERE n.id = 1 RETURN labels(n) AS l");
    assertThat(rs.next().<List<String>>getProperty("l")).containsExactlyInAnyOrder("U", "WX");
    assertThat(schemaTypeNames()).noneMatch(name -> name.contains("$("));
  }

  private List<String> schemaTypeNames() {
    return database.getSchema().getTypes().stream().map(t -> t.getName()).toList();
  }

  /*
   * Issue #7093: {@code REMOVE n:$('V')} succeeded without an error but left label {@code V} on the node, while the
   * static {@code REMOVE n:V} removed it. The reporter's exact script: an unlabelled {@code MATCH} on a property, a
   * literal-string dynamic label, and a node created with two labels in one pattern. The dynamic-label interpolation
   * landed with issue #7059; this pins the reporter's scenario, which differs from the #7059 coverage in every one of
   * those three respects, so a regression in any of them is caught here.
   */
  private List<String> labelsOfNode1() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n {id: 1}) RETURN labels(n) AS l")) {
      final List<String> labels = rs.next().getProperty("l");
      assertThat(rs.hasNext()).isFalse();
      return labels;
    }
  }

  // Regression: #7093
  @Test
  void aLiteralStringDynamicLabelIsRemovedLikeTheStaticForm() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:U:V {id: 1})").close());
    assertThat(labelsOfNode1()).containsExactlyInAnyOrder("U", "V");

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) REMOVE n:$('V')").close());

    assertThat(labelsOfNode1()).containsExactly("U");
  }

  // Regression: #7093
  @Test
  void theStaticFormStaysTheControl() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:U:V {id: 1})").close());

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) REMOVE n:V").close());

    assertThat(labelsOfNode1()).containsExactly("U");
  }

  // Regression: #7093
  /** Both spellings in one statement, each removing one of the two labels, leave the node with neither. */
  @Test
  void staticAndDynamicRemovalsCombineInOneClause() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:U:V:W {id: 1})").close());

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) REMOVE n:U:$('V')").close());

    assertThat(labelsOfNode1()).containsExactly("W");
  }

  // Regression: #7093
  /** The {@code IS} spelling of the same removal. */
  @Test
  void theIsSpellingRemovesTheDynamicLabelToo() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:U:V {id: 1})").close());

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) REMOVE n IS $('V')").close());

    assertThat(labelsOfNode1()).containsExactly("U");
  }

  /*
   * Issue #13983: a dynamic label {@code $(expr)} that is null, or a list with a null entry, is a type error in CREATE, MERGE, SET and REMOVE, as it
   * is in Neo4j 5.26.33 and on the read paths (#12338). It contributed no label: a missing parameter created an unlabelled node and made
   * {@code MERGE (n:$($label) {id: 5})} match a node of any label.
   */
  private static final Map<String, Object> NULL_LABEL = Collections.singletonMap("l", null);

  private static final Map<String, Object> NULL_ENTRY = Map.of("l", Arrays.asList("DNW1", null));

  // Regression: #13983
  @Test
  void createRefusesANullAndCreatesNothing() {
    database.command("opencypher", "CREATE (:DNW0 {id: 5})").close();
    assertThatThrownBy(() -> run("CREATE (n:$($l)) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("CREATE (n:$($l)) RETURN labels(n) AS v", NULL_ENTRY)).hasMessageContaining("null");
    assertThat(count("MATCH (n) RETURN count(n) AS v")).isEqualTo(1L);
  }

  // Regression: #13983
  @Test
  void mergeRefusesANullInsteadOfMatchingANodeOfAnyLabel() {
    database.command("opencypher", "CREATE (:DNW0 {id: 5})").close();
    assertThatThrownBy(() -> run("MERGE (n:$($l) {id: 5}) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MERGE (n:$($l) {id: 5}) RETURN labels(n) AS v", Map.of("l", Arrays.asList("DNW0", null))))
        .hasMessageContaining("null");
    assertThat(run("MATCH (n) RETURN labels(n) AS v", Map.of())).containsExactly(List.of("DNW0"));
    assertThat(count("MATCH (n) RETURN count(n) AS v")).isEqualTo(1L);
  }

  // Regression: #13983
  @Test
  void setAndRemoveRefuseANullAndChangeNothing() {
    database.command("opencypher", "CREATE (:DNW0 {id: 5})").close();
    assertThatThrownBy(() -> run("MATCH (n:DNW0) SET n:$($l) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MATCH (n:DNW0) SET n:$($l) RETURN labels(n) AS v", NULL_ENTRY)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MATCH (n:DNW0) REMOVE n:$($l) RETURN labels(n) AS v", NULL_LABEL)).hasMessageContaining("null");
    assertThatThrownBy(() -> run("MATCH (n:DNW0) REMOVE n:$($l) RETURN labels(n) AS v", Map.of("l", Arrays.asList("DNW0", null)))).hasMessageContaining("null");
    assertThat(run("MATCH (n) RETURN labels(n) AS v", Map.of())).containsExactly(List.of("DNW0"));
  }

  // Regression: #13983
  @Test
  void validValuesAndTheEmptyListStillWork() {
    assertThat(run("CREATE (n:$($l)) RETURN labels(n) AS v", Map.of("l", "DNW2"))).containsExactly(List.of("DNW2"));
    assertThat(run("CREATE (n:$($l)) RETURN labels(n) AS v", Map.of("l", List.of("DNW3", "DNW4")))).hasSize(1);
    assertThat(run("CREATE (n:DNW5:$($l)) RETURN size(labels(n)) AS v", Map.of("l", List.of()))).containsExactly(1L);
    assertThat(run("MATCH (n:DNW2) SET n:$($l) RETURN size(labels(n)) AS v", Map.of("l", List.of()))).containsExactly(1L);
  }

  private long count(final String query) {
    return ((Number) run(query, Map.of()).getFirst()).longValue();
  }

  private List<Object> run(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.command("opencypher", query, params)) {
      return rs.stream().map(row -> row.<Object>getProperty("v")).toList();
    }
  }

  /*
   * Issue #11776: a Cypher 25 dynamic {@code $(expr)} label was honoured by the node scan, the variable-length hop and the
   * write clauses, but every other label consumer received an empty static label list, which means "no constraint": the
   * predicate {@code n:$(expr)} was always true, a single-hop target {@code (b:$(expr))} accepted any label, and a
   * relationship type {@code [:$(expr)]} in MATCH matched every type.
   */
  private List<Object> column(final String query, final String column, final Object... params) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, toMap(params))) {
      while (rs.hasNext())
        out.add(rs.next().getProperty(column));
    }
    return out;
  }

  private static Map<String, Object> toMap(final Object... params) {
    final Map<String, Object> map = new HashMap<>();
    for (int i = 0; i < params.length; i += 2)
      map.put((String) params[i], params[i + 1]);
    return map;
  }

  private void create(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  /** Single-hop target {@code (b:$(expr))} and every pattern consumer built on it. */
  @Nested
  class HopTarget {
    private void setUpGraph() {
      create("CREATE (a:A {name:'a1'}), (b1:B {x:1}), (b2:B {x:2}), (c:C {x:3}), (a)-[:R]->(b1), (a)-[:R]->(b2), (a)-[:R]->(c)");
    }

    // Regression: #11776
    @Test
    void singleHopTargetHonoursTheDynamicLabel() {
      setUpGraph();
      assertThat(column("MATCH (a:A)-[:R]->(b:$('B')) RETURN b.x AS x ORDER BY x", "x")).containsExactly(1, 2);
    }

    // Regression: #11776
    @Test
    void singleHopTargetHonoursAParameterLabel() {
      setUpGraph();
      assertThat(column("MATCH (a:A)-[:R]->(b:$($label)) RETURN b.x AS x ORDER BY x", "x", "label", "B")).containsExactly(1, 2);
    }

    // Regression: #11776
    @Test
    void controlsVariableLengthAndAnchorScanStayCorrect() {
      setUpGraph();
      assertThat(column("MATCH (a:A)-[:R*1..1]->(b:$('B')) RETURN b.x AS x ORDER BY x", "x")).containsExactly(1, 2);
      assertThat(column("MATCH (b:$('B'))<-[:R]-(a:A) RETURN b.x AS x ORDER BY x", "x")).containsExactly(1, 2);
    }

    // Regression: #11776
    @Test
    void aLabelNobodyHasMatchesNothing() {
      setUpGraph();
      assertThat(column("MATCH (x:A)-[:R]->(a:$('Nope')) RETURN a.x AS x", "x")).isEmpty();
    }

    // Regression: #11776
    @Test
    void aBoundTargetIsCheckedAgainstTheDynamicLabel() {
      setUpGraph();
      assertThat(column("MATCH (x:A), (a:B) MATCH (x)-[:R]->(a:$('C')) RETURN a.x AS x", "x")).isEmpty();
      assertThat(column("MATCH (x:A), (a:B) MATCH (x)-[:R]->(a:$('B')) RETURN a.x AS x ORDER BY x", "x")).containsExactly(1, 2);
    }

    // Regression: #11776
    @Test
    void staticAndDynamicConjunctionOnTheTarget() {
      setUpGraph();
      assertThat(column("MATCH (a:A)-[:R]->(b:B:$('C')) RETURN b.x AS x", "x")).isEmpty();
    }

    // Regression: #11776
    @Test
    void patternComprehension() {
      setUpGraph();
      final List<Object> xs = column("MATCH (a:A) RETURN [(a)-[:R]->(b:$('B')) | b.x] AS xs", "xs");
      assertThat(xs).hasSize(1);
      assertThat((List<Object>) xs.getFirst()).containsExactlyInAnyOrder(1, 2);
    }

    // Regression: #11776
    @Test
    void countSubquery() {
      setUpGraph();
      assertThat(column("MATCH (a:A) RETURN COUNT { (a)-[:R]->(b:$('B')) } AS n", "n")).containsExactly(2L);
    }

    // Regression: #11776
    @Test
    void existsSubquery() {
      setUpGraph();
      assertThat(column("MATCH (a:A) WHERE EXISTS { (a)-[:R]->(:$('Nope')) } RETURN a.name AS name", "name")).isEmpty();
      assertThat(column("MATCH (a:A) WHERE EXISTS { (a)-[:R]->(:$('C')) } RETURN a.name AS name", "name")).containsExactly("a1");
    }

    // Regression: #11776
    @Test
    void optionalMatch() {
      create("CREATE (b1:B {x:1}), (c:C {x:3}), (a:A {x:0}), (a)-[:R]->(b1), (a)-[:S]->(c)");
      final List<Object> xs = column("MATCH (a:A) OPTIONAL MATCH (a)-[:R|S]->(n:$('Nope')) RETURN n.x AS x", "x");
      assertThat(xs).hasSize(1);
      assertThat(xs.getFirst()).isNull();
    }

    // Regression: #11776
    @Test
    void groupedCountDoesNotOverCount() {
      setUpGraph();
      assertThat(column("MATCH (a:A)-[:R]->(:$('B')) RETURN a.name AS name, count(*) AS n", "n")).containsExactly(2L);
      assertThat(column("MATCH (a:A)-[:R]->(:$('B')) RETURN count(*) AS n", "n")).containsExactly(2L);
    }
  }

  /** The predicate {@code n:$(expr)} in WHERE and RETURN. */
  @Nested
  class Predicate {
    // Regression: #11776
    @Test
    void whereFiltersOnTheDynamicLabel() {
      create("CREATE (b1:B {x:1}), (c:C {x:3}), (a:A {x:0})");
      assertThat(column("MATCH (n) WHERE n:$($label) RETURN n.x AS x ORDER BY x", "x", "label", "B")).containsExactly(1);
    }

    // Regression: #11776
    @Test
    void returnEvaluatesTheDynamicLabelPerRow() {
      create("CREATE (b1:B {x:1}), (c:C {x:3}), (a:A {x:0})");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN n.x AS x, n:$($label) AS b ORDER BY x",
          Map.of("label", "B"))) {
        final List<Boolean> flags = new ArrayList<>();
        while (rs.hasNext())
          flags.add(rs.next().getProperty("b"));
        assertThat(flags).containsExactly(false, true, false);
      }
    }

    // Regression: #11776
    @Test
    void dynamicAndStaticAgree() {
      create("CREATE (c:C {x:3})");
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:C) RETURN n:$('B') AS isB, n:B AS isB2, n:$('C') AS isC")) {
        final Result r = rs.next();
        assertThat((Boolean) r.getProperty("isB")).isFalse();
        assertThat((Boolean) r.getProperty("isB2")).isFalse();
        assertThat((Boolean) r.getProperty("isC")).isTrue();
      }
    }

    // Regression: #11776
    @Test
    void negation() {
      create("CREATE (b1:B {x:1}), (c:C {x:3}), (a:A {x:0})");
      assertThat(column("MATCH (n) WHERE NOT n:$('B') RETURN n.x AS x ORDER BY x", "x")).containsExactly(0, 3);
    }

    // Regression: #11776
    @Test
    void staticAndDynamicConjunction() {
      create("CREATE (b1:B {x:1}), (c:C {x:3}), (a:A {x:0})");
      assertThat(column("MATCH (n) WHERE n:B:$('C') RETURN n.x AS x", "x")).isEmpty();
      assertThat(column("MATCH (n) WHERE n:B:$('B') RETURN n.x AS x", "x")).containsExactly(1);
    }

    // Regression: #11776
    @Test
    void isSpelling() {
      create("CREATE (b1:B {x:1}), (c:C {x:3})");
      assertThat(column("MATCH (n) WHERE n IS $('B') RETURN n.x AS x", "x")).containsExactly(1);
    }

    // Regression: #11776
    @Test
    void aListValueRequiresEveryLabel() {
      create("CREATE (b1:B:C {x:1}), (c:C {x:3})");
      assertThat(column("MATCH (n) WHERE n:$(['B','C']) RETURN n.x AS x", "x")).containsExactly(1);
    }
  }

  /** The relationship type {@code [:$(expr)]} in MATCH. */
  @Nested
  class RelationshipType {
    private void setUpGraph() {
      create("CREATE (b1:B {x:1}), (c:C {x:3}), (a:A {x:0}), (a)-[:R]->(b1), (a)-[:S]->(c)");
    }

    // Regression: #11776
    @Test
    void dynamicTypeFiltersTheHop() {
      setUpGraph();
      assertThat(column("MATCH (:A)-[r:$('R')]->(n) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1);
      assertThat(column("MATCH (:A)-[r:$($t)]->(n) RETURN n.x AS x ORDER BY x", "x", "t", "S")).containsExactly(3);
    }

    // Regression: #11776
    @Test
    void dynamicTypeInExistsAndComprehension() {
      setUpGraph();
      assertThat(column("MATCH (a:A) RETURN COUNT { (a)-[:$('S')]->() } AS n", "n")).containsExactly(1L);
      final List<Object> xs = column("MATCH (a:A) RETURN [(a)-[:$('R')]->(b) | b.x] AS xs", "xs");
      assertThat((List<Object>) xs.getFirst()).containsExactly(1);
    }

    // Regression: #11776
    @Test
    void dynamicTypeOnVariableLength() {
      setUpGraph();
      assertThat(column("MATCH (:A)-[:$('S')*1..2]->(n) RETURN n.x AS x", "x")).containsExactly(3);
    }

    // Regression: #11776
    @Test
    void anUnknownTypeMatchesNothing() {
      setUpGraph();
      assertThat(column("MATCH (:A)-[r:$('Nope')]->(n) RETURN n.x AS x", "x")).isEmpty();
    }
  }

  /** The remaining read shapes: shortest path, quantified paths, mixed type lists, pattern predicates, row-bound labels. */
  @Nested
  class OtherReadShapes {
    private void setUpGraph() {
      create("CREATE (a:A {name:'B', x:0}), (b1:B {x:1}), (b2:B:C {x:2}), (c:C {x:3}), "
          + "(a)-[:R]->(b1), (b1)-[:R]->(b2), (a)-[:S]->(c)");
    }

    // Regression: #11776
    @Test
    void shortestPathHonoursTheDynamicType() {
      setUpGraph();
      assertThat(column("MATCH p = shortestPath((a:A)-[:$('S')*]->(n:C)) RETURN n.x AS x", "x")).containsExactly(3);
      assertThat(column("MATCH p = shortestPath((a:A)-[:$('R')*]->(n:C)) RETURN n.x AS x", "x")).containsExactly(2);
    }

    // Regression: #11776
    @Test
    void quantifiedPathHonoursTheDynamicTypeAndTarget() {
      setUpGraph();
      assertThat(column("MATCH (a:A) ((x)-[:$('R')]->(y)){1,2} (n) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 2);
      assertThat(column("MATCH (a:A)-[:R]->{1,2}(n:$('C')) RETURN n.x AS x", "x")).containsExactly(2);
    }

    // Regression: #11776
    @Test
    void mixedStaticAndDynamicTypes() {
      setUpGraph();
      assertThat(column("MATCH (:A)-[:R|$('S')]->(n) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 3);
      assertThat(column("MATCH (:A)-[:R|$('Nope')]->(n) RETURN n.x AS x", "x")).containsExactly(1);
    }

    // Regression: #11776
    @Test
    void patternPredicate() {
      setUpGraph();
      assertThat(column("MATCH (a:A) WHERE (a)-[:$('S')]->(:C) RETURN a.x AS x", "x")).containsExactly(0);
      assertThat(column("MATCH (a:A) WHERE (a)-[:$('R')]->(:C) RETURN a.x AS x", "x")).isEmpty();
      assertThat(column("MATCH (a:A) WHERE (a)-->(:$('Nope')) RETURN a.x AS x", "x")).isEmpty();
    }

    // Regression: #11776
    @Test
    void labelReadFromAnEarlierBinding() {
      setUpGraph();
      assertThat(column("MATCH (a:A) MATCH (a)-[:R]->(b:$(a.name)) RETURN b.x AS x", "x")).containsExactly(1);
      assertThat(column("MATCH (a:A) MATCH (a)-[]->(b) WHERE b:$(a.name) RETURN b.x AS x", "x")).containsExactly(1);
    }

    // Regression: #11776
    /** Adversarial finding: a node disjunction of a static and a dynamic label dropped the dynamic alternative off the anchor. */
    @Test
    void nodeDisjunctionOfStaticAndDynamicLabels() {
      create("CREATE (a:A {x:0}), (b:B {x:1}), (c:C {x:2}), (a)-[:R]->(b), (a)-[:R]->(c)");
      assertThat(column("MATCH (a:A)-[:R]->(n:C|$('B')) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 2);
      assertThat(column("MATCH (a:A)-[:R]->(n:Missing|$('B')) RETURN n.x AS x", "x")).containsExactly(1);
      assertThat(column("MATCH (n:C|$('B')) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 2);
      assertThat(column("MATCH (n:C|$('B'))<-[:R]-(:A) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 2);
      final List<Object> xs = column("MATCH (a:A) RETURN [(a)-[:R]->(n:C|$('B')) | n.x] AS xs", "xs");
      assertThat((List<Object>) xs.getFirst()).containsExactlyInAnyOrder(1, 2);
      assertThat(column("MATCH (a:A) WHERE (a)-[:R]->(:Missing|$('B')) RETURN a.x AS x", "x")).containsExactly(0);
      assertThat(column("MATCH (a:A) RETURN COUNT { (a)-[:R]->(:C|$('B')) } AS n", "n")).containsExactly(2L);
    }

    // Regression: #11776
    @Test
    void mergeWithADynamicLabelStaysIdempotent() {
      create("MERGE (n:$('E') {x:5})");
      create("MERGE (n:$('E') {x:5})");
      assertThat(column("MATCH (n:E) RETURN count(n) AS c", "c")).containsExactly(1L);
    }
  }

  /** Findings from the PR review. */
  @Nested
  class ReviewFindings {
    // Regression: #11776
    /** {@code $(list)} is {@code $all(list)}: under {@code |} it is one conjunctive operand, A OR (B AND C). */
    @Test
    void aListValuedDynamicLabelInADisjunctionIsOneConjunctiveOperand() {
      create("CREATE (s:S), (a:A {x:1}), (b:B {x:2}), (bc:B:C {x:3}), (c:C {x:4}), "
          + "(s)-[:R]->(a), (s)-[:R]->(b), (s)-[:R]->(bc), (s)-[:R]->(c)");
      assertThat(column("MATCH (n) WHERE n:A|$(['B','C']) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 3);
      assertThat(column("MATCH (n) WHERE n:A|$($l) RETURN n.x AS x ORDER BY x", "x", "l", List.of("B", "C"))).containsExactly(1, 3);
      assertThat(column("MATCH (n:A|$(['B','C'])) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 3);
      assertThat(column("MATCH (:S)-[:R]->(n:A|$(['B','C'])) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 3);
      // a one-element list and a plain string are the single label
      assertThat(column("MATCH (n) WHERE n:A|$(['B']) RETURN n.x AS x ORDER BY x", "x")).containsExactly(1, 2, 3);
    }

    // Regression: #11776
    @Test
    void aListValuedDynamicTypeInADisjunctionCannotMatchAnEdge() {
      create("CREATE (s:S), (t:T), (s)-[:A {x:1}]->(t), (s)-[:B {x:2}]->(t), (s)-[:C {x:3}]->(t)");
      assertThat(column("MATCH (:S)-[r:A|$(['B','C'])]->() RETURN r.x AS x ORDER BY x", "x")).containsExactly(1);
      assertThat(column("MATCH (:S)-[r]->() WHERE r:A|$(['B','C']) RETURN r.x AS x ORDER BY x", "x")).containsExactly(1);
      assertThat(column("MATCH (:S)-[r:A|$(['B'])]->() RETURN r.x AS x ORDER BY x", "x")).containsExactly(1, 2);
    }

    // Regression: #11776
    @Test
    void anUndefinedNameInADynamicRelationshipTypeIsRejected() {
      create("CREATE (a:A)-[:R]->(:B)");
      assertThatThrownBy(() -> column("MATCH (a:A)-[r:$(missingType)]->(n) RETURN n", "n"))
          .hasMessageContaining("missingType");
      assertThat(column("WITH 'R' AS t MATCH (:A)-[r:$(t)]->(n) RETURN count(n) AS c", "c")).containsExactly(1L);
    }

    // Regression: #11776
    @Test
    void shortestPathExpressionChecksTheEndpointLabels() {
      create("CREATE (a:A {x:0}), (b:B {x:1}), (c:B:C {x:2}), (a)-[:R]->(b), (b)-[:R]->(c)");
      assertThat(column("MATCH (a:A), (b:B) RETURN b.x AS x, shortestPath((a)-[:R*]->(b:$('C'))) IS NULL AS none ORDER BY x",
          "none")).containsExactly(true, false);
      assertThat(column("MATCH (a:A), (b:B) RETURN b.x AS x, shortestPath((a)-[:R*]->(b:C)) IS NULL AS none ORDER BY x",
          "none")).containsExactly(true, false);
    }

    // Regression: #11776
    /**
     * A dynamic label that evaluates to null is a type error, on a node and on a relationship alike (issue #12338: it used to
     * add no constraint); the empty list is the empty conjunction, which holds.
     */
    @Test
    void aNullDynamicLabelIsATypeErrorOnNodesAndRelationships() {
      create("CREATE (a:A)-[:R]->(:B)");
      assertThatThrownBy(() -> column("MATCH (n:A) RETURN n:$(null) AS b", "b")).isInstanceOf(TypeMismatchException.class);
      assertThatThrownBy(() -> column("MATCH ()-[r]->() RETURN r:$(null) AS b", "b")).isInstanceOf(TypeMismatchException.class);
      assertThat(column("MATCH (n:A) RETURN n:$([]) AS b", "b")).containsExactly(true);
      assertThat(column("MATCH ()-[r]->() RETURN r:$([]) AS b", "b")).containsExactly(true);
    }
  }

  /**
   * Issue #12338: the value of a Cypher 25 dynamic label or type {@code $(expr)} on a READ path must be a
   * {@code STRING NOT NULL} or a {@code LIST<STRING NOT NULL> NOT NULL}, as the Cypher manual states and Neo4j enforces. Before,
   * {@code null} added no label (so a missing {@code $label} parameter matched the whole graph) and any other value was
   * {@code toString()}-ed into a label name. Also covers {@code $any(...)}, which the read paths treated as {@code $all(...)}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DynamicLabelValue extends TestHelper {

    @BeforeEach
    void setUpGraph() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A {x:1}), (b:B {x:2}), (ab:A:B {x:3}), (a)-[:R]->(b), (b)-[:S]->(ab)").close());
    }

    private long count(final String query, final Object... params) {
      final Map<String, Object> map = new HashMap<>();
      for (int i = 0; i < params.length; i += 2)
        map.put((String) params[i], params[i + 1]);
      try (final ResultSet rs = database.query("opencypher", query, map)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private void assertTypeError(final String query, final Object... params) {
      assertThatThrownBy(() -> count(query, params)).as(query)
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("dynamic label");
    }

    // Regression: #12338
    @Test
    void nullIsATypeErrorOnEveryReadPath() {
      assertTypeError("MATCH (n:$(null)) RETURN count(n) AS c");
      assertTypeError("MATCH (n) WHERE n:$(null) RETURN count(n) AS c");
      assertTypeError("MATCH ()-[r:$(null)]->() RETURN count(r) AS c");
      assertTypeError("MATCH (a:A)-[:R]->(b:$(null)) RETURN count(b) AS c");
      assertTypeError("MATCH (a:A)-[:R*1..2]->(b:$(null)) RETURN count(b) AS c");
      assertTypeError("MATCH (a:A)-[:$(null)*1..2]->(b) RETURN count(b) AS c");
      assertTypeError("MATCH (n) WHERE n:A|$(null) RETURN count(n) AS c");
    }

    // Regression: #12338
    @Test
    void aNullOrMissingParameterDoesNotMatchTheWholeGraph() {
      assertTypeError("MATCH (n:$($label)) RETURN count(n) AS c", "label", null);
      final Map<String, Object> nullLabel = new HashMap<>();
      nullLabel.put("label", null);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:$($label)) DETACH DELETE n",
          nullLabel).close())).isInstanceOf(CommandExecutionException.class).hasMessageContaining("dynamic label");
      assertThatThrownBy(() -> count("MATCH (n:$($label)) RETURN count(n) AS c")).isInstanceOf(CommandParameterMissingException.class);
      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(3);
    }

    // Regression: #12338
    @Test
    void aNonStringIsATypeErrorNotALabelName() {
      assertTypeError("MATCH (n:$(1)) RETURN count(n) AS c");
      assertTypeError("MATCH (n) WHERE n:$(true) RETURN count(n) AS c");
      assertTypeError("MATCH ()-[r:$({a: 1})]->() RETURN count(r) AS c");
    }

    // Regression: #12338
    @Test
    void aListWithANullOrANonStringEntryIsATypeError() {
      assertTypeError("MATCH (n:$(['A', null])) RETURN count(n) AS c");
      assertTypeError("MATCH (n) WHERE n:$(['A', 1]) RETURN count(n) AS c");
      assertTypeError("MATCH (n:$($labels)) RETURN count(n) AS c", "labels", Arrays.asList("A", null));
    }

    // Regression: #12338
    @Test
    void validValuesStillMatch() {
      assertThat(count("MATCH (n:$('A')) RETURN count(n) AS c")).isEqualTo(2);
      assertThat(count("MATCH (n:$(['A', 'B'])) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:$($labels)) RETURN count(n) AS c", "labels", List.of("A", "B"))).isEqualTo(1);
      assertThat(count("MATCH (n) WHERE n:$('B') RETURN count(n) AS c")).isEqualTo(2);
      assertThat(count("MATCH ()-[r:$('R')]->() RETURN count(r) AS c")).isEqualTo(1);
      // an empty list is the conjunction of no label, true for every node, as $all([]) is in Neo4j
      assertThat(count("MATCH (n:$([])) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH (n) WHERE n:$([]) RETURN count(n) AS c")).isEqualTo(3);
      // A|$([]) is A OR the empty conjunction, true for every node, on the anchor scan, the hop target and the WHERE alike
      assertThat(count("MATCH (n:Nope|$([])) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH (n) WHERE n:Nope|$([]) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH (a:A)-[:R]->(b:Nope|$([])) RETURN count(b) AS c")).isEqualTo(1);
      assertThat(count("MATCH (a:A)-[*1..2]->(b:Nope|$([])) RETURN count(b) AS c")).isEqualTo(2);
      // a label nobody carries matches nothing
      assertThat(count("MATCH (n:$('Nope')) RETURN count(n) AS c")).isZero();
    }

    // Regression: #12338
    @Test
    void aNullElementStaysNullNotAnError() {
      // the element, not the dynamic label, is null: three-valued logic, no type error
      assertThat(count("OPTIONAL MATCH (n:Nope) WITH n WHERE (n:$('A')) IS NULL RETURN count(*) AS c")).isEqualTo(1);
    }

    // Regression: #12338
    @Test
    void quantifiedPathNodesCannotDropADynamicOperand() {
      // a dynamic label of a node inside a quantified path pattern is either honoured per repetition or refused, never dropped
      assertThat(count("MATCH (a:A) ((x)-[:R]->(y:!$('B'))){1,1} (z) RETURN count(*) AS c")).isZero();
    }

    // Regression: #12338
    /** A bad operand is a type error whatever the order of the operands, and wherever the operand sits in the expression. */
    @Test
    void aBadOperandIsATypeErrorWhateverTheOrder() {
      assertTypeError("MATCH (n:$([])|$(null)) RETURN count(n) AS c");
      assertTypeError("MATCH (n:$(null)|$([])) RETURN count(n) AS c");
      assertTypeError("MATCH (a:A)-[:R]->(b:$([])|$(null)) RETURN count(b) AS c");
      assertTypeError("MATCH (a:A)-[*1..2]->(b:$([])|$(null)) RETURN count(b) AS c");
      assertTypeError("MATCH (n) WHERE n:A|$(null) RETURN count(n) AS c");
      assertTypeError("MATCH (n) WHERE n:A|$any(null) RETURN count(n) AS c");
      assertTypeError("MATCH (n) WHERE n:!A&$any(null) RETURN count(n) AS c");
    }

    // Regression: #12338
    /** A variable read by a dynamic operand inside a label expression tree is scope-checked like any other. */
    @Test
    void anUndefinedVariableInADynamicOperandIsRefused() {
      for (final String query : List.of("MATCH (n:A) WHERE n:A|$any(missing) RETURN count(n) AS c",
          "MATCH (n:A) WHERE n:!$(missing) RETURN count(n) AS c", "MATCH (n:A|$any(missing)) RETURN count(n) AS c",
          "MATCH ()-[r:R&$(missing)]->() RETURN count(r) AS c"))
        assertThatThrownBy(() -> count(query)).as(query).hasMessageContaining("missing");
    }

    // Regression: #12338
    /** Issue #12329, its own repro: $any(list) matches a node with at least one of the labels, $all(list) and $(list) all of them. */
    @Test
    void anyAndAllModifiersIssue12329() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {x:1}), (:P:Q {x:2}), (:Q {x:3})").close());
      for (final String query : List.of("MATCH (n) WHERE n:$any(['P','Q']) RETURN n.x AS x ORDER BY x",
          "MATCH (n:$any(['P','Q'])) RETURN n.x AS x ORDER BY x"))
        assertThat(xs(query)).as(query).containsExactly(1L, 2L, 3L);
      for (final String query : List.of("MATCH (n) WHERE n:$all(['P','Q']) RETURN n.x AS x ORDER BY x",
          "MATCH (n:$all(['P','Q'])) RETURN n.x AS x ORDER BY x", "MATCH (n:$(['P','Q'])) RETURN n.x AS x ORDER BY x"))
        assertThat(xs(query)).as(query).containsExactly(2L);
    }

    private List<Long> xs(final String query) {
      final List<Long> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        rs.forEachRemaining(r -> out.add(r.<Number>getProperty("x").longValue()));
      }
      return out;
    }

    // Regression: #12338
    @Test
    void anyIsADisjunction() {
      assertThat(count("MATCH (n:$any(['A', 'B'])) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH (n) WHERE n:$any(['A', 'B']) RETURN count(n) AS c")).isEqualTo(3);
      assertThat(count("MATCH (n:$all(['A', 'B'])) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH ()-[r:$any(['R', 'S'])]->() RETURN count(r) AS c")).isEqualTo(2);
      // the disjunction of no label is false
      assertThat(count("MATCH (n:$any([])) RETURN count(n) AS c")).isZero();
      assertTypeError("MATCH (n:$any(null)) RETURN count(n) AS c");
    }
  }
}
