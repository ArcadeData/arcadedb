/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherVariableUsage;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link CypherVariableUsage} answers one question for both Cypher executors - is this relationship
 * variable read anywhere outside the pattern that binds it - and both use the answer to decide whether
 * to materialize edge records or walk adjacency ids instead. They have to agree, so a miss here does
 * not fail loudly: it silently changes which path a query takes, or, when a binding is dropped that
 * something did need, silently changes the ROWS.
 * <p>
 * Both failure modes have already happened. {@code RETURN *} was missed because the check read only
 * the explicit return items, and the relationship column vanished from the result (found by the TCK
 * while reviewing #5446). An inline pattern predicate was missed and the edge evaluated against an
 * unbound variable, so {@code count(*)} returned 0 where {@code count(r)} returned 1 (#5466).
 * <p>
 * Hence one case per clause shape the analysis walks, so a future clause type that forgets to look
 * inside itself fails here rather than in a query someone runs months later. Every case below was
 * checked by mutation - disabling the branch it covers makes it fail - except where noted.
 * <p>
 * Two implementation details this cannot reach from a parsed query, recorded so the next reader does
 * not mistake them for gaps: {@code RETURN *} and {@code UNWIND} are each scanned twice (once through
 * {@code clausesInOrder}, once directly), so disabling one path alone changes nothing; and the
 * statement-level {@code WHERE} scan is unreachable, because the parser attaches a MATCH's WHERE to
 * the MATCH clause and a WITH's to the WITH clause - nothing it produces ever sets
 * {@code CypherStatement.getWhereClause()}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherVariableUsageTest {
  private static final Cypher25AntlrParser PARSER = new Cypher25AntlrParser();

  @Test
  void aVariableNobodyReadsIsNotReferenced() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN b.name", "r")).isFalse();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN count(*)", "r")).isFalse();
  }

  @Test
  void returnReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN r", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN r.since", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN collect(r.since) AS years", "r")).isTrue();
  }

  /** RETURN * projects every variable in scope by name, so nothing under it is unreferenced. */
  @Test
  void returnStarReadsEverything() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN *", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH a, b, r RETURN *", "r")).isTrue();
  }

  @Test
  void withReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH r AS edge RETURN edge", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH a WHERE r.since > 2000 RETURN a", "r")).isTrue();
  }

  /** Issue #15829: a DISTINCT compares the rows its star forwards; a plain star only hands them on and keeps the adjacency walk. */
  @Test
  void withDistinctStarReadsEverythingAndAPlainWithStarNothing() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH DISTINCT * RETURN count(*)", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH DISTINCT *, 1 AS one RETURN count(*)", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH * WITH DISTINCT * RETURN count(*)", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH * RETURN count(*)", "r")).isFalse();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WITH DISTINCT a, b RETURN count(*)", "r")).isFalse();
  }

  /** Issue #15829: a CALL that imports every variable names none in its scope, so the MATCH and the ORDER BY of its body are read. */
  @Test
  void aCallImportingEverythingReadsItInTheMatchAndTheOrderByOfItsBody() {
    for (final String call : List.of("CALL (*) { ", "CALL { WITH * ")) {
      final String query = "MATCH (a)-[r:KNOWS]->(b) " + call;
      assertThat(isReferenced(query + "MATCH (x)-[r]->(y) RETURN x } RETURN x", "r")).isTrue();
      assertThat(isReferenced(query + "MATCH (x {since: r.since}) RETURN x } RETURN x", "r")).isTrue();
      assertThat(isReferenced(query + "MATCH (x) WHERE x.since = r.since RETURN x } RETURN x", "r")).isTrue();
      assertThat(isReferenced(query + "MATCH (x) RETURN x ORDER BY x.since - r.since } RETURN x", "r")).isTrue();
      assertThat(isReferenced(query + "MATCH (x) WHERE x.since = b.since RETURN x } RETURN x", "r")).isFalse();
    }
    // The body imports a only: its r is a variable of its own
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) CALL (a) { MATCH (a)-[r:LIKES]->(x) RETURN x } RETURN x", "r")).isFalse();
  }

  @Test
  void whereReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) WHERE r.since > 2000 RETURN b", "r")).isTrue();
  }

  @Test
  void orderByReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN b ORDER BY r.since", "r")).isTrue();
  }

  @Test
  void unwindReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) UNWIND [r] AS e RETURN e", "r")).isTrue();
  }

  @Test
  void setReadsItAsTargetAndAsValue() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) SET r.seen = true RETURN b", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) SET a.last = r.since RETURN b", "r")).isTrue();
  }

  @Test
  void removeReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) REMOVE r.since RETURN b", "r")).isTrue();
  }

  @Test
  void deleteReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) DELETE r", "r")).isTrue();
  }

  @Test
  void foreachReadsItInTheListAndInsideTheBody() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) FOREACH (x IN [r] | SET a.touched = true) RETURN a", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) FOREACH (x IN [1] | DELETE r) RETURN a", "r")).isTrue();
  }

  /**
   * Issue #6573: an inline property expression inside a top-level CREATE or MERGE pattern reads the
   * variable. The top-level switch had no {@code case CREATE}/{@code case MERGE} - unlike its sibling
   * {@code foreachReferencesVariable}, which already treats a nested CREATE/MERGE conservatively - so
   * it fell to {@code default} and the clause was never inspected. That anonymized the edge binding
   * whenever nothing else in the query mentioned it, so {@code CREATE (c {prop: r.x})} silently read a
   * missing binding and evaluated to null instead of the real value.
   */
  @Test
  void createReadsItInAnInlineProperty() {
    assertThat(isReferenced(
        "MATCH (a)-[r:KNOWS]->(b) CREATE (c:Note {since: r.since}) RETURN c.since", "r"))
        .isTrue();
  }

  @Test
  void mergeReadsItInAnInlineProperty() {
    assertThat(isReferenced(
        "MATCH (a)-[r:KNOWS]->(b) MERGE (c:Note {since: r.since}) RETURN c.since", "r"))
        .isTrue();
  }

  @Test
  void aCallSubqueryReadsItByImportAndInsideItsBody() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) CALL (r) { RETURN 1 AS one } RETURN one", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) CALL { WITH r RETURN r.since AS s } RETURN s", "r")).isTrue();
  }

  /** The same name bound by a second pattern is a reference: the two hops must agree on one edge. */
  @Test
  void aSecondPatternBindingTheSameNameReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) MATCH (c)-[r]->(d) RETURN c", "r")).isTrue();
  }

  /**
   * An inline pattern predicate reads the variable it constrains. Missing this dropped the edge
   * binding, so the predicate evaluated against an unbound variable and filtered out every row (#5466).
   */
  @Test
  void anInlinePatternPredicateReadsIt() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS WHERE r.since > 2000]->(b) RETURN count(*)", "r")).isTrue();
  }

  /** Word-boundary matching: a longer identifier that merely contains the name is not a reference. */
  @Test
  void aLongerIdentifierContainingTheNameIsNotAReference() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN b.relation", "r")).isFalse();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN b.r_id", "r")).isFalse();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN b.prefixr", "r")).isFalse();
  }

  /**
   * Issue #6567: a relationship read only inside a list predicate (any/all/none/single) or list
   * comprehension must keep its real binding. The word-boundary text scan this class used before
   * missed it: {@code any(item IN r0.k8 WHERE item IS NOT NULL)}'s {@code getText()} - ANTLR's default,
   * which drops all whitespace between tokens - reads {@code "any(itemINr0.k8WHEREitemISNOTNULL)"},
   * where "r0" no longer starts a word once it is glued to the "N" of "IN". Anonymizing the edge under
   * that text then made the WHERE clause's own AST-based evaluation of {@code r0.k8} read a missing
   * binding instead of the real list, turning a true predicate false and dropping every row.
   */
  @Test
  void aRelationshipReadOnlyInsideAListPredicateIsReferenced() {
    assertThat(isReferenced(
        "MATCH (a)-[r0:KNOWS]->(b) WHERE any(item IN r0.tags WHERE item IS NOT NULL) RETURN count(*)", "r0"))
        .isTrue();
    assertThat(isReferenced(
        "MATCH (a)-[r0:KNOWS]->(b) WHERE all(item IN r0.tags WHERE item IS NOT NULL) RETURN count(*)", "r0"))
        .isTrue();
    assertThat(isReferenced(
        "MATCH (a)-[r0:KNOWS]->(b) WHERE none(item IN r0.tags WHERE item IS NULL) RETURN count(*)", "r0"))
        .isTrue();
    assertThat(isReferenced(
        "MATCH (a)-[r0:KNOWS]->(b) WHERE single(item IN r0.tags WHERE item IS NOT NULL) RETURN count(*)", "r0"))
        .isTrue();
    assertThat(isReferenced(
        "MATCH (a)-[r0:KNOWS]->(b) WHERE size([item IN r0.tags WHERE item IS NOT NULL]) > 0 RETURN count(*)", "r0"))
        .isTrue();
    // Control: an edge truly absent from the predicate - not even as a loop-scoped iterator name -
    // must not be reported as referenced just because the statement contains a list predicate at all.
    assertThat(isReferenced(
        "MATCH (a)-[unused:KNOWS]->(b) WHERE any(item IN [1,2] WHERE item > 0) RETURN count(*)", "unused"))
        .isFalse();
  }

  /**
   * Issue #6567 review: a relationship read through a chained property access on a function result -
   * {@code startNode(r).name}, not the simple {@code r.name} - must also keep its real binding.
   * {@link com.arcadedb.query.opencypher.parser.CypherExpressionWalker} had no case for that node type
   * (built by {@code ChainedPropertyAccessExpression} whenever a property access
   * follows something other than a bare variable) and treated it as a leaf, so the walk never reached
   * the {@code r} inside {@code startNode(r)}.
   */
  @Test
  void aRelationshipReadThroughAChainedPropertyAccessIsReferenced() {
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN startNode(r).name AS n", "r")).isTrue();
    assertThat(isReferenced("MATCH (a)-[r:KNOWS]->(b) RETURN endNode(r).name AS n", "r")).isTrue();
  }

  /**
   * Issue #6567 review: a nested {@code EXISTS { MATCH ... } } body that re-mentions an outer edge only
   * as a relationship-pattern variable - not inside any expression - is a correlation too. {@code visit
   * (Expression)} never fires for a pattern variable, so only the walker's {@code visitPattern} callback
   * sees it; missing that case would drop the outer edge binding the same way the list-predicate gap did.
   */
  @Test
  void aNestedExistsPatternCorrelationReadsIt() {
    assertThat(isReferenced(
        "MATCH (a)-[r:KNOWS]->(b) WHERE EXISTS { MATCH (p)-[r]->(x) RETURN x } RETURN count(*)", "r"))
        .isTrue();
    // Control: the nested MATCH binds its own, differently-named relationship - the outer "r" is not
    // mentioned anywhere in the EXISTS body, so it must not be falsely reported as referenced.
    assertThat(isReferenced(
        "MATCH (a)-[r:KNOWS]->(b) WHERE EXISTS { MATCH (p)-[q:LIKES]->(x) RETURN x } RETURN count(*)", "r"))
        .isFalse();
  }

  @Test
  void expressionMatchingIsNullSafeAndBoundaryAware() {
    assertThat(CypherVariableUsage.expressionReferencesVariable((String) null, "r")).isFalse();
    assertThat(CypherVariableUsage.expressionReferencesVariable("r.since", null)).isFalse();
    assertThat(CypherVariableUsage.expressionReferencesVariable("r", "r")).isTrue();
    assertThat(CypherVariableUsage.expressionReferencesVariable("r.since + rate", "r")).isTrue();
    assertThat(CypherVariableUsage.expressionReferencesVariable("rate", "r")).isFalse();
    assertThat(CypherVariableUsage.expressionReferencesVariable("my_r", "r")).isFalse();
    assertThat(CypherVariableUsage.expressionReferencesVariable("r2", "r")).isFalse();
  }

  private static boolean isReferenced(final String query, final String variable) {
    final CypherStatement statement = PARSER.parse(query);
    return CypherVariableUsage.isEdgeVariableReferenced(statement, variable);
  }

  /**
   * Regression test for GitHub issue #6600: a {@code none(item IN r.prop WHERE ...)} list predicate
   * on a relationship variable matched by the traditional (non-optimized) MATCH plan silently
   * anonymized the relationship binding - the same root cause as #6567, fixed by making
   * {@link com.arcadedb.query.opencypher.executor.CypherVariableUsage} walk the parsed AST instead
   * of scanning {@code Expression#getText()} for the variable name as a standalone word.
   * <p>
   * The reported symptom: a {@code MATCH} with a named path and a second comma-separated pattern
   * part, filtered by {@code none()} on a relationship property, returned 0 rows; appending a
   * value-preserving {@code CASE} projection after an {@code UNWIND} made the same predicate see the
   * relationship variable again and the query returned the expected 2 rows.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class NonePredicateNamedPath extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", """
          CREATE (s {k7: true})-[:e {k3: 'm0eNd'}]->
                 (n0 {k3: 'J9qD', k1: true})-[:e]->
                 (n1 {k1: true, klist: ['a', 'b']})-
                 [:rt7 {k4: -833229964, k9: 'b', k11: [1]}]->
                 (u)-[:e]->(v {k6: 1444726425})
          """);
    }

    // Regression: #6600
    /**
     * The issue's own reproducer: the query as written and the same query with an identity
     * {@code CASE} projection appended after {@code UNWIND} must return the same rows.
     */
    @Test
    void nonePredicateOnRelationshipDoesNotDropTheMatch() {
      final String control = """
          MATCH p0 = (n1) <-[]- (n0 {k3: 'J9qD', k1: true}) <-[r0 {k3: 'm0eNd'}]- ({k7: true}),
                (n1) -[r1:rt7 {k4: -833229964, k9: 'b'}]-> () -[]-> ({k6: 1444726425})
          WHERE none(item IN r1.k11 WHERE item IS NULL)
          UNWIND coalesce(n1.klist, []) AS alias0
          RETURN n1, n0, p0, alias0 ORDER BY alias0 ASC LIMIT 14
          """;
      final String identityProjection = """
          MATCH p0 = (n1) <-[]- (n0 {k3: 'J9qD', k1: true}) <-[r0 {k3: 'm0eNd'}]- ({k7: true}),
                (n1) -[r1:rt7 {k4: -833229964, k9: 'b'}]-> () -[]-> ({k6: 1444726425})
          WHERE none(item IN r1.k11 WHERE item IS NULL)
          UNWIND coalesce(n1.klist, []) AS alias0
          WITH CASE WHEN n1 IS NULL THEN null ELSE n1 END AS n1,
               CASE WHEN n0 IS NULL THEN null ELSE n0 END AS n0,
               CASE WHEN r0 IS NULL THEN null ELSE r0 END AS r0,
               CASE WHEN r1 IS NULL THEN null ELSE r1 END AS r1,
               CASE WHEN p0 IS NULL THEN null ELSE p0 END AS p0,
               CASE WHEN alias0 IS NULL THEN null ELSE alias0 END AS alias0
          RETURN n1, n0, p0, alias0 ORDER BY alias0 ASC LIMIT 14
          """;

      final List<Object> controlAliases = alias0Values(control);
      final List<Object> projectionAliases = alias0Values(identityProjection);

      assertThat(controlAliases).containsExactly("a", "b");
      assertThat(projectionAliases).containsExactly("a", "b");
      assertThat(controlAliases).isEqualTo(projectionAliases);
    }

    // Regression: #6600
    /** Same defect, minimized: a bare {@code none()} predicate on a relationship property alone. */
    @Test
    void nonePredicateAloneDoesNotDropTheMatch() {
      try (final ResultSet rs = database.query("opencypher", """
          MATCH (n1) -[r1:rt7 {k4: -833229964, k9: 'b'}]-> ()
          WHERE none(item IN r1.k11 WHERE item IS NULL)
          RETURN count(*) AS c
          """)) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
    }

    private List<Object> alias0Values(final String query) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty("alias0"));
        }
      }
      return values;
    }
  }

  /**
   * Regression test for GitHub issue #6599: a {@code none(item IN r.prop WHERE ...)} list predicate
   * on a relationship variable inside a {@code MATCH REPEATABLE ELEMENT BINDINGS} clause nested in a
   * {@code CALL (...) {...}} subquery silently anonymized the relationship binding - the same root
   * cause as #6567 and #6600, fixed by making
   * {@link com.arcadedb.query.opencypher.executor.CypherVariableUsage} walk the parsed AST instead of
   * scanning {@code Expression#getText()} for the variable name as a standalone word.
   * <p>
   * The reported symptom: the query as written returned {@code __v = false} because the subquery's
   * {@code count(*)} came back 0; appending value-preserving {@code CASE} projections for the
   * subquery's own bound variables made the same predicate see the relationship variable again and
   * the query returned the expected {@code __v = true}.
   * <p>
   * The reported query used {@code MATCH REPEATABLE ELEMENT BINDINGS}, which the engine silently ran with relationship
   * isomorphism. Since #9940 that match mode is refused instead, so the clause here spells the mode it actually ran with,
   * {@code DIFFERENT RELATIONSHIPS}; the defect under test is about the variable usage, not the match mode.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class NonePredicateRepeatableBindings extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (a:Outer {k2: true})-[:rt0 {k4: -1230316915, id: 26}]->(b:Outer {k2: false})");
      database.command("opencypher", """
          CREATE (c:l11 {k3: 856175783})<-[f:rt0 {k7: 2081692630, k10: [1386720338, 1309075339]}]-
                 (d:Inner {k7: -1751297746})-
                 [g:rt1 {k3: -1101784399, k7: 1596251831, k10: [1]}]->(h:l7)
          """);
    }

    // Regression: #6599
    /**
     * The issue's own reproducer: the query as written and the same query with identity {@code CASE}
     * projections for the subquery's bound variables must return the same value.
     */
    @Test
    void nonePredicateInsideCallSubqueryDoesNotDropTheMatch() {
      final String control = """
          MATCH (n0:Outer {k2: true})-[:rt0 {k4: -1230316915, id: 26}]->(:Outer {k2: false})
          WHERE (n0.k2 = false OR n0.k2 = true)
          CALL (n0) {
            MATCH DIFFERENT RELATIONSHIPS
              p1 = (:l11|l10) <-[r0 {k7: 2081692630, k10: [1386720338, 1309075339]}]-
                   ({k7: -1751297746}) -[r1:rt1 {k3: -1101784399, k7: 1596251831}]-> (:l7)
            WHERE none(item IN r1.k10 WHERE item IS NULL)
            RETURN count(*) AS __expr_count
          }
          RETURN __expr_count > 0 AS __v
          """;
      final String identityProjection = """
          MATCH (n0:Outer {k2: true})-[:rt0 {k4: -1230316915, id: 26}]->(:Outer {k2: false})
          WHERE (n0.k2 = false OR n0.k2 = true)
          CALL (n0) {
            MATCH DIFFERENT RELATIONSHIPS
              p1 = (:l11|l10) <-[r0 {k7: 2081692630, k10: [1386720338, 1309075339]}]-
                   ({k7: -1751297746}) -[r1:rt1 {k3: -1101784399, k7: 1596251831}]-> (:l7)
            WHERE none(item IN r1.k10 WHERE item IS NULL)
            WITH CASE WHEN n0 IS NULL THEN null ELSE n0 END AS n0,
                 CASE WHEN r0 IS NULL THEN null ELSE r0 END AS r0,
                 CASE WHEN r1 IS NULL THEN null ELSE r1 END AS r1,
                 CASE WHEN p1 IS NULL THEN null ELSE p1 END AS p1
            RETURN count(*) AS __expr_count
          }
          RETURN __expr_count > 0 AS __v
          """;

      final boolean controlValue = singleBoolean(control);
      final boolean projectionValue = singleBoolean(identityProjection);

      assertThat(controlValue).isTrue();
      assertThat(projectionValue).isTrue();
      assertThat(controlValue).isEqualTo(projectionValue);
    }

    // Regression: #6599
    /** Same defect, minimized: a bare {@code none()} predicate on a relationship property alone. */
    @Test
    void nonePredicateAloneDoesNotDropTheMatch() {
      try (final ResultSet rs = database.query("opencypher", """
          MATCH (:Inner) -[r1:rt1 {k3: -1101784399, k7: 1596251831}]-> (:l7)
          WHERE none(item IN r1.k10 WHERE item IS NULL)
          RETURN count(*) AS c
          """)) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
    }

    private boolean singleBoolean(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().<Boolean>getProperty("__v");
      }
    }
  }
}
