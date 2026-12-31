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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Variable scope across clauses: stale projections, REMOVE scope, positional variable kinds and pattern comprehension scope.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or the comment above it carries.
 */
class CypherVariableScopeTest {
  /**
   * Issue #5671, part 2: variable-kind checks (the function-argument-type phase - {@code type(m)} needs a
   * relationship, {@code labels(m)} needs a node, and so on) used to be built as one end-state map for the
   * whole statement, applied to every expression in it wherever that expression sits. A name a later
   * {@code WITH} re-binds to something kindless (or to a different kind) lost its kind - or its wrongness -
   * for every clause <i>before</i> that {@code WITH} too, so a check that should have fired against the
   * clause as written silently didn't.
   * <p>
   * {@code MATCH (m:P) WHERE type(m) = 'KNOWS' WITH 1 AS m RETURN m}: {@code type(m)} is written against a
   * {@code MATCH}-bound node, which is always a type error - {@code type()} needs a relationship - regardless
   * of what a later clause does with the name {@code m}. The old end-state map disagreed: by the time it was
   * built, {@code m} was whatever the last clause left it as ({@code WITH 1 AS m} makes it a SCALAR), so the
   * check read the wrong kind and never fired.
   * <p>
   * Now {@link com.arcadedb.query.opencypher.parser.CypherExpressionWalker} advances the variable-kind scope
   * clause by clause as it walks (issue #5671's {@code Visitor#forClauseEntry}), so a clause's own expressions
   * are checked against the scope as of that clause, not the statement's end state - both at the top level and
   * inside a {@code CALL { ... }} body, the shape the issue's own example uses.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue5671PositionalVariableKinds {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testissue5671positional").create();
      database.getSchema().createVertexType("P");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void typeOnANodeBeforeARebindingWithIsStillRejectedAtTopLevel() {
      // m is a node from MATCH; type() requires a relationship. The later "WITH 1 AS m" must not retroactively
      // excuse the type() call written against the node.
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (m:P) WHERE type(m) = 'KNOWS' WITH 1 AS m RETURN m"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("type() requires a relationship argument, got node");
    }

    @Test
    void typeOnANodeBeforeARebindingWithIsStillRejectedInsideACallSubqueryBody() {
      // The issue's own example, executed: CALL { ... } bodies are validated positionally too, not just the
      // top-level statement.
      assertThatThrownBy(() -> database.query("opencypher",
          "CALL { MATCH (m:P) WHERE type(m) = 'KNOWS' WITH 1 AS m RETURN m } RETURN m"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("type() requires a relationship argument, got node");
    }

    @Test
    void typeOnANodeIsRejectedEvenWithNoTrailingWithAtAll() {
      // Sanity check the pre-existing behavior (no WITH involved) is unaffected by the positional rework.
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (m:P) WHERE type(m) = 'KNOWS' RETURN m"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("type() requires a relationship argument, got node");
    }

    @Test
    void typeOnARelationshipCarriedThroughAWithIsStillAccepted() {
      // Sanity check the other direction: a kind that a WITH legitimately carries forward unchanged must not
      // start being rejected by the positional rework.
      database.getSchema().createEdgeType("KNOWS");
      try (ResultSet ignored = database.query("opencypher",
          "MATCH ()-[m:KNOWS]->() WITH m AS m RETURN type(m)")) {
        // Statement must parse and plan without a semantic error; an empty database yields zero rows, which is fine.
        assertThatCode(ignored::hasNext).doesNotThrowAnyException();
      }
    }

    @Test
    void typeOnANodeAfterAWithThatKeepsItANodeIsStillRejected() {
      // The check must still fire when the WITH does NOT change the kind - only a kind CHANGE/loss should shift
      // when the check does or doesn't fire.
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (m:P) WITH m AS m WHERE type(m) = 'KNOWS' RETURN m"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("type() requires a relationship argument, got node");
    }

    /**
     * Found in code review of this issue's own fix: seeding a nested body's incremental walk from the body's
     * {@code buildVarTypes} <i>end state</i> (rather than from the truly-inherited outer scope) relocates the
     * exact contamination bug this issue is about to the body boundary instead of removing it. If the body's
     * first clause is a pass-through {@code WITH} of a name the outer query bound to one kind, and the SAME
     * name is later reassigned to a different kind further down in the body, the end-state-seeded walk would
     * read the reassigned kind for the {@code WITH}'s own pass-through - even though the true kind entering the
     * body, at that point, is still the one inherited from outside.
     */
    @Test
    void aNameReassignedLaterInABodyDoesNotContaminateAnEarlierPassThroughWithOfTheSameName() {
      database.getSchema().createEdgeType("KNOWS");
      // r is a relationship from the outer MATCH. Inside the body, the importing "WITH r" passes it through
      // unchanged and type(r) is checked right there - still genuinely a relationship at that point. Only later,
      // and only after an intervening WITH that does NOT carry r forward (dropping it from scope), does a fresh
      // MATCH reuse the name "r" for a node - a completely disconnected rebinding that must not reach backwards
      // and change what "r" meant at the WITH written above it. The body exports it as "p": a CALL subquery cannot return a
      // name the outer scope already binds (issue #11689).
      try (ResultSet ignored = database.query("opencypher",
          "MATCH ()-[r:KNOWS]->() "
              + "CALL { WITH r WHERE type(r) = 'KNOWS' WITH 1 AS x MATCH (r:P) RETURN r AS p, x } "
              + "RETURN r, p")) {
        assertThatCode(ignored::hasNext).doesNotThrowAnyException();
      }
    }

    /**
     * The query from the code-review comment that first raised this concern, kept as a named anchor. The column the body
     * returns is renamed, as a CALL subquery cannot return a name the outer scope already binds (issue #11689).
     */
    @Test
    void reviewCommentReproDoesNotFalselyReject() {
      database.getSchema().createEdgeType("KNOWS");
      try (ResultSet ignored = database.query("opencypher",
          "MATCH ()-[r:KNOWS]->() CALL { WITH r WHERE type(r) = 'KNOWS' WITH 1 AS r RETURN r AS s } RETURN r, s")) {
        assertThatCode(ignored::hasNext).doesNotThrowAnyException();
      }
    }

    /**
     * Found in code review: {@code UNWIND}'s own list expression (and, by the same reasoning, a procedure
     * {@code CALL}'s own arguments) is evaluated <i>before</i> the clause's binding takes effect, the same as a
     * {@code WITH}'s projection items - so it must be checked against the scope from before this clause, not the
     * one {@code forClauseEntry} advanced to. {@code m} is a node here; {@code UNWIND [...] AS m} reuses the name,
     * but {@code type(m)} inside the list is still the node from the {@code MATCH}, not yet rebound.
     */
    @Test
    void unwindListExpressionIsCheckedAgainstTheScopeBeforeItsOwnVariableIsRebound() {
      // the re-declaration of m is itself refused since #13889 ("Variable `m` already declared", as in Neo4j): either refusal
      // is the statement's, what may not happen is that type() reads m as the UNWIND element
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (m:P) UNWIND [type(m)] AS m RETURN m"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageMatching("(?s).*(type\\(\\) requires a relationship argument, got node|VariableAlreadyBound: Variable 'm').*");
    }

    /** Sanity check the other direction: an UNWIND that does not reuse an outer name is unaffected. */
    @Test
    void unwindListExpressionReferencingAnUnrelatedNodeIsUnaffected() {
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (m:P) UNWIND [type(m)] AS u RETURN u"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("type() requires a relationship argument, got node");
    }

    /**
     * Found in a second code-review round: {@code FOREACH}'s inner clauses were walked flat, all against the
     * single scope {@code FOREACH} itself declared, so a later inner clause could not see what an earlier inner
     * clause in the SAME body had just bound - unlike every other clause list, where {@link #forClauseEntry}
     * advances the scope from one clause to the next. An inner {@code CREATE} followed by an inner {@code SET}
     * reading what it just created is the concrete case: {@code n} is a node the moment the {@code CREATE} runs,
     * and {@code type()} must still reject it inside the very next inner clause.
     */
    @Test
    void foreachInnerClauseSeesWhatAnEarlierInnerClauseInTheSameBodyJustDeclared() {
      assertThatThrownBy(() -> database.query("opencypher", "FOREACH (i IN [1] | CREATE (n:P) SET n.kind = type(n))"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("type() requires a relationship argument, got node");
    }
  }

  /**
   * Regression tests for issue #8104: {@code VariableScopeValidator.validateVariableScope} skipped
   * {@code REMOVE} entirely, so a {@code REMOVE} naming a variable a preceding {@code WITH} had dropped -
   * or one that no clause ever bound - was accepted, removed nothing, and reported success instead of
   * raising {@code UndefinedVariable} the way Neo4j does.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue8104RemoveScope extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:Function {Name:'Zeta'})");
    }

    /** The reporter's first query: `f` is dropped by the projecting WITH, then referenced by REMOVE. */
    @Test
    void removePropertyOnDroppedVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher",
          "MATCH (f:Function) WITH f.Name AS BusinessFunction REMOVE f.Name RETURN BusinessFunction").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /** The reporter's second query: `ghost` was never bound by anything. */
    @Test
    void removePropertyOnNeverBoundVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher",
          "MATCH (f:Function) REMOVE ghost.Name RETURN f.Name AS BusinessFunction").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'ghost'");
    }

    /** Same shape as the label-removal form: REMOVE n:Label on a dropped variable. */
    @Test
    void removeLabelOnDroppedVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher",
          "MATCH (f:Function) WITH f.Name AS BusinessFunction REMOVE f:Function RETURN BusinessFunction").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'f'");
    }

    /**
     * The dynamic-key form (REMOVE n[keyExpr]): the target variable `f` is in scope, but the key expression itself
     * references one that is not - the walk validateRemoveClauseScope gives item.getKeyExpression() (issue #8104).
     */
    @Test
    void removeDynamicPropertyKeyReferencingUnboundVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (f:Function) REMOVE f[missing]").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'missing'");
    }

    /**
     * The Cypher 25 dynamic-label form (REMOVE n:$(expr)): same shape, but for item.getLabelExpressions() instead of
     * the key expression.
     */
    @Test
    void removeDynamicLabelExpressionReferencingUnboundVariableThrows() {
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (f:Function) REMOVE f:$(missing)").close())
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'missing'");
    }

    /** Control: REMOVE on a variable that is genuinely in scope still works and takes effect. */
    @Test
    void removePropertyOnInScopeVariableSucceeds() {
      database.command("opencypher", "MATCH (f:Function) REMOVE f.Name").close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (f:Function) RETURN f.Name AS name")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("name")).isNull();
        assertThat(rs.hasNext()).isFalse();
      }
    }
  }

  /**
   * Issue #11005: a value projected from a property before a later clause writes that property must be the value the
   * property had when the projection ran, for every row, whatever the pull batch size.
   * <p>
   * Issue #11004: an empty FOREACH inside a {@code CALL (n) {..} IN TRANSACTIONS} must not change what the outer row reads
   * from a node written earlier in the same query.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue11004And11005StaleProjection extends TestHelper {
    private static final String EAGER = "EAGER";

    @Test
    void projectionBeforeRemoveOfTheSameKeyKeepsTheValueForEveryRow() {
      final List<Object> snapshots = column("""
          CALL {
            CREATE (n:N {k: 42})
            UNWIND range(1, 101) AS duplicate
            RETURN n
          }
          WITH *, n.k AS snapshot
          REMOVE n.k
          RETURN snapshot""", "snapshot");
      assertThat(snapshots).hasSize(101).containsOnly(42L);
    }

    @Test
    void projectionBeforeRemoveWithRedundantWithStarIsUnchanged() {
      final List<Object> snapshots = column("""
          CALL {
            CREATE (n:N {k: 42})
            WITH *
            UNWIND range(1, 101) AS duplicate
            WITH *
            WITH *
            RETURN n
          }
          WITH *
          WITH *, n.k AS snapshot
          WITH *
          REMOVE n.k
          WITH *
          RETURN snapshot""", "snapshot");
      assertThat(snapshots).hasSize(101).containsOnly(42L);
    }

    @Test
    void projectionBeforeSetOfTheSameKeyOnARepeatedNodeKeepsTheValueForEveryRow() {
      database.command("opencypher", "CREATE (:M {k: 1})");
      final List<Object> snapshots = column("""
          MATCH (n:M)
          UNWIND range(1, 250) AS i
          WITH n, n.k AS before
          SET n.k = n.k + 1
          RETURN before""", "before");
      assertThat(snapshots).hasSize(250).containsOnly(1L);
      assertThat(column("MATCH (n:M) RETURN n.k AS k", "k")).containsExactly(251L);
    }

    @Test
    void emptyForeachInsideCallInTransactionsDoesNotStaleTheOuterRow() {
      database.command("opencypher", "CREATE ({k: 0})");
      final List<Object> current = column("""
          MATCH (n)
          SET n.k = 42
          CALL (n) {
            FOREACH (x IN [] | CREATE (:Never))
            RETURN 1 AS seen
          }
          IN TRANSACTIONS OF 1 ROWS
          RETURN n.k AS current""", "current");
      assertThat(current).containsExactly(42L);
      assertThat(column("MATCH (n) RETURN n.k AS stored", "stored")).containsExactly(42L);
      assertThat(column("MATCH (n:Never) RETURN count(n) AS c", "c")).containsExactly(0L);
    }

    @Test
    void callInTransactionsWithoutForeachReadsTheWrittenValue() {
      database.command("opencypher", "CREATE ({k: 0})");
      final List<Object> current = column("""
          MATCH (n)
          SET n.k = 42
          CALL (n) {
            RETURN 1 AS seen
          }
          IN TRANSACTIONS OF 1 ROWS
          RETURN n.k AS current""", "current");
      assertThat(current).containsExactly(42L);
    }

    @Test
    void projectionBeforeSetThroughAnotherVariableKeepsTheValueForEveryRow() {
      final List<Object> snapshots = column("""
          CREATE (b:B {k: 1})
          WITH b
          UNWIND range(1, 150) AS i
          CREATE (a:A {i: i})-[:R]->(b)
          WITH a, b AS target, b.k AS snapshot
          SET target.k = target.k + 1
          RETURN snapshot""", "snapshot");
      assertThat(snapshots).hasSize(150).containsOnly(1L);
      assertThat(column("MATCH (b:B) RETURN b.k AS k", "k")).containsExactly(151L);
    }

    @Test
    void projectionBeforeForeachSetKeepsTheValueForEveryRow() {
      final List<Object> snapshots = column("""
          CREATE (n:F {k: 7})
          WITH n
          UNWIND range(1, 120) AS i
          WITH n, n.k AS snapshot
          FOREACH (ignored IN [1] | SET n.k = null)
          RETURN snapshot""", "snapshot");
      assertThat(snapshots).hasSize(120).containsOnly(7L);
    }

    @Test
    void projectionBeforeAWritingSubqueryKeepsTheValueForEveryRow() {
      final List<Object> snapshots = column("""
          CREATE (n:S {k: 3})
          WITH n
          UNWIND range(1, 120) AS i
          WITH n, n.k AS snapshot
          CALL (n) { SET n.k = 0 }
          RETURN snapshot""", "snapshot");
      assertThat(snapshots).hasSize(120).containsOnly(3L);
    }

    @Test
    void projectionBeforeMergeOnMatchSetKeepsTheValueForEveryRow() {
      final List<Object> snapshots = column("""
          CREATE (g:G {id: 1, k: 5})
          WITH g
          UNWIND range(1, 120) AS i
          WITH g, g.k AS snapshot
          MERGE (m:G {id: 1}) ON MATCH SET m.k = 0
          RETURN snapshot""", "snapshot");
      assertThat(snapshots).hasSize(120).containsOnly(5L);
    }

    @Test
    void createNamingAMergedNodeDoesNotMakeItOnePerRow() {
      database.command("opencypher", "UNWIND range(1, 150) AS i CREATE (:X {i: i})");
      database.command("opencypher", "CREATE (:Q {id: 1, k: 0})");
      column("MATCH (x:X) MERGE (m:Q {id: 1}) CREATE (m)-[:R]->(:Z {v: m.k}) SET m.k = m.k + 1", "m");
      assertThat(column("MATCH (z:Z) RETURN z.v AS v", "v")).hasSize(150).containsOnly(0L);
      assertThat(column("MATCH (m:Q) RETURN m.k AS k", "k")).containsExactly(150L);
      // the merged node is the same on every row, so the SET waits for the CREATE of every row to read m.k first
      final String plan = explain("MATCH (x:X) MERGE (m:Q {id: 1}) CREATE (m)-[:R]->(:Z {v: m.k}) SET m.k = m.k + 1");
      assertThat(plan.substring(plan.indexOf("+ CREATE"))).contains(EAGER);
    }

    @Test
    void barrierIsPlannedWhereTheProjectionCanSeeAnotherRowsWrite() {
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, b.k AS s SET b.k = 0 RETURN s")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, b.k AS s REMOVE b.k RETURN s")).contains(EAGER);
      assertThat(explain("MATCH (n:P) UNWIND [1, 2] AS i WITH n, n.k AS s SET n.k = 0 RETURN s")).contains(EAGER);
      assertThat(explain("MATCH (n:P), (m:P) WITH n, m, m.k AS s SET n.k = 0 RETURN s")).contains(EAGER);
      assertThat(explain("MATCH (n:P) WITH n, n.k AS s, n AS m SET m.k = 0 RETURN s")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, b.k AS s SET b += $props RETURN s")).contains(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, properties(b) AS p SET b.k = 0 RETURN p")).contains(EAGER);
    }

    @Test
    void barrierIsPlannedForEveryKindOfWrite() {
      // a MERGE action, and a write procedure, which can write any key
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, b.k AS s MERGE (m:Q {id: 1}) ON CREATE SET m.k = s RETURN s")).contains(EAGER);
      assertThat(explain("UNWIND range(1, 2) AS i CREATE (n:P {k: i}) WITH n, n.k AS s CALL merge.node(['Q'], {k: s}) YIELD node RETURN s"))
          .contains(EAGER);
      assertThat(explain("UNWIND range(1, 2) AS i CREATE (n:P {k: i}) WITH n CALL merge.node(['Q'], {k: 1}) YIELD node RETURN n"))
          .doesNotContain(EAGER);
      // the plan the optimizer builds: no WITH, the read is the right-hand side of an earlier SET
      assertThat(explain("MATCH (a)-[:R]->(b) SET a.x = b.k SET b.k = 0")).contains(EAGER);
      assertThat(explain("MATCH (n:P) SET n.x = n.k SET n.k = 0")).doesNotContain(EAGER);
      // a subquery that returns can hand on the same row several times
      assertThat(explain("MATCH (n:P) CALL (n) { RETURN 1 AS x UNION RETURN 2 AS x } WITH n, n.k AS s SET n.k = 0 RETURN s"))
          .contains(EAGER);
    }

    @Test
    void projectionThroughAVariableBoundOncePerRowKeepsStreaming() {
      assertThat(explain("MATCH (n:P) WITH n, n.k AS old SET n.k = old + 1 RETURN old")).doesNotContain(EAGER);
      assertThat(explain("MATCH (n:P) WITH n, n.k AS old REMOVE n.k RETURN old")).doesNotContain(EAGER);
      assertThat(explain("MATCH (n:P) WITH n WHERE n.k > 1 SET n.k = 0")).doesNotContain(EAGER);
      assertThat(explain("UNWIND range(1, 10) AS i CREATE (n:P {k: i}) WITH n, n.k AS s SET n.k = s * 2")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, count(*) AS c, b.k AS k SET b.k = k + c")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, b.k AS s SET b.other = s RETURN s")).doesNotContain(EAGER);
      assertThat(explain("MATCH (a)-[:R]->(b) WITH b, b.k AS s SET b += {other: s} RETURN s")).doesNotContain(EAGER);
    }

    @Test
    void readsOfRowsThatCannotHoldARecordKeepStreaming() {
      assertThat(explain("UNWIND [{id: 1, v: 2}] AS row WITH row, row.id AS id MATCH (n:P {id: id}) SET n += row")).doesNotContain(EAGER);
      // a MATCH's own pattern and WHERE choose the rows, they project nothing into them
      assertThat(explain("UNWIND $rows AS row MATCH (n:P {id: row.id}) SET n += row")).doesNotContain(EAGER);
      // ... but a write that names a key the filter reads waits for the MATCH of every row (issue #11173)
      assertThat(explain("MATCH (a)-[:R]->(b) WHERE b.k = 1 SET b.k = 2")).contains(EAGER);
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }

    private List<Object> column(final String query, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          final Object value = row.getProperty(column);
          values.add(value instanceof Number number ? (Object) number.longValue() : value);
        }
      }
      return values;
    }
  }

  // Regression: #14824
  /**
   * A node variable that one CREATE or MERGE path names twice, the second time with labels or properties, is refused as Neo4j
   * refuses it ("The variable is already declared in this context"). It used to be accepted and the second labels and properties
   * were dropped; the MERGE form created one more node on every run. A bare repeat is a self-loop and stays legal.
   */
  @Nested
  class SamePathRebind extends TestHelper {
    @Test
    void aRepeatWithLabelsOrPropertiesInOneCreatePathIsRefused() {
      assertRefused("CREATE (n:A {v: 1})-[:T]->(n:B {w: 2}) RETURN labels(n) AS l");
      assertRefused("CREATE (n)-[:T]->(n {v: 1}) RETURN n.v AS v");
      assertRefused("CREATE (n)-[:T]->(n:A)");
      assertRefused("CREATE (n:A)-[:T1]->(m)-[:T2]->(n:B)");
      assertRefused("CREATE (n)-[:T]->(n {})");
      assertRefused("CREATE (n:$('A'))-[:T]->(n:$('B'))");
      assertRefused("CREATE p = (n:A)-[:T]->(n:B) RETURN p");
      assertThat(nodeCount()).isZero();
    }

    @Test
    void aRepeatWithLabelsOrPropertiesInOneMergePathIsRefused() {
      assertRefused("MERGE (a:X)-[:R]->(a:Y) RETURN labels(a) AS l");
      assertRefused("MERGE (n)-[:T]->(n {v: 1}) RETURN n.v AS v");
      assertRefused("MERGE (n)-[:T]->(n {})");
      assertRefused("MERGE (n:A)-[:T1]->(m)-[:T2]->(n:B)");
      assertRefused("MATCH (m) MERGE (n:A)-[:T]->(m)-[:T]->(n:B)");
      assertThat(nodeCount()).isZero();
    }

    /** The repeat is refused wherever a CREATE or MERGE is written: in a {@code CALL { }} body and in a {@code FOREACH} body too. */
    @Test
    void aRepeatWithLabelsOrPropertiesIsRefusedInSubqueryAndForeachBodies() {
      assertRefused("CALL { CREATE (n:A)-[:T]->(n:B) }");
      assertRefused("CALL { MERGE (n)-[:T]->(n {v: 1}) }");
      assertRefused("FOREACH (i IN [1] | CREATE (n:A)-[:T]->(n:B))");
      assertRefused("FOREACH (i IN [1] | MERGE (n:A)-[:T]->(n {v: i}))");
      assertRefused("FOREACH (i IN [1] | FOREACH (j IN [1] | CREATE (n)-[:T]->(n:$('B'))))");
      assertRefused("CALL { FOREACH (i IN [1] | CREATE (n)-[:T]->(n {})) }");
      assertThat(nodeCount()).isZero();
    }

    /**
     * A variable bound by an earlier clause is redefined the same way by a {@code $(expr)} label, and in a MERGE by an explicit
     * {@code {}}: both were accepted and the label or map dropped, while static labels and properties were refused already.
     */
    @Test
    void anEarlierBoundNodeRedefinedWithDynamicLabelsOrAnEmptyMapIsRefused() {
      database.command("opencypher", "CREATE (:P)").close();
      assertRefused("MATCH (n:P) CREATE (n:$('X'))-[:T]->()");
      assertRefused("MATCH (n:P) MERGE (n:$('X'))-[:T]->()");
      assertRefused("MATCH (n:P) MERGE (n {})-[:T]->()");
      assertThat(nodeCount()).isEqualTo(1);
      // Referring to the bound node, without redefining it, stays the way to attach to it
      database.command("opencypher", "MATCH (n:P) MERGE (n)-[:T]->(:Q)").close();
      assertThat(nodeCount()).isEqualTo(2);
    }

    /** A bare repeat in a FOREACH body is a self-loop there too. */
    @Test
    void aBareRepeatInAForeachBodyIsASelfLoop() {
      database.command("opencypher", "FOREACH (i IN [1, 2] | CREATE (n:F {i: i})-[:T]->(n))").close();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:F)-[:T]->(n) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(2);
      }
    }

    /** The cross-pattern form was refused already (TCK Create1 [15]); it stays refused. */
    @Test
    void theCommaFormStaysRefused() {
      assertRefused("CREATE (n:Foo)-[:T1]->(), (n:Bar)-[:T2]->()");
    }

    /** A bare repeat is the same node again: a self-loop, in CREATE and in MERGE, with the labels on the first occurrence. */
    @Test
    void aBareRepeatIsASelfLoop() {
      try (final ResultSet rs = database.command("opencypher", "CREATE (n:A {v: 1})-[:T]->(n) RETURN labels(n) AS l, n.v AS v")) {
        final Result row = rs.next();
        assertThat(row.<List<String>>getProperty("l")).containsExactly("A");
        assertThat(row.<Number>getProperty("v").intValue()).isEqualTo(1);
      }
      database.command("opencypher", "CREATE (n:B)-[:T1]->(m)-[:T2]->(n)").close();
      database.command("opencypher", "MERGE (n:C {v: 2})-[:T]->(n)").close();
      database.command("opencypher", "MERGE (n:C {v: 2})-[:T]->(n)").close();
      assertThat(nodeCount()).isEqualTo(4);
      try (final ResultSet rs = database.query("opencypher", "MATCH (n)-[:T]->(n) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(2);
      }
    }

    private void assertRefused(final String statement) {
      assertThatThrownBy(() -> database.command("opencypher", statement).close()).as(statement)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableAlreadyBound");
    }

    private long nodeCount() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  // Regression: #13889
  /**
   * An {@code UNWIND ... AS x}, a {@code CALL ... YIELD x} and a {@code MATCH x = ...} path variable re-declared a name an earlier
   * clause had bound, and the new binding silently replaced the old one on every row. Neo4j: "Variable `x` already declared".
   */
  @Nested
  class ClauseRedeclaration extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, i: 5})-[:R {w: 1}]->(:A {id: 2}), (:B {id: 3})"));
    }

    @Test
    void anUnwindVariableCannotRedeclareABoundName() {
      alreadyDeclared("UNWIND [1, 2] AS x UNWIND [10, 20] AS x RETURN x");
      alreadyDeclared("MATCH (x:A) UNWIND [2] AS x RETURN x");
      alreadyDeclared("MATCH (a:A)-[r:R]->(b:A) UNWIND [1] AS r RETURN r");
      alreadyDeclared("MATCH p = (a:A) UNWIND [1] AS p RETURN p");
      alreadyDeclared("UNWIND [1] AS x WITH x UNWIND [2] AS x RETURN x");
      alreadyDeclared("MATCH (a:A) CALL { WITH a UNWIND [1] AS a RETURN a AS z } RETURN z");
    }

    @Test
    void aYieldedColumnCannotRedeclareABoundName() {
      alreadyDeclared("UNWIND [1] AS label CALL db.labels() YIELD label RETURN label");
      alreadyDeclared("UNWIND [1] AS x CALL db.labels() YIELD label AS x RETURN x");
    }

    @Test
    void aPathVariableCannotRedeclareABoundName() {
      alreadyDeclared("MATCH p = (a:A) MATCH p = (b:B) RETURN p");
      alreadyDeclared("UNWIND [1, 2] AS x MATCH x = (:A) RETURN count(*) AS c");
    }

    @Test
    void aNameDeclaredOnceOrFreedByAWithIsStillAccepted() {
      assertThat(longs("UNWIND [1, 2] AS x UNWIND [10, 20] AS y RETURN x + y AS v ORDER BY v")).containsExactly(11L, 12L, 21L, 22L);
      assertThat(longs("UNWIND [1] AS x WITH x AS y UNWIND [2] AS x RETURN x + y AS v")).containsExactly(3L);
      // a CALL { } body that does not import a name may declare it afresh
      assertThat(longs("MATCH (a:A) CALL { UNWIND [1] AS a RETURN a AS z } RETURN z AS v")).containsExactly(1L, 1L);
      assertThat(longs("MATCH p = (a:A) WITH count(p) AS k MATCH p = (b:B) RETURN k + length(p) AS v")).containsExactly(2L);
      // a MATCH of a bound node is a join, not a re-declaration
      assertThat(longs("MATCH (n:A) MATCH (n)-[:R]->() RETURN n.id AS v")).containsExactly(1L);
    }

    private void alreadyDeclared(final String query) {
      assertThatThrownBy(() -> longs(query)).isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared");
    }

    private List<Long> longs(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.stream().map(row -> row.<Number>getProperty("v").longValue()).toList();
      }
    }
  }

  // Regression: #14161
  /**
   * Regression tests for issue #14161: a {@code CREATE} or {@code MERGE} pattern that declares again a variable which is already
   * bound was accepted, and wrote a new node, relationship or path under the old name, when the variable came from {@code WITH *},
   * from a relationship or a path variable, from the {@code RETURN} of a {@code CALL { }} subquery, from a procedure
   * {@code YIELD}, or from the import list of a {@code CALL (x) { }} subquery. Neo4j refuses all of them
   * ({@code Variable ... already declared}). A bound node that is only the endpoint of a relationship stays valid.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class CreateMergeRedeclaration extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:K]->(:P {id: 2})").close());
    }

    @Test
    void aNodeCarriedByWithStarCannotBeDeclaredAgain() {
      assertRefused("MATCH (a:P {id: 1}) WITH * CREATE (a:Q) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) WITH * MERGE (a:Q) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) WITH * MERGE (a) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) WITH * WHERE a.id = 1 CREATE (a:Q) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) WITH * ORDER BY a.id CREATE (a:Q) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) WITH * LIMIT 1 CREATE (a:Q) RETURN count(*) AS c");
      // the variable of an UNWIND over literals is a value that is no graph element (#14193): refused as that kind conflict
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "UNWIND [1] AS x WITH * CREATE (x:Q) RETURN count(*) AS c").close()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");
      assertRefused("UNWIND $list AS x WITH * CREATE (x:Q) RETURN count(*) AS c");
    }

    @Test
    void aBoundRelationshipVariableCannotBeDeclaredAgain() {
      assertRefused("MATCH (a)-[r:K]->(b) CREATE (x)-[r:S]->(y) RETURN count(*) AS c");
      assertRefused("MATCH (a)-[r:K]->(b) MERGE (a)-[r:K]->(b) RETURN count(*) AS c");
      assertRefused("MATCH (a)-[r:K]->(b) WITH * MERGE (a)-[r:K]->(b) RETURN count(*) AS c");
      assertRefused("CREATE (a)-[r:Z]->(b) CREATE (c)-[r:Z]->(d) RETURN count(*) AS c");
      assertRefused("CREATE (a)-[r:Z]->(b) MERGE (c)-[r:Z]->(d) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) MERGE (a)-[r:Z]->(b:Q) MERGE (c:P {id: 2})-[r:Z]->(d:Q) RETURN count(*) AS c");
    }

    @Test
    void aBoundPathVariableCannotBeDeclaredAgain() {
      assertRefused("MATCH p = (a)-->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c");
      assertRefused("MATCH p = (a)-->(b) MERGE p = (a)-[:K]->(b) RETURN count(*) AS c");
      assertRefused("CREATE p = (a)-[:Z]->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c");
    }

    @Test
    void aNameExportedByACallSubqueryCannotBeDeclaredAgain() {
      assertRefused("MATCH (a:P {id: 1}) CALL { MATCH (b:P {id: 2}) RETURN b } CREATE (b:Q) RETURN count(*) AS c");
      assertRefused("MATCH (a:P {id: 1}) CALL (a) { RETURN 1 AS c } CREATE (c:Q) RETURN count(*) AS n");
      assertRefused("MATCH (a:P {id: 1}) CALL { WITH a MATCH (a)-->(b) RETURN b } MERGE (b:Q) RETURN count(*) AS c");
    }

    @Test
    void aNameYieldedByAProcedureCannotBeDeclaredAgain() {
      assertRefused("CALL db.labels() YIELD label CREATE (label:Q) RETURN count(*) AS c");
      assertRefused("CALL db.labels() YIELD label AS l CREATE (l:Q) RETURN count(*) AS c");
      assertRefused("CALL db.labels() YIELD label MERGE (label:Q) RETURN count(*) AS c");
    }

    @Test
    void aNameImportedByTheScopeClauseOfACallSubqueryCannotBeDeclaredAgainInItsBody() {
      assertRefused("MATCH (x:P) CALL (x) { CREATE (x:Q {v: 7}) } RETURN count(*) AS c");
      assertRefused("MATCH (x:P) CALL (x) { MERGE (x:Q {v: 7}) } RETURN count(*) AS c");
      assertRefused("MATCH (x:P) WITH x CALL (*) { MERGE (x {v: 7}) } RETURN count(*) AS c");
      assertRefused("MATCH (x:P) CALL (x) { MERGE (x:Q {v: 7})-[:R]->(y:Q {v: 8}) RETURN y } RETURN count(*) AS c");
    }

    @Test
    void aRefusedStatementWritesNothing() {
      final long nodes = count("MATCH (n) RETURN count(n) AS c");
      final long relationships = count("MATCH ()-[r]->() RETURN count(r) AS c");
      assertThat(nodes).isEqualTo(2);
      assertThat(relationships).isEqualTo(1);

      assertRefused("MATCH (a:P {id: 1}) WITH * CREATE (a:Q) RETURN count(*) AS c");
      assertRefused("MATCH (a)-[r:K]->(b) CREATE (x)-[r:S]->(y) RETURN count(*) AS c");
      assertRefused("MATCH p = (a)-->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c");

      assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(nodes);
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(relationships);
    }

    @Test
    void aBoundNodeThatIsOnlyAnEndpointStaysValid() {
      assertThat(run("MATCH (a:P {id: 1}) WITH * MATCH (a)-->(b) CREATE (b)-[:X]->(c) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (a:P {id: 1}) WITH * CREATE (a)-[:Z]->(:Q) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (a:P {id: 1}) CREATE (a)-[:Z2]->(:Q) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (a:P {id: 1}) MERGE (a)-[:Z3]->(:Q) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (x:P {id: 1}) CALL (x) { MERGE (x)-[:R]->(:C) } RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (x:P {id: 1}) CALL (x) { CREATE (x)-[:R]->(:C) } RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (x:P {id: 1}) CALL (*) { MERGE (x)-[:R2]->(:C) } RETURN count(*) AS c")).isEqualTo(1);
    }

    @Test
    void aFreshNameStaysValid() {
      assertThat(run("UNWIND [1] AS x WITH * CREATE (y:Q) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (a:P {id: 1}) WITH * CREATE (b:Q)-[r:Z]->(c:Q) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("CREATE (a)-[r:Z]->(b) CREATE (c)-[s:Z]->(d) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (x:P {id: 1}) CALL (x) { MERGE (y:C {v: 9}) RETURN y } RETURN count(*) AS c")).isEqualTo(1);
      // a name a WITH dropped is free again
      assertThat(run("MATCH (a)-[r:K]->(b) WITH a, b CREATE (x)-[r:S]->(y) RETURN count(*) AS c")).isEqualTo(1);
      // the same name in two FOREACH bodies is two loops
      assertThat(run("MATCH (a:P {id: 1}) FOREACH (i IN [1] | CREATE (n:F {v: i})) FOREACH (i IN [2] | CREATE (n:F {v: i})) "
          + "RETURN count(*) AS c")).isEqualTo(1);
    }

    private void assertRefused(final String query) {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query).close()))
          .as(query)
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableAlreadyBound");
    }

    private long run(final String query) {
      final long[] count = new long[1];
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          count[0] = ((Number) resultSet.next().getProperty("c")).longValue();
        }
      });
      return count[0];
    }

    private long count(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return ((Number) resultSet.next().getProperty("c")).longValue();
      }
    }
  }

  // Regression: #15404
  /**
   * A {@code CREATE} or {@code MERGE} inside a {@code FOREACH} body was never held to the rebinding check, so a pattern of the
   * body could declare again a node an earlier pattern of the same body (or the statement) had declared, and its labels and
   * properties were silently dropped: {@code FOREACH (i IN [1] | CREATE (n:Foo)-[:T1]->(), (n:Bar)-[:T2]->())} created no
   * {@code :Bar} node. Neo4j refuses all of them ("The variable is already declared in this context"), as the same statement is
   * refused outside a {@code FOREACH} (TCK Create1 [15]). A bound node used as a bare endpoint is still the way to attach to it.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ForeachBodyRedeclaration extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:K]->(:P {id: 2})").close());
    }

    @Test
    void aNodeDeclaredByAnEarlierPatternOfTheBodyCannotBeDeclaredAgain() {
      assertRefused("FOREACH (i IN [1] | CREATE (n:Foo)-[:T1]->(), (n:Bar)-[:T2]->())");
      assertRefused("FOREACH (i IN [1] | CREATE (n:Foo)-[:T1]->(), (n {v: i})-[:T2]->())");
      assertRefused("FOREACH (i IN [1] | CREATE (n:Foo) CREATE (n:Bar)-[:T]->())");
      assertRefused("FOREACH (i IN [1] | CREATE (n:Foo) CREATE (n))");
      assertRefused("FOREACH (i IN [1] | MERGE (n:Foo)-[:T1]->() MERGE (n:Bar)-[:T2]->())");
      assertRefused("FOREACH (i IN [1] | MERGE (n:Foo) MERGE (n:Bar))");
      assertRefused("FOREACH (i IN [1] | CREATE (n:Foo) MERGE (n {v: 1})-[:T]->())");
      assertRefused("FOREACH (i IN [1] | CREATE (n:Foo) FOREACH (j IN [1] | CREATE (n:Bar)-[:T]->()))");
      assertThat(count("MATCH (n:Foo) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH (n:Bar) RETURN count(n) AS c")).isZero();
    }

    @Test
    void aNameOfTheStatementCannotBeDeclaredAgainInTheBody() {
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [1] | CREATE (n:L)-[:T]->())");
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [1] | CREATE (n {v: x})-[:T]->())");
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [1] | CREATE (n))");
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [1] | MERGE (n:L)-[:T]->())");
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [1] | MERGE (n))");
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [1] | FOREACH (y IN [1] | CREATE (n:L)-[:T]->()))");
      assertRefused("MATCH (a)-[r:K]->(b) FOREACH (x IN [1] | CREATE (a)-[r:S]->(b))");
      assertRefused("MATCH (a)-[r:K]->(b) FOREACH (x IN [1] | MERGE (a)-[r:K]->(b))");
      assertRefused("MATCH p = (a)-[:K]->(b) FOREACH (x IN [1] | CREATE p = (a)-[:S]->(b))");
      assertRefused("FOREACH (x IN [1] | CREATE (a)-[r:Z]->(b), (c)-[r:Z]->(d))");
      assertRefused("MATCH (n:P {id: 1}) FOREACH (x IN [n] | CREATE (x:L)-[:T]->())");
      assertThat(count("MATCH (n:L) RETURN count(n) AS c")).isZero();
      assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1);
    }

    @Test
    void aBoundNodeUsedAsABareEndpointStaysValid() {
      assertThat(run("MATCH (n:P {id: 1}) FOREACH (x IN [1, 2] | CREATE (n)-[:T]->(:Q {v: x})) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (n:P {id: 1}) FOREACH (x IN [1] | MERGE (n)-[:M]->(:Q {v: 9})) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("MATCH (n:P) WITH collect(n) AS ns FOREACH (x IN ns | CREATE (x)-[:L]->(:Q {v: x.id})) RETURN count(*) AS c"))
          .isEqualTo(1);
      assertThat(run("FOREACH (i IN [1] | CREATE (n:F {v: i}) CREATE (n)-[:T]->(:G) MERGE (n)-[:U]->(:H)) RETURN count(*) AS c"))
          .isEqualTo(1);
      assertThat(run("FOREACH (i IN [1] | CREATE (n:S)-[:T]->(n)) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(run("FOREACH (i IN [1] | CREATE (n:F2) FOREACH (j IN [1, 2] | CREATE (n)-[:T]->(:G2 {j: j}))) RETURN count(*) AS c"))
          .isEqualTo(1);

      assertThat(count("MATCH (:P {id: 1})-[:T]->(q:Q) RETURN count(q) AS c")).isEqualTo(2);
      assertThat(count("MATCH (:P {id: 1})-[:M]->(q:Q) RETURN count(q) AS c")).isEqualTo(1);
      assertThat(count("MATCH (:P)-[:L]->(q:Q) RETURN count(q) AS c")).isEqualTo(2);
      assertThat(count("MATCH (:F)-[:T]->(:G) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (:F)-[:U]->(:H) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:S)-[:T]->(n) RETURN count(n) AS c")).isEqualTo(1);
      assertThat(count("MATCH (:F2)-[:T]->(g:G2) RETURN count(g) AS c")).isEqualTo(2);
    }

    @Test
    void theSameNameInTwoSiblingBodiesIsTwoDeclarations() {
      assertThat(run("FOREACH (i IN [1] | CREATE (n:F {v: i})) FOREACH (i IN [2] | CREATE (n:F {v: i})) RETURN count(*) AS c"))
          .isEqualTo(1);
      assertThat(run("FOREACH (i IN [1] | FOREACH (j IN [1] | CREATE (n:F {v: 3})) FOREACH (j IN [1] | CREATE (n:F {v: 4}))) "
          + "RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (n:F) RETURN count(n) AS c")).isEqualTo(4);
    }

    /**
     * After a {@code CALL ... YIELD *} of a call with no declared signature every name is taken as defined (issue #12124). The
     * {@code FOREACH} body read a copy of the scope that had lost that, so a yielded column read in the body was refused.
     */
    @Test
    void aFunctionBackedYieldAllStaysOpenInsideTheBody() {
      database.command("sql", "DEFINE FUNCTION math.triple \"SELECT :x * 3\" PARAMETERS [x] LANGUAGE sql");
      assertThat(run("CALL math.triple(4) YIELD * FOREACH (x IN [1] | CREATE (:Y {v: value})) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("MATCH (y:Y {v: 12}) RETURN count(y) AS c")).isEqualTo(1);
    }

    private void assertRefused(final String query) {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query).close()))
          .as(query)
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableAlreadyBound");
    }

    private long run(final String query) {
      final long[] count = new long[1];
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          count[0] = ((Number) resultSet.next().getProperty("c")).longValue();
        }
      });
      return count[0];
    }

    private long count(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return ((Number) resultSet.next().getProperty("c")).longValue();
      }
    }
  }
}
