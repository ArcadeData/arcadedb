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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for openCypher parse-time work: argument validation inside subquery bodies and the parse time of
 * deeply nested CASE expressions.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherParseTimeValidationTest {
  /**
   * Regression tests for issue #5626: the body of a subquery escaped the parse-time argument validation that
   * issue #5602 had just extended to every other clause.
   *
   * <p>{@code abs('x')} is rejected before the query runs when written in a {@code WHERE}, and was let through when
   * written inside {@code EXISTS { }}, {@code COUNT { }}, {@code COLLECT { }} or a {@code CALL { }} body. The runtime
   * check still caught it whenever the subquery actually executed, but a subquery over a pattern matching no row never
   * runs it - and the three expression forms absorb a failure into their neutral value, so the mistake could surface as
   * a plain {@code false} / {@code 0} / {@code []} instead of an error. Neo4j type-checks a subquery body exactly as it
   * does the enclosing query.
   *
   * <p>The queries here are run under {@code EXPLAIN}, so they are parsed and planned but never executed: what they
   * assert is that the failure happens before any row is touched.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SubqueryParseTimeValidation extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher",
          "CREATE (a:P {name: 'a', age: 30})-[:KNOWS {since: 2020}]->(b:P {name: 'b', age: 40})");
    }

    // ===================== the reproducer, one shape per subquery form =====================

    // Regression: #5626
    @Test
    void existsSubqueryBodyIsValidated() {
      assertRejectedLikeTheOuterWhere("MATCH (n:P) WHERE EXISTS { MATCH (m:P) WHERE abs('x') > 0 RETURN m } RETURN n");
    }

    // Regression: #5626
    @Test
    void countSubqueryBodyIsValidated() {
      assertRejectedLikeTheOuterWhere("MATCH (n:P) RETURN COUNT { MATCH (m:P) WHERE abs('x') > 0 RETURN m } AS r");
    }

    // Regression: #5626
    @Test
    void collectSubqueryBodyIsValidated() {
      assertRejectedLikeTheOuterWhere("MATCH (n:P) RETURN COLLECT { MATCH (m:P) WHERE abs('x') > 0 RETURN m } AS r");
    }

    // Regression: #5626
    @Test
    void callSubqueryBodyIsValidated() {
      assertRejectedLikeTheOuterWhere("MATCH (n:P) CALL { MATCH (m:P) WHERE abs('x') > 0 RETURN m } RETURN n");
    }

    /**
     * The asymmetry the issue reports: the same call is rejected in the outer WHERE and must be rejected in the body
     * too, with the same class and the same message.
     */
    private void assertRejectedLikeTheOuterWhere(final String queryWithSubquery) {
      assertThatThrownBy(() -> explain("MATCH (n:P) WHERE abs('x') > 0 RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> explain(queryWithSubquery))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("STRING");
    }

    // ===================== every check of the phase reaches inside, not only the type one =====================

    // Regression: #5626
    /**
     * The predicate here is a bare function call rather than a comparison, which used to get an anonymous
     * {@code BooleanExpression} adapter of its own - a leaf as far as the walk was concerned - so the call inside it
     * escaped the checks whether it was written in a subquery body or in the enclosing {@code WHERE}.
     */
    @Test
    void unknownFunctionAsABarePredicateIsRejectedInsideAndOutside() {
      assertThatThrownBy(() -> explain("MATCH (n:P) WHERE nosuchfn(n) RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("nosuchfn");
      assertThatThrownBy(() -> explain("MATCH (n:P) WHERE EXISTS { MATCH (m:P) WHERE nosuchfn(m) RETURN m } RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("nosuchfn");
    }

    // Regression: #5626
    @Test
    void wrongArgumentCountInsideASubqueryBodyIsRejected() {
      assertThatThrownBy(() -> explain("MATCH (n:P) RETURN COUNT { MATCH (m:P) WHERE atan2(1) > 0 RETURN m } AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("atan2");
    }

    // Regression: #5626
    @Test
    void propertyAccessOnAPathVariableInsideASubqueryBodyIsRejected() {
      assertThatThrownBy(() -> explain("MATCH (n:P) RETURN COLLECT { MATCH q = (m:P)-->() RETURN q.name } AS r"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
    }

    // ===================== the positions a body can be written in =====================

    // Regression: #5626
    @Test
    void barePatternExistsBodyIsValidated() {
      assertThatThrownBy(() -> explain("MATCH (n:P) WHERE EXISTS { (n)-[:KNOWS]->(m) WHERE abs('x') > 0 } RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    @Test
    void barePatternCountBodyIsValidated() {
      assertThatThrownBy(() -> explain("MATCH (n:P) RETURN COUNT { (n)-[:KNOWS]->(m) WHERE abs('x') > 0 } AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    @Test
    void negatedExistsBodyIsValidated() {
      assertThatThrownBy(
          () -> explain("MATCH (n:P) WHERE NOT EXISTS { MATCH (m:P) WHERE abs('x') > 0 RETURN m } RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    @Test
    void existsBodyInsideAConjunctionIsValidated() {
      assertThatThrownBy(() -> explain(
          "MATCH (n:P) WHERE n.age > 1 AND EXISTS { MATCH (m:P) WHERE abs('x') > 0 RETURN m } RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    @Test
    void subqueryNestedInsideAnotherSubqueryIsValidated() {
      assertThatThrownBy(() -> explain("MATCH (n:P) WHERE EXISTS { MATCH (m:P) "
          + "WHERE COUNT { MATCH (o:P) WHERE abs('x') > 0 RETURN o } > 0 RETURN m } RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    @Test
    void unionBranchOfACallBodyIsValidated() {
      assertThatThrownBy(() -> explain("CALL { MATCH (m:P) RETURN m.name AS x "
          + "UNION MATCH (o:P) WHERE abs('x') > 0 RETURN o.name AS x } RETURN x"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    /**
     * Each branch of a {@code UNION} binds its own variables and is entered as a scope of its own, so a check that
     * reads variable kinds sees the branch it is looking at. Merging the branches into one scope instead would keep
     * only what they agree on, and a variable declared by a single branch would escape - asserted from both branch
     * positions, since a scope taken from one branch would still answer for that one.
     */
    @Test
    void aKindIsReadFromTheUnionBranchThatDeclaresIt() {
      assertThatThrownBy(() -> explain("CALL { MATCH (a:P) RETURN a.name AS x "
          + "UNION MATCH q = (m:P)-->() RETURN q.name AS x } RETURN x"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      assertThatThrownBy(() -> explain("CALL { MATCH q = (m:P)-->() RETURN q.name AS x "
          + "UNION MATCH (a:P) RETURN a.name AS x } RETURN x"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      assertThatCode(() -> explain("CALL { MATCH (a:P) RETURN a.name AS x "
          + "UNION MATCH (b:P) RETURN b.name AS x } RETURN x")).doesNotThrowAnyException();
    }

    // Regression: #5626
    @Test
    void subqueryBodyOfAWithWhereIsValidated() {
      assertThatThrownBy(() -> explain("MATCH (n:P) WITH n WHERE EXISTS { MATCH (m:P) WHERE abs('x') > 0 RETURN m } "
          + "RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // ===================== two more expression positions the same walk now reaches =====================

    // Regression: #5626
    @Test
    void procedureCallArgumentIsValidated() {
      assertThatThrownBy(() -> explain("CALL algo.degree(abs('x')) YIELD node RETURN node"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5626
    @Test
    void loadCsvUrlExpressionIsValidated() {
      assertThatThrownBy(() -> explain("LOAD CSV FROM abs('x') AS row RETURN row"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // ===================== nothing valid is newly rejected =====================

    // Regression: #5626
    @Test
    void aCorrelatedSubqueryBodyStillParses() {
      assertThatCode(() -> explain("MATCH (n:P) WHERE EXISTS { MATCH (n)-[:KNOWS]->(m:P) WHERE m.age > n.age RETURN m } "
          + "RETURN n")).doesNotThrowAnyException();
    }

    // Regression: #5626
    /**
     * {@code type()} wants a relationship and {@code labels()} a node: both are answered from the kinds the body itself
     * declares, not from the enclosing statement's.
     */
    @Test
    void variableKindsAreReadFromTheBodyThatDeclaresThem() {
      assertThatCode(() -> explain("MATCH (n:P) RETURN COLLECT { MATCH (a:P)-[r:KNOWS]->(b:P) RETURN type(r) } AS r"))
          .doesNotThrowAnyException();
      assertThatCode(() -> explain("MATCH (n:P) RETURN COLLECT { MATCH (a:P)-[r:KNOWS]->(b:P) RETURN labels(a) } AS r"))
          .doesNotThrowAnyException();
    }

    // Regression: #5626
    /**
     * An implicit {@code CALL { }} imports nothing, so a body is free to re-use an enclosing name for something of its
     * own kind. The enclosing kind must not decide a check about the body's variable: here {@code p} is a path outside
     * and a node inside, and {@code p.name} inside is a plain property read.
     */
    @Test
    void anUnimportedOuterNameDoesNotDecideTheBodysCheck() {
      assertThatCode(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL { MATCH (p:P) RETURN p.name AS n } "
          + "RETURN n")).doesNotThrowAnyException();
    }

    // Regression: #5626
    /** The enclosing kind still applies to a name the body does not re-declare. */
    @Test
    void anOuterPathVariableIsStillAPathInsideACorrelatedBody() {
      assertThatThrownBy(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) "
          + "RETURN COLLECT { MATCH (m:P) RETURN p.name } AS r"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
    }

    // Regression: #5626
    /**
     * A body that imports an enclosing variable keeps its kind, however it imports it: through the explicit scope list,
     * through a leading {@code WITH}, or renamed on the way in. What decides the kind is that the item is a plain
     * variable reference, not the clause it was written in.
     */
    @Test
    void anImportedOuterPathVariableKeepsItsKind() {
      assertThatThrownBy(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL (p) { RETURN p.name AS n } RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      assertThatThrownBy(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL { WITH p RETURN p.name AS n } RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      assertThatThrownBy(
          () -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL (p) { WITH p AS q RETURN q.name AS n } RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      assertThatThrownBy(() -> explain("MATCH (n:P) RETURN COLLECT { MATCH q = (m:P)-->() WITH q RETURN q.name } AS r"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
    }

    // Regression: #5626
    /** A {@code WITH} that computes rather than passes through drops the kind, and a renamed one carries it. */
    @Test
    void aWithProjectionDecidesWhichKindSurvivesIt() {
      // Re-bound to a number: no longer a path, so the property read is no longer this phase's business.
      assertThatCode(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL (p) { WITH 1 AS p RETURN p AS n } RETURN n"))
          .doesNotThrowAnyException();
      // Renamed pass-through: still a node, still a relationship.
      assertThatCode(() -> explain("MATCH (n:P) RETURN COLLECT { MATCH (m:P) WITH m AS x RETURN labels(x) } AS r"))
          .doesNotThrowAnyException();
      assertThatCode(
          () -> explain("MATCH (n:P) RETURN COLLECT { MATCH (m:P)-[r:KNOWS]->() WITH r AS e RETURN type(e) } AS r"))
          .doesNotThrowAnyException();
      // WITH * passes the whole scope through.
      assertThatCode(() -> explain("MATCH (n:P) RETURN COLLECT { MATCH (m:P) WITH *, 1 AS z RETURN labels(m) } AS r"))
          .doesNotThrowAnyException();
    }

    // Regression: #5626
    /**
     * An implicit {@code CALL { }} imports nothing, so its body may not reference an enclosing variable at all. The
     * kinds it inherits are therefore never consulted for such a name: the scope check runs first and reports it as the
     * undefined variable it is, rather than this phase answering about a variable the body cannot see.
     */
    @Test
    void anUnimportedReferenceIsReportedAsUndefinedNotAsAKindError() {
      assertThatThrownBy(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL { RETURN p.name } RETURN *"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'p'");
      // The explicit empty scope list imports nothing either, and is answered the same way.
      assertThatThrownBy(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL () { RETURN p.name AS n } RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'p'");
    }

    // ===================== EXISTS in a WHERE still evaluates as before =====================

    // Regression: #5626
    @Test
    void existsInWhereStillFiltersCorrectly() {
      assertThat(names("MATCH (n:P) WHERE EXISTS { MATCH (n)-[:KNOWS]->(:P) } RETURN n.name AS name ORDER BY name"))
          .containsExactly("a");
      assertThat(names("MATCH (n:P) WHERE NOT EXISTS { MATCH (n)-[:KNOWS]->(:P) } RETURN n.name AS name ORDER BY name"))
          .containsExactly("b");
      assertThat(names("MATCH (n:P) WHERE EXISTS { MATCH (m:P) WHERE m.age > 100 RETURN m } RETURN n.name AS name"))
          .isEmpty();
    }

    // Regression: #5626
    @Test
    void countAndCollectSubqueriesStillEvaluate() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:P {name: 'a'}) RETURN COUNT { (n)-[:KNOWS]->(:P) } AS c, "
              + "COLLECT { MATCH (n)-[:KNOWS]->(m:P) RETURN m.name } AS names")) {
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
        assertThat((List<Object>) row.getProperty("names")).containsExactly("b");
      }
    }

    // ===================== the walker visits each expression exactly once =====================

    // Regression: #5626
    /**
     * The walk covers the whole clause tree from the ordered clause list alone, which is only correct because a
     * {@code WITH} registered on {@code getWithClauses()} is the very same object registered on
     * {@code getClausesInOrder()} - one builder method puts it on both. Asserted here rather than assumed, because a
     * builder path that ever registered a WITH on the statement alone would make the walk, and every check running
     * through it, silently skip that clause.
     * <p>
     * The visit count then holds the other half: no expression is reached twice, which is what lets a visitor
     * accumulate rather than only assert. It is checked on a query with a WITH in the outer statement and another in a
     * {@code CALL} body, so a double-registration would have to show up in both scopes to go unnoticed.
     */
    @Test
    void everyExpressionIsVisitedExactlyOnce() {
      final CypherStatement statement = new Cypher25AntlrParser().parse(
          "MATCH (n:P) WITH n, abs(n.age) AS a WHERE a > 0 "
              + "CALL { MATCH (m:P) WITH m WHERE m.age > 0 RETURN m.name AS b } RETURN a, b ORDER BY a");

      final List<WithClause> ordered = statement.getClausesInOrder().stream()
          .filter(entry -> entry.getType() == ClauseEntry.ClauseType.WITH)
          .map(entry -> (WithClause) entry.getTypedClause())
          .toList();
      assertThat(ordered).isNotEmpty();
      assertThat(statement.getWithClauses()).isNotEmpty();
      for (final WithClause withClause : statement.getWithClauses())
        assertThat(ordered.stream().anyMatch(entry -> entry == withClause))
            .as("a WITH on the statement must be the same instance on the ordered list, or the walk would miss it")
            .isTrue();

      final Map<Expression, Integer> visits = new IdentityHashMap<>();
      CypherExpressionWalker.walk(statement, expression -> visits.merge(expression, 1, Integer::sum));

      assertThat(visits).isNotEmpty();
      assertThat(visits.entrySet().stream().filter(entry -> entry.getValue() > 1).map(entry -> entry.getKey().getText())
          .toList()).isEmpty();
    }

    // Regression: #5626
    /**
     * Building the body AST puts the statement builder on the parse path of something that used to be carried as text,
     * so a body it cannot assemble must leave the query alone rather than fail it: the build is best-effort and the
     * expression keeps a null body. What that costs is coverage - the walk sees a leaf, exactly as it did before
     * #5626 - and what it must not cost is an exception, which would turn a running query into a parse error.
     * <p>
     * The three expressions are checked in the shape the fallback leaves them, and the walk is asserted to have
     * carried on past each: a null body that stopped the traversal would take the rest of the query's checks with it.
     * <p>
     * The visitor here dereferences the statement it is handed, the way the validator's does when it builds the inner
     * scope. That is the assertion that matters: the guarantee is not "the walk survives a null body" but "a boundary
     * hook is never called with one", and only a visitor that reads the statement can tell the two apart.
     */
    @Test
    void aSubqueryExpressionWithNoBodyIsALeafRatherThanAFailure() {
      final List<Expression> withoutBody = List.of(
          new ExistsExpression("MATCH (m:P) RETURN m", "EXISTS { MATCH (m:P) RETURN m }", null),
          new CountExpression("MATCH (m:P) RETURN m", "COUNT { MATCH (m:P) RETURN m }", null),
          new CollectExpression("MATCH (m:P) RETURN m.name", "COLLECT { MATCH (m:P) RETURN m.name }", null));

      for (final Expression subquery : withoutBody) {
        final List<Expression> visited = new ArrayList<>();
        final Expression sibling = new VariableExpression("afterTheSubquery");
        final Expression enclosing = new ListExpression(List.of(subquery, sibling), "[subquery, afterTheSubquery]");

        final CypherExpressionWalker.Visitor readsTheNestedStatement = new CypherExpressionWalker.Visitor() {
          @Override
          public void visit(final Expression expression) {
            visited.add(expression);
          }

          @Override
          public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement nested) {
            nested.getClausesInOrder();
            return this;
          }
        };

        assertThatCode(() -> CypherExpressionWalker.walk(enclosing, readsTheNestedStatement)).doesNotThrowAnyException();

        assertThat(visited).contains(subquery);
        assertThat(visited)
            .as("the walk must carry on past a body-less subquery, not stop at it")
            .contains(sibling);
      }
    }

    // Regression: #5626
    /**
     * Kind propagation is one construction now, shared by the statement and by a subquery body, and folding them
     * together closed an asymmetry that predated this issue: the statement's copy dropped every kind at a {@code
     * WITH *} because it kept only what the projection names, while the body's copy passed the incoming scope
     * through. So the same path access was rejected inside a body and accepted outside one - the shape #5602 and
     * #5626 exist to remove, in the phase that decides what a name is.
     */
    @Test
    void aKindSurvivesWithStarInsideAndOutsideASubqueryBody() {
      assertThatThrownBy(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) WITH * RETURN p.name"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      assertThatThrownBy(() -> explain(
          "MATCH (n:P) RETURN COLLECT { MATCH p = (a:P)-[:KNOWS]->(b:P) WITH * RETURN p.name } AS r"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("path variable");
      // A projection that names what it keeps still drops the rest, inside and outside alike.
      assertThatCode(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) WITH 1 AS p RETURN p")).doesNotThrowAnyException();
    }

    // Regression: #5626
    /**
     * A name declared twice as two different kinds is a {@code VariableTypeConflict}, and it is one inside a body for
     * the same reason it is one outside: that is what "validate a body like the query around it" means.
     * <p>
     * What must still be allowed is the other thing that looks like it. A body that binds a name the enclosing query
     * also uses is shadowing, not clashing - an implicit {@code CALL { }} imports nothing, so the outer name is not
     * one the body is redefining. Both are asserted, because a check that told them apart in only one direction would
     * either miss the conflict or reject the shadow.
     */
    @Test
    void aKindClashInsideABodyIsAConflictWhileShadowingAnOuterNameIsNot() {
      assertThatThrownBy(() -> explain("MATCH (x:P) MATCH ()-[x]->() RETURN x"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");
      assertThatThrownBy(
          () -> explain("MATCH (n:P) WHERE EXISTS { MATCH (x:P) MATCH ()-[x]->() RETURN x } RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");
      assertThatThrownBy(
          () -> explain("MATCH (n:P) CALL { MATCH (x:P) MATCH ()-[x]->() RETURN x AS r } RETURN r"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");

      // Shadowing: the body binds a name the outer query declared as another kind, and imports nothing.
      assertThatCode(() -> explain("MATCH p = (a:P)-[:KNOWS]->(b:P) CALL { MATCH (p:P) RETURN p.name AS n } RETURN n"))
          .doesNotThrowAnyException();
    }

    private List<String> names(final String query) {
      final List<String> result = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          result.add(rs.next().getProperty("name"));
      }
      return result;
    }

    private void explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Issue #14148: a searched {@code CASE} nested in the {@code THEN} of another was parsed in time that grows with the square of the
   * depth (full-context LL prediction at every level): depth 190 took about four seconds, and a depth that was refused still paid for
   * the levels before the guard. The parser runs SLL first now, as the SQL parser does, and refuses a nesting far beyond the guard
   * with a linear pre-check before either stage.
   * <p>
   * The time bounds are tripwires between a linear parse (milliseconds) and the quadratic one (seconds to tens of seconds), measured
   * without the JVM-wide stalls a full-suite run can add.
   */
  @Nested
  class NestedCaseParseTime extends TestHelper {
    /** More one-level siblings than the guard's depth plus the pre-check's slack, so a level that is not closed adds up to a refusal. */
    private static final int    SIBLINGS              = 300;
    private static final String LINEAR_FROM_QUADRATIC = "a linear parse of the nesting from the quadratic full-LL prediction";

    // Regression: #14148
    @Test
    void aNestedSearchedCaseIsEvaluatedAtTheDepthsTheGuardAccepts() {
      for (final int depth : new int[] { 1, 2, 3, 50, 190 }) {
        final String query = "RETURN " + nestedCase(depth, "7") + " AS v";

        final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
        final Object value;
        try (final ResultSet rs = database.command("opencypher", query)) {
          value = rs.next().getProperty("v");
        }
        stopwatch.assertGaveUpWithin(2_000, LINEAR_FROM_QUADRATIC + " at depth " + depth);

        assertThat(value).as("depth " + depth).isEqualTo(7L);
      }
    }

    // Regression: #14148
    @Test
    void theBranchTakenIsTheOneTheConditionsChoose() {
      final String query = "UNWIND [1, 2, 3, 4] AS x RETURN x, CASE WHEN x = 1 THEN 'a' ELSE CASE WHEN x = 2 THEN 'b' ELSE CASE WHEN x = 3 THEN 'c'"
          + " ELSE 'd' END END END AS v ORDER BY x";

      try (final ResultSet rs = database.command("opencypher", query)) {
        final StringBuilder seen = new StringBuilder();
        while (rs.hasNext())
          seen.append(rs.next().<String>getProperty("v"));
        assertThat(seen).hasToString("abcd");
      }
    }

    // Regression: #14148
    @Test
    void aNestingBeyondTheGuardIsRefusedWithoutParsingTheWholeTail() {
      final String query = "RETURN " + nestedCase(600, "7") + " AS v";

      // it took 24 s at 500 levels before
      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("200");
      stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
    }

    // Regression: #14148
    @Test
    void aSyntaxErrorKeepsItsPositionAndWording() {
      // the wording of the single full-LL pass: the SLL stage reports nothing, it only hands the statement to the LL stage
      assertThatThrownBy(() -> database.command("opencypher", "MATCH (n RETURN n").close()).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Syntax error at line 1:9 - no viable alternative");
      assertThatThrownBy(() -> database.command("opencypher", "RETURN CASE 1 WHEN 1 THEN END AS v").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Syntax error at line 1:30 - extraneous input 'AS'");
      assertThatThrownBy(() -> database.command("opencypher", "RETURN CASE WHEN true THEN 1 ELSE END AS v").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unexpected input 'WHEN' at line 1, column 12");
    }

    // Regression: #14148
    @Test
    void aDeepNestedCaseThatIsInvalidIsRefusedWithoutTheFullLlParse() {
      // invalid inside, so SLL fails and the LL stage would run: quadratic in the depth (30 s at 400 levels)
      final String query = "RETURN " + nestedCase(400, "1 +") + " AS v";

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("too deeply nested");
      stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
    }

    // Regression: #14148
    /**
     * A nesting beyond the guard's limit plus the slack is refused by the linear pre-check, before either parse stage: its message names
     * the CASE expressions it counts, the guard's does not. The statement holds no '{': the pre-check used to read only what the
     * deprecated-syntax check had lexed, which is nothing for such a statement, so it was skipped.
     */
    @Test
    void aNestingWithoutABraceIsRefusedByThePreCheck() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN " + nestedCase(400, "1") + " AS v").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("subqueries and CASE expressions");
      assertThatThrownBy(() -> database.command("opencypher", "RETURN " + "(".repeat(400) + "1" + ")".repeat(400) + " AS v").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("subqueries and CASE expressions");
    }

    // Regression: #14148
    /**
     * {@code case} is a name as well as a keyword: a property key, a map key or a parameter. The pre-check counts only
     * the keyword, so a statement that names it more times than the depth limit is not refused as nested.
     */
    @Test
    void caseUsedAsANameIsNotNesting() {
      final int count = 300;

      final StringBuilder properties = new StringBuilder("WITH {case: 1, end: 2} AS m RETURN reduce(t = 0, x IN [");
      for (int i = 0; i < count; i++)
        properties.append(i == 0 ? "" : ", ").append("m.case");
      try (final ResultSet rs = database.command("opencypher", properties + "] | t + x) AS v")) {
        assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) count);
      }

      final StringBuilder maps = new StringBuilder("UNWIND [");
      for (int i = 0; i < count; i++)
        maps.append(i == 0 ? "" : ", ").append("{case: ").append(i).append('}');
      try (final ResultSet rs = database.command("opencypher", maps + "] AS row RETURN count(row.case) AS c, sum(row.case) AS s")) {
        final var row = rs.next();
        assertThat(row.<Long>getProperty("c")).isEqualTo((long) count);
        assertThat(row.<Long>getProperty("s")).isEqualTo((long) count * (count - 1) / 2);
      }

      final StringBuilder params = new StringBuilder("RETURN reduce(t = 0, x IN [");
      for (int i = 0; i < count; i++)
        params.append(i == 0 ? "" : ", ").append("$case");
      try (final ResultSet rs = database.command("opencypher", params + "] | t + x) AS v", "case", 1)) {
        assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) count);
      }
    }

    // Regression: #14148
    /**
     * An {@code END} after a property named {@code as} closes its {@code CASE}: that {@code AS} is a name, not the alias keyword. Were the
     * {@code END} skipped, sibling expressions that are each one level deep would add up to a refused nesting.
     */
    @Test
    void aCaseEndAfterAPropertyNamedAsClosesItsLevel() {
      final StringBuilder query = new StringBuilder("WITH {as: 1} AS m RETURN reduce(t = 0, x IN [");
      for (int i = 0; i < SIBLINGS; i++)
        query.append(i == 0 ? "" : ", ").append("CASE WHEN true THEN m.as END");
      try (final ResultSet rs = database.command("opencypher", query + "] | t + x) AS v")) {
        assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) SIBLINGS);
      }
    }

    // Regression: #14148
    /**
     * An {@code END} before a label predicate ({@code CASE ... END:Label}) closes its {@code CASE}: the colon does not make it a map key.
     * The statement holds no '{', so this also shows the pre-check reads the whole token stream, which it did not before.
     */
    @Test
    void aCaseEndBeforeALabelPredicateClosesItsLevel() {
      database.command("opencypher", "CREATE (:Label)").close();
      final StringBuilder query = new StringBuilder("MATCH (n:Label) RETURN size([x IN [");
      for (int i = 0; i < SIBLINGS; i++)
        query.append(i == 0 ? "" : ", ").append("CASE WHEN true THEN n END:Label");
      try (final ResultSet rs = database.command("opencypher", query + "] WHERE x]) AS v")) {
        assertThat(rs.next().<Long>getProperty("v")).isEqualTo((long) SIBLINGS);
      }
    }

    // Regression: #14148
    /** A name {@code end} inside a deep nesting is not a closing keyword: the nesting is still refused, in linear time. */
    @Test
    void anEndUsedAsANameDoesNotHideNestingFromThePreCheck() {
      final String query = "WITH {end: 1} AS m RETURN " + "CASE WHEN m.end = 1 THEN ".repeat(400) + "1 +" + " END".repeat(400) + " AS v";

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      assertThatThrownBy(() -> database.command("opencypher", query).close()).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("too deeply nested");
      stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
    }

    // Regression: #14148
    /** The pre-check's slack over the guard's limit never refuses a statement the guard accepts. */
    @Test
    void aNestingJustUnderTheGuardIsAccepted() {
      for (final int depth : new int[] { 150, 190 }) {
        try (final ResultSet rs = database.command("opencypher", "RETURN " + "(".repeat(depth) + "1" + ")".repeat(depth) + " AS v")) {
          assertThat(rs.next().<Long>getProperty("v")).as("parentheses, depth " + depth).isEqualTo(1L);
        }
        try (final ResultSet rs = database.command("opencypher", "RETURN " + "[".repeat(depth) + "1" + "]".repeat(depth) + " AS v")) {
          assertThat(rs.next().<Object>getProperty("v")).as("lists, depth " + depth).isNotNull();
        }
      }
    }

    // Regression: #14148
    /** The YIELD tail of a SHOW command goes through the same two-stage parse. */
    @Test
    void aShowCommandTailIsParsedInTwoStages() {
      final String where = nestedCase(150, "true");
      try (final ResultSet rs = database.command("opencypher", "SHOW FUNCTIONS YIELD name WHERE " + where + " RETURN name LIMIT 1")) {
        assertThat(rs.hasNext()).isTrue();
      }

      assertThatThrownBy(() -> database.command("opencypher", "SHOW FUNCTIONS YIELD name RETURN name name").close())
          .isInstanceOf(CommandParsingException.class);

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      assertThatThrownBy(
          () -> database.command("opencypher", "SHOW FUNCTIONS YIELD name WHERE " + nestedCase(400, "1 +") + " RETURN name").close())
          .isInstanceOf(CommandParsingException.class);
      stopwatch.assertGaveUpWithin(3_000, LINEAR_FROM_QUADRATIC);
    }

    private static String nestedCase(final int depth, final String innermost) {
      return "CASE WHEN true THEN ".repeat(depth) + innermost + " END".repeat(depth);
    }
  }

  // Regression: #14037
  /**
   * Issue #14037: two node patterns written next to each other, {@code (a) (b)}, are a syntax error as in Neo4j 5.26.33 (where every statement below was run), instead
   * of the second node being dropped silently with the properties and labels it carried.
   */
  @Nested
  class JuxtaposedNodePatterns extends TestHelper {
    @Override
    protected void beginTest() {
      run("CREATE (:JXA {a: 1})-[:JXR]->(:JXB {b: 2})");
    }

    @Test
    void twoNodePatternsNextToEachOtherAreRefusedInEveryClause() {
      for (final String statement : new String[] { "MATCH (a:JXA) (b:JXB) RETURN count(*) AS c", "MATCH (a:JXA)(b:JXB) RETURN a.a AS x, b.b AS y",
          "MATCH p = (a:JXA) (b:JXB) RETURN count(p) AS c", "OPTIONAL MATCH (a:JXA) (b:JXB) RETURN count(*) AS c", "CREATE (a:JXE {a: 5}) (b:JXF {a: 6})",
          "MERGE (a:JXG {a: 1}) (b:JXH {a: 2}) RETURN count(*) AS c", "MATCH (a:JXA)-[:JXR]->(b:JXB) (c:JXC) RETURN count(*) AS c",
          "MATCH (a:JXA) (b:JXB)-[:JXR]->(c) RETURN count(*) AS c", "MATCH (a:JXA) (b:JXB) (c:JXC) RETURN count(*) AS c",
          "MATCH p = shortestPath((a:JXA)-[:JXR]->(b:JXB) (c)) RETURN count(p) AS c", "MATCH p = allShortestPaths((a:JXA)-[:JXR]->(b:JXB) (c)) RETURN count(p) AS c" })
        assertThatThrownBy(() -> run(statement)).as(statement).hasMessageContaining("Juxtaposition");
      assertThat(run("MATCH (n) WHERE n:JXE OR n:JXF OR n:JXG OR n:JXH RETURN count(n) AS c")).isEqualTo(0L);
    }

    @Test
    void aParenthesizedPathInsideShortestPathIsRefusedNotDiscarded() {
      for (final String statement : new String[] { "RETURN shortestPath((a:JXA)-[:JXR]->(b:JXB) ((c) (d))) AS c",
          "RETURN shortestPath((a:JXA)-[:JXR]->(b:JXB) ((c)-[:JXR]->(d))) AS c", "RETURN allShortestPaths((a:JXA)-[:JXR]->(b:JXB) ((c)-[:JXR]->(d))) AS c",
          "RETURN shortestPath((a:JXA) ((c)-[:JXR]->(d)){1,2} (b:JXB)) AS c" })
        assertThatThrownBy(() -> run(statement)).as(statement).hasMessageContaining("parenthesized or quantified path pattern");
    }

    @Test
    void aShortestPathWithoutJuxtapositionStillRuns() {
      assertThat(run("MATCH (a:JXA), (b:JXB) RETURN length(shortestPath((a)-[:JXR*]->(b))) AS c")).isEqualTo(1L);
      assertThat(run("MATCH p = shortestPath((a:JXA)-[:JXR*]->(b:JXB)) RETURN length(p) AS c")).isEqualTo(1L);
    }

    @Test
    void commasAndQuantifiedPathPatternsStayValid() {
      assertThat(run("MATCH (a:JXA), (b:JXB) RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(run("MATCH (a:JXA) ((x)-[:JXR]->(y)){0,2} (b:JXB) RETURN count(*) AS c")).isEqualTo(1L);
    }

    private Object run(final String statement) {
      final Object[] answer = new Object[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement, Map.of())) {
          if (rs.hasNext())
            answer[0] = rs.next().getProperty("c");
        }
      });
      return answer[0] instanceof Number number ? (Object) number.longValue() : answer[0];
    }
  }

  // Regression: #14193
  /**
   * Issue #14193: a name bound to a value that is plainly not a graph element (the variable of an UNWIND over a list of literals, the
   * list collect() answers, a literal, a map, a literal list) and then used as a node or a relationship in a pattern was accepted and
   * answered empty rows. Neo4j refuses it with a type mismatch. A value whose kind is known only at run time (a property, which can
   * hold a link, an UNWIND over a list of nodes) is not concerned.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ScalarAsGraphElement extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})"));
    }

    @Test
    void theVariableOfAnUnwindOverLiteralsIsNoNode() {
      refused("UNWIND [1, 2] AS x MATCH (x:P) RETURN count(*) AS c");
      refused("UNWIND [1, 2] AS x OPTIONAL MATCH (x:P) RETURN count(*) AS c");
      refused("UNWIND [1, 2] AS x MATCH ()-[x]->() RETURN count(*) AS c");
      refused("UNWIND [1, 2] AS x MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
      refused("UNWIND [1, 2] AS x MATCH (a:P) WHERE (x)-[:R]->() RETURN count(*) AS c");
      refused("UNWIND [1, 2] AS x CALL (x) { MATCH (x:P) RETURN count(*) AS m } RETURN m AS c");
    }

    @Test
    void aNegativeNumberIsALiteralToo() {
      refused("UNWIND [-1, 2] AS x MATCH (x:P) RETURN count(*) AS c");
      refused("UNWIND [-1.5] AS x MATCH (x:P) RETURN count(*) AS c");
      refused("WITH -1 AS x MATCH (x:P) RETURN count(*) AS c");
      refused("WITH [-1] AS x MATCH (x:P) RETURN count(*) AS c");
    }

    @Test
    void aCollectedListIsNoNode() {
      refused("MATCH (q:P) WITH collect(q) AS x MATCH (x:P) RETURN count(*) AS c");
      refused("MATCH (q:P) WITH collect(q) AS x MATCH (a:P) WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c");
    }

    @Test
    void aLiteralUsedInABodyOrAPatternPredicateIsNoNode() {
      refused("WITH 1 AS x MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
      refused("WITH 1 AS x MATCH (a:P) WHERE (x)-[:R]->() RETURN count(*) AS c");
      refused("WITH 1 AS x MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS c");
      refused("WITH {a: 1} AS x MATCH (a:P) WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c");
      refused("WITH [1] AS x CALL (x) { MATCH (x:P) RETURN count(*) AS m } RETURN m AS c");
    }

    @Test
    void aCollectedListOfRelationshipsStillMatchesAVariableLengthPattern() {
      assertThat(count("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (a)-[rs*]->(b) RETURN a.id * 10 + b.id AS c")).isEqualTo(12L);
      assertThat(count("MATCH ()-[r:R]->() WITH collect(DISTINCT r) AS rs WITH rs AS l MATCH (a)-[l*]->(b) RETURN count(*) AS c"))
          .isEqualTo(1L);
      assertThat(count("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (a:P) WHERE EXISTS { MATCH (a)-[rs*]->() } RETURN count(*) AS c"))
          .isEqualTo(1L);
      assertThat(count("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (a:P) WHERE (a)-[rs*]->() RETURN count(*) AS c")).isEqualTo(1L);
      // collected from values of no statically known kind
      assertThat(count("MATCH p = ()-[:R]->() UNWIND relationships(p) AS r WITH collect(r) AS rs MATCH ()-[rs*]->() RETURN count(*) AS c"))
          .isEqualTo(1L);
      // the empty list matches the zero-length walk, once per vertex
      assertThat(count("OPTIONAL MATCH ()-[r:NONE]->() WITH collect(r) AS rs MATCH (a)-[rs*0..]->(b) RETURN count(*) AS c")).isEqualTo(3L);
      // it is still neither a relationship nor a node
      refused("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH ()-[rs]->() RETURN count(*) AS c");
      refused("MATCH ()-[r:R]->() WITH collect(r) AS rs MATCH (rs) RETURN count(*) AS c");
      // and a list that cannot hold a relationship is no list of relationships
      refused("MATCH (q:P) WITH collect(q) AS x MATCH ()-[x*]->() RETURN count(*) AS c");
      refused("MATCH p = (q:P) WITH collect(p) AS x MATCH ()-[x*]->() RETURN count(*) AS c");
      refused("UNWIND [1, 2] AS i WITH collect(1) AS x MATCH ()-[x*]->() RETURN count(*) AS c");
    }

    @Test
    void aKindDeclaredAfterASubqueryIsNotTheKindItsBodySees() {
      // n is a node where the body imports it, and a value only after the outer WITH dropped it
      assertThat(count("MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m AS f } WITH f UNWIND [1, 2] AS n RETURN count(*) AS c"))
          .isEqualTo(2L);
      assertThat(count(
          "MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m AS f } WITH f MATCH (q:P) WITH f, collect(q) AS n RETURN count(*) AS c"))
          .isEqualTo(1L);
      assertThat(count("MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m AS f } WITH f, 1 AS n RETURN count(*) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:P) WHERE EXISTS { WITH n MATCH (n)-->() RETURN 1 AS one } WITH n AS f UNWIND [1] AS n RETURN count(*) AS c"))
          .isEqualTo(1L);
      // the kind the name has where the body is written still holds
      refused("UNWIND [1] AS n CALL { WITH n MATCH (n) RETURN 1 AS f } RETURN count(*) AS c");
      // even when a later WITH drops the name
      refused("MATCH ()-[r:R]->() CALL { WITH r CREATE (r)-[:T]->(:Q) RETURN 1 AS f } WITH f RETURN count(*) AS c");
    }

    @Test
    void aValueOfARunTimeKindIsStillAccepted() {
      // an UNWIND over a list of nodes binds a node
      assertThat(count("MATCH (q:P) WITH collect(q) AS l UNWIND l AS x MATCH (x)-[:R]->() RETURN count(*) AS c")).isEqualTo(1L);
      // a parenthesized Boolean variable is no pattern
      assertThat(count("WITH true AS x MATCH (a:P) WHERE (x) RETURN count(*) AS c")).isEqualTo(3L);
      // the name of an UNWIND variable is free again after a WITH that drops it
      assertThat(count("UNWIND [1, 2] AS x WITH count(*) AS k MATCH (x:P) RETURN count(*) AS c")).isEqualTo(3L);
    }

    private void refused(final String query) {
      assertThatThrownBy(() -> count(query)).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        final Object value = rs.next().getProperty("c");
        return value instanceof Number number ? number.longValue() : -1L;
      }
    }
  }
}
