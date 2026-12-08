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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.concurrent.FutureTask;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the guards against deep or long Cypher input: nested parentheses, long AND/OR/arithmetic chains in
 * any clause, nested subqueries and long clause chains fail with a parse error instead of a StackOverflowError.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherExpressionDepthGuardTest {
  /**
   * Regression tests for issue #5851: a Cypher query with a few thousand nested parentheses, or tens of
   * thousands of chained AND/OR/string-concatenation terms, crashed the parsing thread with a
   * {@link StackOverflowError} instead of failing with a normal parse error. The SQL parser handled the same
   * inputs without trouble because its hand-written recursive-descent implementation costs far fewer Java
   * stack frames per nesting level than the ANTLR4-generated Cypher parser's operator-precedence cascade.
   * <p>
   * Investigation found two independent problems, not one:
   * <ul>
   *   <li><b>Nesting.</b> The ANTLR-generated parser itself re-enters its {@code expression} rule (and walks
   *   the full ~10-level precedence cascade) once per nesting level for parentheses, list/map literals and
   *   function arguments - the shape the issue reports and reproduces with 1001 nested parentheses.</li>
   *   <li><b>Chain length.</b> The grammar's {@code (OR expression11)*}, {@code (PLUS expression5)*} and
   *   similar loops do <em>not</em> recurse in the parser (they are ANTLR quantifiers, not self-referencing
   *   rules), so a long flat chain of OR/AND/NOT/string-concatenation terms parses fine on its own - the
   *   issue's own diagnosis stopped there and assumed this shape was safe. It is not: every AST builder folds
   *   such a chain into a left-associative binary tree exactly as deep as the term count, and that tree is
   *   then walked recursively by several independent passes - {@code ExpressionRewriter} (WHERE-clause
   *   normalization - fixed first, see below), {@code CypherExpressionWalker} and {@code
   *   VariableScopeValidator#checkExpressionScope} (both reachable from <em>any</em> clause, not just WHERE)
   *   were all confirmed to overflow independently, each on its own call stack shape.</li>
   * </ul>
   * {@link com.arcadedb.query.opencypher.parser.CypherExpressionDepthGuard}, the same {@code
   * ParseTreeListener} that bounds nesting, also bounds chain length directly on the grammar's own
   * {@code (OP operand)*} term counts (using each rule's generated accessor, exactly as every AST builder
   * would) - this rejects an oversized chain during parsing itself, before any tree is built, which protects
   * every downstream walker at once rather than requiring each one to be found and patched individually.
   * {@code ExpressionRewriter.rewrite()} carries its own, narrower {@code ThreadLocal} depth guard as
   * defense-in-depth for the WHERE-clause tree shape specifically, in case something ever builds one without
   * going through the guarded grammar rules.
   * <p>
   * Both mechanisms are bounded by {@link GlobalConfiguration#CYPHER_MAX_EXPRESSION_DEPTH}, converting the
   * crash into a {@link CommandParsingException} (an ordinary client/parse error, HTTP 400) with a message
   * that names the limit and the config key to raise it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ExpressionDepthGuard extends TestHelper {

    @AfterEach
    void resetConfig() {
      GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.setValue(GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.getDefValue());
    }

    // ===================== the issue's own reproducer: nested parentheses =====================

    // Regression: #5851
    @Test
    void deeplyNestedParenthesesAreRejectedAsAParseErrorNotAStackOverflow() {
      final String cypher = "MATCH (n) WHERE " + "(".repeat(1001) + "1=1" + ")".repeat(1001) + " RETURN n";

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("nest")
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    /**
     * The issue's own reproducer, verbatim: {@code db.getQueryEngine("opencypher").analyze(cypher)} on a
     * ~2KB query with 1001 nested parentheses.
     */
    @Test
    void issueReproducerThroughTheQueryEngineAnalyzeApi() {
      database.getSchema().createVertexType("V");

      final int depth = 1001;
      final String cypher = "MATCH (n) WHERE " + "(".repeat(depth) + "1=1" + ")".repeat(depth);

      assertThatThrownBy(() -> database.getQueryEngine("opencypher").analyze(cypher))
          .isInstanceOf(CommandParsingException.class);
    }

    // Regression: #5851
    @Test
    void moderatelyNestedParenthesesStillParseFine() {
      final String cypher = "MATCH (n) WHERE " + "(".repeat(50) + "1=1" + ")".repeat(50) + " RETURN n";

      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }

    // ===================== flat chains: a different bug than the parser recursion =====================

    // Regression: #5851
    @Test
    void longOrChainIsRejectedAsAParseErrorNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) WHERE a=1");
      for (int i = 0; i < 30_000; i++)
        cypher.append(" OR a=1");
      cypher.append(" RETURN n");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("chained")
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    @Test
    void longStringConcatenationChainIsRejectedAsAParseErrorNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) WHERE ('x'");
      for (int i = 0; i < 30_000; i++)
        cypher.append("+'x'");
      cypher.append(") = 'x' RETURN n");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    @Test
    void aHandfulOfOrTermsStillParsesFine() {
      final String cypher = "MATCH (n) WHERE n.x=1 OR n.x=2 OR n.x=3 RETURN n";

      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }

    // Regression: #5851
    /**
     * {@code NOT*} is a Kleene-star quantifier in the grammar ({@code expression9: NOT* expression8}), not a
     * self-referencing rule, so a chain of {@code NOT}s does not re-enter {@code expression} and never trips
     * the parser's nesting guard on its own. It does get built into a chain of nested AST nodes exactly as
     * deep as the NOT count, which the parser's chain-length guard now catches directly (by counting {@code
     * NOT} tokens on the {@code expression9} context) - a strictly wider protection than the issue's own
     * diagnosis asked for.
     */
    @Test
    void moderateNotChainStillParsesFine() {
      final String cypher = "MATCH (n) WHERE " + "NOT ".repeat(50) + "true RETURN n";

      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }

    // Regression: #5851
    @Test
    void longNotChainIsRejectedAsAParseErrorNotAStackOverflow() {
      final String cypher = "MATCH (n) WHERE " + "NOT ".repeat(2000) + "true RETURN n";

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // ===================== the limit is a real, effective knob =====================

    // Regression: #5851
    @Test
    void raisingTheConfiguredLimitAllowsADeeperQueryThatWasPreviouslyRejected() {
      final String cypher = "MATCH (n) WHERE " + "(".repeat(300) + "1=1" + ")".repeat(300) + " RETURN n";

      // Rejected at the default (200)
      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher)).isInstanceOf(CommandParsingException.class);

      // Accepted once the operator raises the knob
      GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.setValue(500);
      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }
  }

  /**
   * Follow-up to issue #5851 / PR #5859: {@code ExpressionRewriter}'s recursion guard only fires from
   * {@code CypherASTBuilder#visitWhereClause}, so a long OR/AND/NOT/comparison/arithmetic chain written
   * anywhere <em>other</em> than a top-level {@code WHERE} condition - a {@code RETURN} projection, an
   * {@code ORDER BY} item, a function argument, inside a list literal, ... - was never rewritten and so never
   * hit that guard either. Confirmed to still crash after PR #5859: a 30000-term OR chain in a {@code RETURN}
   * projection overflowed {@code VariableScopeValidator#checkExpressionScope} (a completely different
   * recursive walker from {@code ExpressionRewriter}, invoked during semantic validation on every clause).
   * <p>
   * Rather than chase down and patch every such walker individually - which is exactly the kind of fragile,
   * incomplete-prone fix that let this gap through PR #5859 in the first place - {@code
   * CypherExpressionDepthGuard} (already attached to the parser for nesting depth) now also bounds the term
   * count of every {@code (OP operand)*}-shaped grammar rule directly, using each rule's own generated
   * accessor. This rejects an oversized chain during parsing, before any AST tree is built, regardless of
   * which clause it appears in and regardless of which pass would eventually have walked it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ChainLengthGuard extends TestHelper {

    @AfterEach
    void resetConfig() {
      GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.setValue(GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH.getDefValue());
    }

    // ===================== the confirmed gap: a chain outside WHERE =====================

    // Regression: #5851
    @Test
    void longOrChainInAReturnProjectionIsRejectedNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) RETURN n, (a=1");
      for (int i = 0; i < 30_000; i++)
        cypher.append(" OR a=1");
      cypher.append(") AS r");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("chained")
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    @Test
    void longAndChainInAnOrderByItemIsRejectedNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) RETURN n ORDER BY (n.a=1");
      for (int i = 0; i < 30_000; i++)
        cypher.append(" AND n.a=1");
      cypher.append(")");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    @Test
    void aFewOrTermsInAReturnProjectionStillParseFine() {
      final String cypher = "MATCH (n) RETURN n, (n.a=1 OR n.a=2 OR n.a=3) AS r";

      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }

    // ===================== chained comparisons (a < b < c < ...) and arithmetic chains =====================

    // Regression: #5851
    @Test
    void longChainedComparisonIsRejectedNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) WHERE 0");
      for (int i = 0; i < 30_000; i++)
        cypher.append(" < ").append(i + 1);
      cypher.append(" RETURN n");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    /** A short chained comparison (issue #5284: {@code a < b < c} means {@code a < b AND b < c}) still parses. */
    @Test
    void aShortChainedComparisonStillParsesFine() {
      final String cypher = "MATCH (n) WHERE 1 < 2 < 3 RETURN n";

      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }

    // Regression: #5851
    @Test
    void longMultiplicationChainIsRejectedNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) WHERE (1");
      for (int i = 0; i < 30_000; i++)
        cypher.append("*2");
      cypher.append(") = 0 RETURN n");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    @Test
    void longPowerChainIsRejectedNotAStackOverflow() {
      final StringBuilder cypher = new StringBuilder("MATCH (n) WHERE (1");
      for (int i = 0; i < 30_000; i++)
        cypher.append("^2");
      cypher.append(") = 0 RETURN n");

      assertThatThrownBy(() -> new Cypher25AntlrParser().parse(cypher.toString()))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("arcadedb.cypher.maxExpressionDepth");
    }

    // Regression: #5851
    @Test
    void aFewArithmeticTermsStillParseFine() {
      final String cypher = "MATCH (n) WHERE (1*2*3*4) = 24 RETURN n";

      assertThatCode(() -> new Cypher25AntlrParser().parse(cypher)).doesNotThrowAnyException();
    }
  }

  /**
   * Regression tests for #9051: pattern parentheses, nested CALL/EXISTS/COLLECT subqueries and long chains of clauses
   * left a raw {@link StackOverflowError} escape from {@code db.query()}. They are now a {@link CommandParsingException}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class NestingGuard extends TestHelper {

    private void drain(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }

    private void assertRejected(final String query) {
      // the message fragment keeps an unrelated parse error (a typo in the generated text) from satisfying the assertion
      assertThatThrownBy(() -> drain(query)).isInstanceOf(CommandParsingException.class)
          .hasMessageMatching("(?s).*(too many clauses|too deeply).*");
    }

    // Regression: #9051
    @Test
    void deepPatternParenthesesAreRejected() {
      assertRejected("MATCH " + "(".repeat(10000) + "(n)-[:R]->(m)" + ")".repeat(10000) + " RETURN n");
    }

    // Regression: #9051
    @Test
    void deepCallSubqueriesAreRejected() {
      String q = "RETURN 1 AS x";
      for (int i = 0; i < 1000; i++)
        q = "CALL { " + q + " } RETURN x";
      assertRejected(q);
    }

    // Regression: #9051
    @Test
    void deepCollectSubqueriesAreRejected() {
      assertRejected("RETURN " + "COLLECT { RETURN ".repeat(1000) + "1" + " }".repeat(1000) + " AS x");
    }

    // Regression: #9051
    @Test
    void deepExistsSubqueriesAreRejected() {
      assertRejected("MATCH (n) WHERE " + "EXISTS { MATCH (n) WHERE ".repeat(10000) + "true" + " }".repeat(10000) + " RETURN n");
    }

    // Regression: #9051
    @Test
    void longClauseChainsAreRejected() {
      assertRejected("MATCH (n) " + "WITH n ".repeat(10000) + "RETURN n");
      assertRejected("MATCH (n) " + "OPTIONAL MATCH (n)-[:R]->(m) ".repeat(10000) + "RETURN n");
      assertRejected("MATCH (n) ".repeat(10000) + "RETURN n");
    }

    // Regression: #9051
    @Test
    void maxClausesSettingIsHonoured() {
      database.getSchema().createVertexType("Person");
      database.getConfiguration().setValue(GlobalConfiguration.CYPHER_MAX_CLAUSES, 5);
      drain("MATCH (n:Person) WITH n WITH n RETURN n");
      drain("MATCH (n:Person) WITH n WITH n WITH n RETURN n");
      assertRejected("MATCH (n:Person) " + "WITH n ".repeat(5) + "RETURN n");
    }

    // Regression: #9051
    @Test
    void longUnionChainsAndNestedClauseBudgetsExecuteWithoutOverflow() {
      try (final ResultSet rs = database.query("opencypher", "RETURN 1 AS x" + " UNION ALL RETURN 1 AS x".repeat(3000))) {
        int n = 0;
        while (rs.hasNext()) {
          rs.next();
          n++;
        }
        assertThat(n).isEqualTo(3001);
      }
      // each nested subquery body carries its own clause budget: 10 levels of 450 clauses must still be safe to execute
      String q = "RETURN 1 AS x";
      for (int i = 0; i < 10; i++)
        q = "WITH 1 AS a " + "WITH a ".repeat(450) + "CALL { " + q + " } RETURN x";
      drain(q);
    }

    // Regression: #9051
    @Test
    void defaultClauseLimitIsExactlyOneThousand() {
      database.getSchema().createVertexType("Person");
      // MATCH + 998 WITH + RETURN = 1000 clauses
      drain("MATCH (n:Person) " + "WITH n ".repeat(998) + "RETURN n");
      assertRejected("MATCH (n:Person) " + "WITH n ".repeat(999) + "RETURN n");
    }

    /** The longest chain the limit accepts must also run, and on a thread smaller than the 1 MB Linux gives one by default. */
    @Test
    void aChainOfWithAtTheClauseLimitRunsOnASmallStack() throws Exception {
      database.getSchema().createVertexType("Person");
      database.transaction(() -> database.newVertex("Person").save());
      final FutureTask<Integer> task = new FutureTask<>(() -> {
        int rows = 0;
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:Person) " + "WITH n ".repeat(998) + "RETURN n")) {
          for (; rs.hasNext(); rs.next())
            rows++;
        }
        return rows;
      });
      new Thread(null, task, "small-stack", 512 * 1024).start();
      assertThat(task.get()).isEqualTo(1);
    }

    // Regression: #9051
    @Test
    void manyCreateClausesOfTheTckScenarioAreAccepted() {
      // openCypher TCK Create4 "[2] Many CREATE clauses" is a single query of 759 CREATE clauses; a default limit of 500
      // rejected it and turned the TCK lane red
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", "CREATE (:N {i: 0})" + " CREATE (:N {i: 0})".repeat(758))) {
          while (rs.hasNext())
            rs.next();
        }
      });
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) RETURN count(n) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isEqualTo(759L);
      }
    }

    // Regression: #9051
    @Test
    void thirtyNestedExistsLevelsStillWork() {
      database.getSchema().createVertexType("Person");
      database.transaction(() -> database.newVertex("Person").set("id", 1).save());
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:Person) WHERE " + "EXISTS { MATCH (n) WHERE ".repeat(30) + "true" + " }".repeat(30) + " RETURN n")) {
        assertThat(rs.hasNext()).isTrue();
      }
    }

    // Regression: #9051
    @Test
    void clauseLimitAppliesInsideNestedSubqueryBodies() {
      database.getConfiguration().setValue(GlobalConfiguration.CYPHER_MAX_CLAUSES, 5);
      assertRejected("CALL { MATCH (n) " + "WITH n ".repeat(10) + "RETURN n } RETURN n");
    }

    // Regression: #9051
    @Test
    void nonPositiveMaxClausesFallsBackToTheDefault() {
      database.getSchema().createVertexType("Person");
      database.getConfiguration().setValue(GlobalConfiguration.CYPHER_MAX_CLAUSES, 0);
      drain("MATCH (n:Person) RETURN n");
      assertRejected("MATCH (n:Person) " + "WITH n ".repeat(1100) + "RETURN n");
    }

    // Regression: #9051
    @Test
    void moderateNestingStillWorks() {
      database.getSchema().createVertexType("Person");
      database.transaction(() -> database.newVertex("Person").set("id", 1).save());
      String q = "RETURN 1 AS x";
      for (int i = 0; i < 20; i++)
        q = "CALL { " + q + " } RETURN x";
      try (final ResultSet rs = database.query("opencypher", q)) {
        assertThat(rs.next().<Long>getProperty("x")).isEqualTo(1L);
      }
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:Person) " + "WITH n ".repeat(100) + "RETURN n.id AS id")) {
        assertThat(rs.next().<Integer>getProperty("id")).isEqualTo(1);
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Person) WHERE EXISTS { MATCH (n) WHERE EXISTS { MATCH (n) } } RETURN n")) {
        assertThat(rs.hasNext()).isTrue();
      }
    }
  }
}
