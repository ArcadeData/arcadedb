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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.DeletedEntityException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.ObjectInUseException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Errors a Cypher statement raises to the user: a property read on a value that is no map, node or relationship is a type error,
 * and the user errors of a DELETE, of a use of a deleted entity and of an unreadable LOAD CSV file are raised as the engine types their
 * error category comes from. A property read through a dangling LINK is a type error too, analyze() raises the semantic error
 * itself, invalid regular expressions, DELETE operands and YIELD columns are refused, and the rows before a failing row are
 * delivered before the failure.
 *
 * The tests of each issue are grouped, preceded by the description of the issue.
 */
class CypherUserErrorTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/CypherUserErrorTest");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
  }

  @AfterEach
  void teardown() {
    if (database != null)
      database.drop();
  }

  /*
   * Regression test for issue #5285: property access on a non-map/non-node direct expression
   * (integer, string, boolean, list literal, or function result) must raise a type error, exactly
   * like the variable-bound case ({@code WITH 42 AS v RETURN v.prop}), instead of silently returning
   * {@code null}.
   * <p>
   * Reference semantics (Neo4j): accessing a property on a scalar value is a runtime type mismatch.
   * Property access on {@code null} still propagates {@code null}, and property access on a map returns
   * the entry (or {@code null} for a missing key).
   */
  // Regression: #5285
  @Test
  void propertyAccessOnIntegerLiteralRaisesTypeError() {
    assertRaisesTypeError("RETURN (42).prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnArithmeticResultRaisesTypeError() {
    assertRaisesTypeError("RETURN (40 + 2).prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnStringLiteralRaisesTypeError() {
    assertRaisesTypeError("RETURN ('hello').prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnBooleanLiteralRaisesTypeError() {
    assertRaisesTypeError("RETURN (true).prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnListLiteralRaisesTypeError() {
    assertRaisesTypeError("RETURN ([1, 2, 3]).prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnToIntegerResultRaisesTypeError() {
    assertRaisesTypeError("RETURN toInteger('42').prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnSizeResultRaisesTypeError() {
    assertRaisesTypeError("RETURN size([1, 2]).prop AS result");
  }

  // Regression: #5285
  @Test
  void variableBoundScalarStillRaisesTypeError() {
    // Control: this path already raised a type error before the fix.
    assertRaisesTypeError("WITH 42 AS value RETURN value.prop AS result");
  }

  // Regression: #5285
  @Test
  void propertyAccessOnMapLiteralStillWorks() {
    database.transaction(() -> {
      ResultSet rs = database.query("opencypher", "RETURN {prop: 7}.prop AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat(((Number) rs.next().getProperty("result")).intValue()).isEqualTo(7);

      // Missing key on a map is null, not an error.
      rs = database.query("opencypher", "RETURN {}.prop AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((Object) rs.next().getProperty("result")).isNull();
    });
  }

  // Regression: #5285
  @Test
  void propertyAccessOnNullStillReturnsNull() {
    database.transaction(() -> {
      final ResultSet rs = database.query("opencypher", "RETURN (null).prop AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((Object) rs.next().getProperty("result")).isNull();
    });
  }

  private void assertRaisesTypeError(final String cypher) {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> {
      final ResultSet rs = database.query("opencypher", cypher);
      // Force evaluation of the projection.
      while (rs.hasNext())
        rs.next().getProperty("result");
    }));

    assertThat(thrown).as("query should raise a type error: %s", cypher).isNotNull();
    assertThat(thrown.getMessage()).containsIgnoringCase("property");
  }

  /*
   * Issue #11974: three openCypher user errors were raised as a plain {@code CommandExecutionException}, which no rule classifies,
   * so every protocol answered them as a server fault (Bolt {@code Neo.DatabaseError.General.UnknownError}, HTTP 500). Each is
   * now raised as the engine type its category comes from: a DELETE of a node that still has relationships as an
   * {@link ObjectInUseException}, a use of a node deleted earlier in the statement as a {@link DeletedEntityException}, and a
   * {@code LOAD CSV} URL that cannot be opened as an {@link ExternalResourceException}.
   */
  // Regression: #11974
  @Test
  void deletingANodeThatStillHasRelationshipsIsObjectInUse() {
    createUserErrorGraph();
    final Throwable error = fail("MATCH (n:A) DELETE n");
    assertThat(CauseChain.find(error, ObjectInUseException.class)).isNotNull();
    assertThat(error).hasMessageContaining("DeleteConnectedNode");
    assertThat(ErrorCategory.of(error)).isEqualTo(ErrorCategory.VALIDATION);
  }

  // Regression: #11974
  @Test
  void usingANodeDeletedEarlierInTheStatementIsADeletedEntity() {
    createUserErrorGraph();
    for (final String statement : new String[] { "MATCH (n:C) DELETE n RETURN n.x AS x", "MATCH (n:C) DELETE n SET n.y = 1",
        "MATCH (n:C) DELETE n CREATE (n)-[:R]->(:B)" }) {
      final Throwable error = fail(statement);
      assertThat(CauseChain.find(error, DeletedEntityException.class)).as(statement).isNotNull();
      assertThat(error).as(statement).hasMessageContaining("DeletedEntityAccess");
      assertThat(ErrorCategory.of(error)).as(statement).isEqualTo(ErrorCategory.NOT_FOUND);
    }
    // the statement failed as a whole: the node it deleted is still there
    assertThat(database.countType("C", false)).isEqualTo(1);
  }

  // Regression: #11974
  @Test
  void aLoadCsvFileThatDoesNotExistIsAnExternalResource() {
    createUserErrorGraph();
    final Throwable error = fail("LOAD CSV FROM 'file:///Issue11974-no-such-file.csv' AS l RETURN l");
    assertThat(CauseChain.find(error, ExternalResourceException.class)).isNotNull();
    assertThat(error).hasMessageContaining("Error opening CSV file");
    assertThat(ErrorCategory.of(error)).isEqualTo(ErrorCategory.VALIDATION);
  }

  private void createUserErrorGraph() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {x: 1})-[:R]->(:B), (:C {x: 1})"));
  }

  private Throwable fail(final String statement) {
    // the rows are pulled, as a client does: a LOAD CSV opens its file at the first row
    final Throwable error = catchThrowable(() -> database.transaction(() -> database.command("opencypher", statement).stream().count()));
    assertThat(error).as(statement).isNotNull();
    return error;
  }

  /*
   * Regression test for issue #5898: dereferencing a node-valued property whose stored LINK/RID no
   * longer resolves must surface as a Cypher-flavored {@link CommandExecutionException}
   * ("TypeError: Cannot access property ...") rather than a raw {@link RecordNotFoundException},
   * which the HTTP command API turns into an unfriendly 500 instead of a client error.
   * <p>
   * Two property-access paths dereference a persisted LINK and both are covered here:
   * <ul>
   *   <li>the variable-bound path, {@code WITH holder.ref AS r RETURN r.id}
   *       ({@code PropertyAccessExpression});</li>
   *   <li>the chained path, {@code holder.ref.id}, reachable from ordinary Cypher since #5893
   *       ({@code ChainedPropertyAccessExpression}).</li>
   * </ul>
   * A LINK to a non-vertex record (a plain document or an edge) is not broken at all - it is an
   * ordinary property-bearing record - so both paths must read through it exactly like the adjacent
   * {@code instanceof Document} branch already does for a live value.
   */
  // Regression: #5898
  @Test
  void chainedAccessOnDanglingLinkRaisesCypherTypeError() {
    createHolderWithDanglingLink();

    database.transaction(() -> assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (holder:T {role: 'holder'}) RETURN holder.ref.id AS referencedId")) {
        rs.stream().forEach(r -> {
        });
      }
    })
        .as("a dangling LINK must not escape as a raw RecordNotFoundException")
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("TypeError: Cannot access property 'id'")
        .hasMessageContaining("the linked record does not exist")
        // AbstractServerHttpHandler classifies a CommandExecutionException by its cause when it has one, so keeping
        // the RecordNotFoundException as the cause would route the HTTP response back to the generic
        // "Error on transaction commit" arm this fix exists to avoid.
        .as("the engine-level cause must not be attached")
        .hasNoCause());
  }

  // Regression: #5898
  @Test
  void variableBoundAccessOnDanglingLinkRaisesCypherTypeError() {
    createHolderWithDanglingLink();

    database.transaction(() -> assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (holder:T {role: 'holder'}) WITH holder.ref AS r RETURN r.id AS referencedId")) {
        rs.stream().forEach(r -> {
        });
      }
    })
        .as("a dangling LINK must not escape as a raw RecordNotFoundException")
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("TypeError: Cannot access property 'id'")
        .hasMessageContaining("the linked record does not exist")
        .as("the engine-level cause must not be attached")
        .hasNoCause());
  }

  // Regression: #5898
  @Test
  void chainedAccessOnNonVertexLinkReadsThroughTheLink() {
    createHolderLinkingToDocument();

    database.transaction(() -> {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (holder:T {role: 'holder'}) RETURN holder.ref.id AS referencedId")) {
        assertThat(rs.hasNext()).isTrue();
        final Object referencedId = rs.next().getProperty("referencedId");
        assertThat(referencedId).as("a LINK to a plain document is a live, property-bearing record").isNotNull();
        assertThat(((Number) referencedId).intValue()).isEqualTo(99);
      }
    });
  }

  // Regression: #5898
  @Test
  void variableBoundAccessOnNonVertexLinkReadsThroughTheLink() {
    createHolderLinkingToDocument();

    database.transaction(() -> {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (holder:T {role: 'holder'}) WITH holder.ref AS r RETURN r.id AS referencedId")) {
        assertThat(rs.hasNext()).isTrue();
        final Object referencedId = rs.next().getProperty("referencedId");
        assertThat(referencedId).as("a LINK to a plain document is a live, property-bearing record").isNotNull();
        assertThat(((Number) referencedId).intValue()).isEqualTo(99);
      }
    });
  }

  // Regression: #5898
  @Test
  void chainedAccessOnEdgeLinkReadsThroughTheLink() {
    createHolderLinkingToEdge();

    database.transaction(() -> {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (holder:T {role: 'holder'}) RETURN holder.ref.id AS referencedId")) {
        assertThat(rs.hasNext()).isTrue();
        final Object referencedId = rs.next().getProperty("referencedId");
        assertThat(referencedId).as("a LINK to an edge is a live, property-bearing record").isNotNull();
        assertThat(((Number) referencedId).intValue()).isEqualTo(77);
      }
    });
  }

  // Regression: #5898
  @Test
  void variableBoundAccessOnEdgeLinkReadsThroughTheLink() {
    createHolderLinkingToEdge();

    database.transaction(() -> {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (holder:T {role: 'holder'}) WITH holder.ref AS r RETURN r.id AS referencedId")) {
        assertThat(rs.hasNext()).isTrue();
        final Object referencedId = rs.next().getProperty("referencedId");
        assertThat(referencedId).as("a LINK to an edge is a live, property-bearing record").isNotNull();
        assertThat(((Number) referencedId).intValue()).isEqualTo(77);
      }
    });
  }

  /**
   * Persists a holder vertex whose {@code ref} property is a LINK to a vertex that is then deleted,
   * leaving the RID dangling. The delete runs in its own transaction so the value read back is a
   * plain unresolvable RID and not the in-transaction deleted-entity marker.
   */
  private void createHolderWithDanglingLink() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (holder:T {role: 'holder'}), (target:T {role: 'target', id: 42}) "
            + "SET holder.ref = target RETURN holder").close());

    database.transaction(() -> database.command("sql", "DELETE FROM T WHERE role = 'target'").close());
  }

  /**
   * Persists a holder vertex whose {@code ref} property is a LINK to a plain (non-vertex) document.
   */
  private void createHolderLinkingToDocument() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("D");
      database.getSchema().getOrCreateVertexType("T");
    });

    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("D");
      doc.set("id", 99);
      doc.save();
      final RID docRid = doc.getIdentity();

      final MutableVertex holder = database.newVertex("T");
      holder.set("role", "holder");
      holder.set("ref", docRid);
      holder.save();
    });
  }

  /**
   * Persists a holder vertex whose {@code ref} property is a LINK to an edge. An edge is stored differently from a
   * vertex or a plain document, so it gets its own fixture instead of being covered by analogy: what the fix relies on
   * is that all three are {@link com.arcadedb.database.Document}s, and only running one proves it.
   */
  private void createHolderLinkingToEdge() {
    database.transaction(() -> {
      database.getSchema().getOrCreateVertexType("T");
      database.getSchema().getOrCreateEdgeType("E");
    });

    database.transaction(() -> {
      final MutableVertex from = database.newVertex("T");
      from.set("role", "from");
      from.save();

      final MutableVertex to = database.newVertex("T");
      to.set("role", "to");
      to.save();

      final MutableEdge edge = from.newEdge("E", to, "id", 77);
      edge.save();

      final MutableVertex holder = database.newVertex("T");
      holder.set("role", "holder");
      holder.set("ref", edge.getIdentity());
      holder.save();
    });
  }

  /*
   * Issue #11785: {@code OpenCypherQueryEngine.analyze()} wrapped every failure of the parse in a new
   * {@code CommandParsingException("Error analyzing Cypher query: ...")}, so a {@link CommandSemanticException} (an undefined
   * variable) reached the caller behind a wrapper that named the query and not the reason. Every caller that analyzes a statement
   * before executing it (an HA follower's {@code command()}, {@code apoc.do.when}) then reported a semantic error as a syntax
   * error. A {@link CommandParsingException} the parser raised now leaves {@code analyze()} unchanged, as it leaves the execution.
   */
  private static final String UNDEFINED_VARIABLE = "MATCH (n) RETURN m";

  // Regression: #11785
  @Test
  void analyzeThrowsTheSemanticErrorItself() {
    final Throwable analyzed = catchThrowable(() -> engine().analyze(UNDEFINED_VARIABLE));

    assertThat(analyzed).isInstanceOf(CommandSemanticException.class);
    assertThat(analyzed.getMessage()).contains("Variable 'm' not defined").doesNotStartWith("Error analyzing Cypher query");
  }

  // Regression: #11785
  /** The exception analyze() throws is the one the direct execution throws: same class, same reason. */
  @Test
  void analyzeAndQueryAgreeOnTheError() {
    final Throwable executed = catchThrowable(() -> database.query("opencypher", UNDEFINED_VARIABLE).close());
    final Throwable analyzed = catchThrowable(() -> engine().analyze(UNDEFINED_VARIABLE));

    assertThat(executed).isInstanceOf(CommandSemanticException.class);
    assertThat(analyzed).isExactlyInstanceOf(executed.getClass());
    assertThat(analyzed.getMessage()).isEqualTo(executed.getMessage());
  }

  // Regression: #11785
  /** EXPLAIN/PROFILE are stripped before the parse: the semantic error of the wrapped statement still comes out unwrapped. */
  @Test
  void analyzeOfAnExplainedStatementThrowsTheSemanticErrorItself() {
    final Throwable analyzed = catchThrowable(() -> engine().analyze("EXPLAIN " + UNDEFINED_VARIABLE));

    assertThat(analyzed).isInstanceOf(CommandSemanticException.class);
    assertThat(analyzed.getMessage()).contains("Variable 'm' not defined");
  }

  // Regression: #11785
  /** A genuine syntax error is still a CommandParsingException, and not a semantic one. */
  @Test
  void analyzeOfASyntaxErrorIsStillAParsingError() {
    final Throwable analyzed = catchThrowable(() -> engine().analyze("MATCH (n RETURN n"));

    assertThat(analyzed).isInstanceOf(CommandParsingException.class).isNotInstanceOf(CommandSemanticException.class);
  }

  // Regression: #11785
  /** apoc.do.when analyzes the branch it runs before running it (to pick read or write): the semantic error reaches the caller. */
  @Test
  void doWhenReportsTheSemanticErrorOfItsBranch() {
    final Throwable thrown = catchThrowable(() -> database.command("opencypher",
        "CALL apoc.do.when(true, '" + UNDEFINED_VARIABLE + "', '') YIELD value RETURN value").close());

    assertThat(thrown).isInstanceOf(CommandSemanticException.class);
    assertThat(thrown.getMessage()).contains("Variable 'm' not defined").doesNotStartWith("Error analyzing Cypher query");
  }

  private QueryEngine engine() {
    return database.getQueryEngine("opencypher");
  }

  /*
   * Issue #11975: three invalid inputs ran without an error. An invalid regular expression answered false, a DELETE of a value
   * that is no entity deleted nothing, and a YIELD of a column the procedure does not declare was bound to null. Each is now
   * refused, with the class of error Neo4j answers it with.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  // Regression: #11975
  @Test
  void anInvalidRegularExpressionIsRefused() {
    createInvalidInputGraph();
    assertThatThrownBy(() -> rows("RETURN 'a' =~ '[' AS x", Map.of())).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("Invalid Regex");
    assertThatThrownBy(() -> rows("MATCH (n:L1) WHERE n.name =~ $p RETURN n", Map.of("p", "(abc")))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Invalid Regex");
  }

  // Regression: #11975
  @Test
  void aValidOrNullRegularExpressionIsUnchanged() {
    createInvalidInputGraph();
    assertThat(rows("MATCH (n) WHERE n.name =~ 'a.c' RETURN n.name AS name", Map.of())).extracting(r -> r.getProperty("name"))
        .containsExactly("abc");
    assertThat(rows("RETURN 'a' =~ null AS x", Map.of()).getFirst().<Object>getProperty("x")).isNull();
    assertThat(rows("RETURN null =~ '[' AS x", Map.of()).getFirst().<Object>getProperty("x")).isNull();
  }

  // Regression: #11975
  @Test
  void deletingAValueThatIsNoEntityIsATypeError() {
    createInvalidInputGraph();
    for (final String statement : new String[] { "WITH 1 AS x DELETE x", "WITH 'a' AS x DELETE x", "WITH true AS x DELETE x",
        "WITH date() AS x DELETE x", "WITH [1, 2] AS x DELETE x", "WITH {a: 1} AS x DELETE x", "MATCH (n:L1) WITH n, 5 AS x DELETE n, x",
        "MATCH (n:L1) WITH n, 5 AS x DETACH DELETE n, x" })
      assertThatThrownBy(() -> write(statement)).as(statement).isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("DELETE expects a node, a relationship or a path");
    // the refused statements deleted nothing
    assertThat(database.countType("L1", false)).isEqualTo(1);
  }

  // Regression: #11975
  @Test
  void deletingEntitiesNullsAndCollectionsOfEntitiesIsUnchanged() {
    createInvalidInputGraph();
    write("WITH null AS x DELETE x");
    write("MATCH (n:L1) WITH collect(n) AS ns DELETE ns");
    assertThat(database.countType("L1", false)).isZero();
    write("MATCH (n:L2) DELETE n, n");
    assertThat(database.countType("L2", false)).isZero();
  }

  // Regression: #11975
  @Test
  void yieldOfAnUndeclaredProcedureOutputIsRefused() {
    createInvalidInputGraph();
    assertThatThrownBy(() -> rows("CALL db.labels() YIELD nosuch RETURN nosuch", Map.of()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown procedure output: `nosuch`");
    assertThatThrownBy(() -> rows("CALL db.labels() YIELD label, nosuch AS n RETURN label, n", Map.of()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown procedure output: `nosuch`");
    // standalone CALL
    assertThatThrownBy(() -> rows("CALL db.labels() YIELD nosuch", Map.of()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown procedure output: `nosuch`");
    // inside a subquery body
    assertThatThrownBy(() -> rows("CALL { CALL db.labels() YIELD nosuch RETURN nosuch } RETURN nosuch", Map.of()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown procedure output: `nosuch`");
  }

  // Regression: #11975
  @Test
  void yieldOfDeclaredOutputsIsUnchanged() {
    createInvalidInputGraph();
    assertThat(rows("CALL db.labels() YIELD label RETURN label ORDER BY label", Map.of())).extracting(r -> r.getProperty("label"))
        .containsExactly("L1", "L2");
    assertThat(rows("CALL db.labels() YIELD label AS l RETURN l ORDER BY l", Map.of())).extracting(r -> r.getProperty("l"))
        .containsExactly("L1", "L2");
    assertThat(rows("CALL db.labels() YIELD * RETURN label ORDER BY label", Map.of())).hasSize(2);
  }

  private List<Result> rows(final String statement, final Map<String, Object> parameters) {
    return database.query("opencypher", statement, parameters).stream().toList();
  }

  private void write(final String statement) {
    database.transaction(() -> database.command("opencypher", statement).stream().count());
  }

  private void createInvalidInputGraph() {
    database.transaction(() -> database.command("opencypher", "CREATE (:L1 {name: 'abc'}), (:L2 {name: 'xyz'})"));
  }

  /*
   * Issue #13683: a row of a RETURN that fails to evaluate failed the whole result before any row was delivered, because the step
   * projects a batch of rows into a buffer and an exception from row k dropped the k-1 rows already in it. A streaming executor
   * (Neo4j) hands those out first and fails when the consumer reaches the failing row.
   */
  // Regression: #13683
  /** The reported statement: the first row is 10, the failure comes with the second. */
  @Test
  void theRowsBeforeTheFailingOneAreDeliveredFirst() {
    final ResultSet result = database.query("opencypher", "UNWIND [1, 0, 2] AS x RETURN 10 / x");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("10 / x").longValue()).isEqualTo(10L);

    final Throwable failure = catchThrowable(result::hasNext);
    assertThat(failure).isInstanceOf(ArithmeticErrorException.class).hasMessageContaining("by zero");
    result.close();
  }

  // Regression: #13683
  /** Several rows before the failing one, drained through next() as a driver does. */
  @Test
  void everyRowBeforeTheFailingOneIsDelivered() {
    final ResultSet result = database.query("opencypher",
        "UNWIND range(1, 5) AS x RETURN CASE WHEN x = 4 THEN 1 / 0 ELSE x END AS v");
    final List<Long> seen = new ArrayList<>();

    final Throwable failure = catchThrowable(() -> {
      while (result.hasNext())
        seen.add(result.next().<Number>getProperty("v").longValue());
    });

    assertThat(seen).containsExactly(1L, 2L, 3L);
    assertThat(failure).isInstanceOf(ArithmeticErrorException.class);
    result.close();
  }

  // Regression: #13683
  /** The failure is raised once: a later hasNext() reads the end of the result, it does not rethrow. */
  @Test
  void theFailureIsRaisedOnce() {
    final ResultSet result = database.query("opencypher", "UNWIND [1, 0] AS x RETURN 10 / x");
    assertThat(result.next().<Number>getProperty("10 / x").longValue()).isEqualTo(10L);
    assertThat(catchThrowable(result::hasNext)).isInstanceOf(ArithmeticErrorException.class);
    assertThat(result.hasNext()).isFalse();
    result.close();
  }

  // Regression: #13683
  /** A failure on the very first row has nothing to hold back and is raised as before. */
  @Test
  void aFailureOnTheFirstRowIsRaisedAtOnce() {
    final Throwable failure = catchThrowable(() -> {
      try (final ResultSet result = database.query("opencypher", "UNWIND [0, 1] AS x RETURN 10 / x")) {
        result.hasNext();
      }
    });
    assertThat(failure).isInstanceOf(ArithmeticErrorException.class);
  }

  // Regression: #13683
  /** A result without a failing row is untouched, DISTINCT included. */
  @Test
  void aResultWithoutAFailingRowIsUnchanged() {
    try (final ResultSet result = database.query("opencypher", "UNWIND [1, 2, 2, 3] AS x RETURN DISTINCT 10 / x AS v")) {
      final List<Long> seen = new ArrayList<>();
      while (result.hasNext())
        seen.add(result.next().<Number>getProperty("v").longValue());
      assertThat(seen).containsExactly(10L, 5L, 3L);
    }
  }

  // Regression: #13683
  /** A RETURN DISTINCT hands out its rows before the failing one as well, and stays closed after the failure. */
  @Test
  void aDistinctReturnDeliversTheRowsBeforeTheFailingOne() {
    final ResultSet result = database.query("opencypher", "UNWIND [1, 1, 2, 0, 5] AS x RETURN DISTINCT 10 / x AS v");
    final List<Long> seen = new ArrayList<>();
    final Throwable failure = catchThrowable(() -> {
      while (result.hasNext())
        seen.add(result.next().<Number>getProperty("v").longValue());
    });
    assertThat(seen).containsExactly(10L, 5L);
    assertThat(failure).isInstanceOf(ArithmeticErrorException.class);
    assertThat(result.hasNext()).isFalse();
    result.close();
  }

  // Regression: #13683
  /** The failing row is computed by a WITH: the rows the WITH projected before it reach the RETURN first. */
  @Test
  void aFailingWithDeliversTheRowsBeforeTheFailingOne() {
    assertRowsThenFailure("UNWIND [1, 0, 2] AS x WITH 10 / x AS y RETURN y", "y", 10L);
  }

  // Regression: #13683
  /** The failing row is the WHERE of a WITH: the rows that passed before it reach the RETURN first. */
  @Test
  void aFailingWhereDeliversTheRowsBeforeTheFailingOne() {
    assertRowsThenFailure("UNWIND [1, 0, 2] AS x WITH x WHERE 10 / x > 0 RETURN x", "x", 1L);
  }

  // Regression: #13683
  /** The failing row is the list of an UNWIND: the rows unwound from the input rows before it reach the RETURN first. */
  @Test
  void aFailingUnwindListDeliversTheRowsBeforeTheFailingOne() {
    assertRowsThenFailure("UNWIND [1, 0, 2] AS x UNWIND [10 / x] AS y RETURN y", "y", 10L);
  }

  private void assertRowsThenFailure(final String query, final String column, final Long... expectedRows) {
    final ResultSet result = database.query("opencypher", query);
    final List<Long> seen = new ArrayList<>();
    final Throwable failure = catchThrowable(() -> {
      while (result.hasNext())
        seen.add(result.next().<Number>getProperty(column).longValue());
    });
    assertThat(seen).containsExactly(expectedRows);
    assertThat(failure).isInstanceOf(ArithmeticErrorException.class).hasMessageContaining("by zero");
    assertThat(result.hasNext()).isFalse();
    result.close();
  }
}
