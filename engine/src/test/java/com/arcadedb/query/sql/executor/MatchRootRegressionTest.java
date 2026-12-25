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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for the root node of a SQL MATCH: written without a type it ranges over every vertex type, and a user who may
 * not read one of them is refused rather than answered with part of the graph; a {@code where:} reading {@code $currentMatch}
 * on the root matches as it does on a node reached through a hop.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class MatchRootRegressionTest {
  /**
   * Regression test for #12743: a SQL MATCH whose root node has no {@code type:} (and no {@code rid:}) failed with a bare
   * {@link UnsupportedOperationException} from the root SELECT, which had no target. The root now walks every vertex, as an
   * unlabelled openCypher {@code MATCH (n)} does: each vertex once (a subtype, even one with two vertex supertypes, is not
   * visited twice), and no document or edge record.
   */
  @Nested
  class RootWithoutType extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("MA");
        database.getSchema().createVertexType("MB").addSuperType("MA");
        database.getSchema().createVertexType("MC");
        // TWO VERTEX SUPERTYPES: A POLYMORPHIC SCAN OF EACH WOULD VISIT ITS VERTICES TWICE
        database.getSchema().createVertexType("MD").addSuperType("MB").addSuperType("MC");
        database.getSchema().getType("MA").createProperty("k", Integer.class);
        database.getSchema().getType("MA").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
        database.getSchema().createEdgeType("MR");
        database.getSchema().createEdgeType("MS");
        database.getSchema().createDocumentType("Doc");

        database.command("opencypher", """
            CREATE (a:MA {id: 1, k: 1}), (b:MB {id: 2, k: 1}), (c:MC {id: 3, k: 2}), (d:MD {id: 4, k: 1}), (:MC {id: 5})
            CREATE (a)-[:MR]->(b), (b)-[:MR]->(c), (c)-[:MS]->(a), (d)-[:MR]->(a)""");
        database.command("sql", "INSERT INTO Doc SET id = 6, k = 1");
      });
    }

    // Regression: #12743
    @Test
    void rootWithoutTypeCountsEveryVertex() {
      assertThat(count("MATCH {as: n0} RETURN count(*) AS c")).isEqualTo(5L).isEqualTo(cypherCount("MATCH (n) RETURN count(*) AS c"));
      assertThat(ids("MATCH {as: n0} RETURN n0.id AS id ORDER BY id")).containsExactly(1, 2, 3, 4, 5);
    }

    // Regression: #12743
    @Test
    void rootWithoutTypeFollowsEdges() {
      assertThat(pairs("MATCH {as: n0}-MR-{as: n1} RETURN n0.id AS a, n1.id AS b ORDER BY a, b"))
          .isEqualTo(cypherPairs("MATCH (n0)-[:MR]-(n1) RETURN n0.id AS a, n1.id AS b ORDER BY a, b"));
      assertThat(count("MATCH {as: n0}-->{as: n1} RETURN count(*) AS c")).isEqualTo(4L)
          .isEqualTo(cypherCount("MATCH (n0)-->(n1) RETURN count(*) AS c"));
      assertThat(count("MATCH {as: n0}.out('MR'){as: n1} RETURN count(*) AS c")).isEqualTo(3L)
          .isEqualTo(cypherCount("MATCH (n0)-[:MR]->(n1) RETURN count(*) AS c"));
    }

    // Regression: #12743
    @Test
    void rootWithoutTypeAppliesItsWhere() {
      // THE DOCUMENT HAS k = 1 TOO, AND MUST NOT BE A CANDIDATE
      assertThat(ids("MATCH {as: n0, where: (k = 1)} RETURN n0.id AS id ORDER BY id")).containsExactly(1, 2, 4);
      assertThat(count("MATCH {as: n0, where: (k = 1)}-MR->{as: n1} RETURN count(*) AS c")).isEqualTo(3L)
          .isEqualTo(cypherCount("MATCH (n0)-[:MR]->(n1) WHERE n0.k = 1 RETURN count(*) AS c"));
    }

    // Regression: #12743
    @Test
    void rootWithoutTypeAnswersNothingWithoutVertexTypes() {
      database.transaction(() -> {
        for (final String type : new String[] { "MR", "MS", "MD", "MB", "MA", "MC" })
          database.command("sql", "DROP TYPE " + type + " UNSAFE");
      });
      assertThat(ids("MATCH {as: n0} RETURN n0.id AS id")).isEmpty();
    }

    // Regression: #12743
    @Test
    void rootWithoutTypeSeesAVertexTypeCreatedAfterTheFirstRun() {
      assertThat(count("MATCH {as: n0} RETURN count(*) AS c")).isEqualTo(5L);
      database.transaction(() -> {
        database.getSchema().createVertexType("ME");
        database.command("sql", "CREATE VERTEX ME SET id = 7");
      });
      assertThat(count("MATCH {as: n0} RETURN count(*) AS c")).isEqualTo(6L);
    }

    // Regression: #12743
    /**
     * An untyped node can now start a pattern, so it is a source the recursive edge that leads to a {@code $depth}-reading
     * target has to wait for (issue #10216): started from the target, the edge is walked backwards and the target's
     * {@code where:} is applied to the root scan, where no traversal has given {@code $depth} a value.
     */
    @Test
    void recursiveEdgeIsWalkedFromItsUntypedSource() {
      final List<String> expected = List.of("1-3", "4-2");
      assertThat(pairs("""
          MATCH {type: MA, as: n0}.out('MR'){as: n1, while: ($depth < 2), where: ($depth = 2)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(expected);
      // THE TARGET IS NAMED FIRST, SO IT IS THE FIRST START THE SCHEDULE CONSIDERS
      assertThat(pairs("""
          MATCH {as: n1}, {as: n0}.out('MR'){as: n1, while: ($depth < 2), where: ($depth = 2)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(expected);
      // A TYPED TARGET WAITS FOR ITS UNTYPED SOURCE TOO: IT USED TO START, FOR WANT OF ANOTHER ROOT. VERTEX 3 IS NOT AN MA
      assertThat(pairs("""
          MATCH {as: n0}.out('MR'){type: MA, as: n1, while: ($depth < 2), where: ($depth = 2)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("4-2"));
    }

    // Regression: #12743
    /**
     * An untyped source whose {@code where:} reads the target through {@code $matched} starts nothing before the target is
     * bound, so the recursive edge must not wait for it: the target is bound first and the source, joined to it, walks the edge
     * forward into it (issue #13415).
     */
    @Test
    void recursiveEdgeDoesNotWaitForAnUntypedSourceThatReadsItsTarget() {
      // VERTEX 3 IS THE ONLY MC REACHED THROUGH MR: FROM 1 (1 -> 2 -> 3) AND FROM 2
      assertThat(pairs("""
          MATCH {as: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("1-3", "2-3"));
    }

    // Regression: #12743
    /**
     * An alias bound by another disjoint sub-pattern is supplied by the outer tuple, so an untyped source that reads it can
     * still start, and the recursive edge waits for it.
     */
    @Test
    void recursiveEdgeWaitsForAnUntypedSourceThatReadsAnotherSubPattern() {
      assertThat(pairs("""
          MATCH {type: MB, as: seed, where: (id = 2)},
                {as: n0, where: (id < $matched.seed.id)}.out('MR'){type: MC, as: n1, while: ($depth < 2), where: ($depth = 2)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("1-3"));
    }

    // Regression: #12743
    /**
     * A SELECT target the planner has no fetch for is a semantic error of the statement (HTTP 400), not a bare
     * {@link UnsupportedOperationException} (HTTP 500), which is what the untyped MATCH root used to reach.
     */
    @Test
    void selectTargetWithNoFetchIsASemanticError() {
      final FromItem empty = new FromItem();
      assertThatThrownBy(() -> planSelectFrom(empty)).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Unsupported target");

      // ONE CHILD THAT IS NOT A $variable: THE OTHER BRANCH THAT USED TO RAISE THE BARE EXCEPTION. THE PLANNER WORKS ON A COPY OF
      // THE TARGET AND FromItem.copy() DOES NOT CARRY THE PARSER CHILDREN, SO THIS ONE KEEPS ITS CHILD ACROSS THE COPY
      final FromItem oneChild = new FromItem() {
        @Override
        public FromItem copy() {
          final FromItem copy = new FromItem();
          copy.jjtAddChild(new Identifier("notAVariable"), 0);
          return copy;
        }
      };
      assertThatThrownBy(() -> planSelectFrom(oneChild)).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Unsupported target");
    }

    private void planSelectFrom(final FromItem item) {
      final FromClause from = new FromClause();
      from.setItem(item);
      final SelectStatement select = new SelectStatement();
      select.setTarget(from);
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      select.createExecutionPlanNoCache(context);
    }

    private long count(final String match) {
      try (final ResultSet rs = database.query("sql", match)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private long cypherCount(final String match) {
      try (final ResultSet rs = database.query("opencypher", match)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private List<Integer> ids(final String match) {
      final List<Integer> result = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", match)) {
        while (rs.hasNext())
          result.add(((Number) rs.next().getProperty("id")).intValue());
      }
      return result;
    }

    private List<String> pairs(final String match) {
      return pairs("sql", match);
    }

    private List<String> cypherPairs(final String match) {
      return pairs("opencypher", match);
    }

    private List<String> pairs(final String language, final String match) {
      final List<String> result = new ArrayList<>();
      try (final ResultSet rs = database.query(language, match)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          result.add(row.getProperty("a") + "-" + row.getProperty("b"));
        }
      }
      return result;
    }
  }

  /**
   * Regression test for #13415: a recursive item ({@code while:}) is walked only forward, so its target waits for its source when
   * the source can be a root. A source with a {@code type:}, a {@code bucket:} or a {@code rid:} counted as one even when its
   * {@code where:} reads the target through {@code $matched}, although it cannot start before the target is bound: the statement
   * answered no rows (later it was refused as a circular dependency), where the same statement with an untyped source, which
   * #12743 already kept out of the roots, answered the matches.
   */
  @Nested
  class SourceReadingItsTargetThroughMatched extends TestHelper {
    // VERTEX 3 IS THE ONLY MC REACHED THROUGH MR WITH A SMALLER id: FROM 1 (1 -> 2 -> 3) AND FROM 2. VERTEX 4 IS AN MD, SO BOTH AN MA
    // AND AN MC, BUT NO MC IT REACHES HAS A GREATER id
    private final List<String> expected = List.of("1-3", "2-3");

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("MA");
        database.getSchema().createVertexType("MB").addSuperType("MA");
        database.getSchema().createVertexType("MC");
        database.getSchema().createVertexType("MD").addSuperType("MB").addSuperType("MC");
        database.getSchema().createEdgeType("MR");

        database.command("opencypher", """
            CREATE (a:MA {id: 1}), (b:MB {id: 2}), (c:MC {id: 3}), (d:MD {id: 4})
            CREATE (a)-[:MR]->(b), (b)-[:MR]->(c), (d)-[:MR]->(a)""");
      });
    }

    // Regression: #13415
    @Test
    void untypedSourceAnswersTheMatches() {
      assertThat(pairs("""
          MATCH {as: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(expected);
    }

    // Regression: #13415
    @Test
    void typedSourceAnswersWhatTheUntypedOneDoes() {
      assertThat(pairs("""
          MATCH {type: MA, as: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(expected);
      // THE TARGET NAMED FIRST, SO IT IS THE FIRST START THE SCHEDULE CONSIDERS
      assertThat(pairs("""
          MATCH {type: MC, as: n1}, {type: MA, as: n0, where: (id < $matched.n1.id)}.out('MR'){as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(expected);
      // AN UNTYPED TARGET: EVERY VERTEX REACHED, NOT ONLY THE MCs
      assertThat(pairs("""
          MATCH {type: MA, as: n0, where: (id < $matched.n1.id)}.out('MR'){as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("1-2", "1-3", "2-3"));
    }

    // Regression: #13415
    @Test
    void bucketSourceAnswersTheMatchesOfItsBucket() {
      final String bucket = bucketOf(1);
      assertThat(pairs("""
          MATCH {bucket: %s, as: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""".formatted(bucket))).isEqualTo(List.of("1-3"));
    }

    // Regression: #13415
    @Test
    void ridSourceAnswersTheMatchesOfItsRecord() {
      final String rid = ridOf(1);
      assertThat(pairs("""
          MATCH {rid: %s, as: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 9)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""".formatted(rid))).isEqualTo(List.of("1-3"));
    }

    // Regression: #13415
    /**
     * An alias bound by another disjoint sub-pattern is supplied by the outer tuple, so a typed source that reads it still starts,
     * and the recursive edge, whose target reads {@code $depth}, still waits for it and is walked forward.
     */
    @Test
    void typedSourceThatReadsAnotherSubPatternIsStillWaitedFor() {
      assertThat(pairs("""
          MATCH {type: MB, as: seed, where: (id = 2)},
                {type: MA, as: n0, where: (id < $matched.seed.id)}.out('MR'){type: MC, as: n1, while: ($depth < 2), where: ($depth = 2)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("1-3"));
    }

    // Regression: #13415
    /**
     * A {@code while:} that reads a property is evaluated on the vertices the walk expands from, so the edge is walked forward from
     * the source even when the source reads the target through {@code $matched}: the target is bound first, the source is joined to
     * it and walks into it. Walked backwards from the target, the {@code while:} was evaluated on vertex 3 instead of on 1 and 2, and
     * the untyped source answered no rows as well.
     */
    @Test
    void whileIsEvaluatedFromTheSourceThatReadsTheTarget() {
      // WITHOUT THE $matched READ: FROM 1 AND 2 THE WALK EXPANDS AND REACHES 3, FROM 3 AND 4 IT STOPS AT DEPTH 0
      assertThat(pairs("""
          MATCH {as: n0}.out('MR'){type: MC, as: n1, while: (id < 3)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("1-3", "2-3", "3-3", "4-4"));
      for (final String source : new String[] { "", "type: MA, " })
        assertThat(pairs("""
            MATCH {%sas: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 3)}
            RETURN n0.id AS a, n1.id AS b ORDER BY a, b""".formatted(source))).as(source).isEqualTo(expected);
    }

    // Regression: #13415
    /**
     * The source is fetched again for every row of the target, and the workers of a parallel scan read the records of that row
     * concurrently: every run must answer the same rows. Before, a run in about six answered a part of them.
     */
    @Test
    void correlatedRootAnswersTheSameRowsOnEveryRun() {
      final String match = """
          MATCH {type: MA, as: n0, where: (id < $matched.n1.id)}.out('MR'){type: MC, as: n1, while: (id < 3)}
          RETURN n0.id AS a, n1.id AS b ORDER BY a, b""";
      for (int i = 0; i < 200; i++)
        assertThat(pairs(match)).as("run %d", i).isEqualTo(expected);
    }

    // Regression: #13415
    @Test
    void boundMatchedRowIsAnEnclosingRow() {
      final BasicCommandContext statement = new BasicCommandContext();
      statement.setDatabase(database);
      assertThat(statement.isUnderEnclosingRow()).isFalse();

      final BasicCommandContext perRow = new BasicCommandContext();
      perRow.setDatabase(database);
      perRow.setParent(statement);
      statement.setVariable(MatchBindMatchedStep.MATCHED_VARIABLE, new ResultInternal(database));
      assertThat(statement.isUnderEnclosingRow()).isTrue();
      assertThat(perRow.isUnderEnclosingRow()).isTrue();

      statement.setVariable(MatchBindMatchedStep.MATCHED_VARIABLE, null);
      assertThat(perRow.isUnderEnclosingRow()).isFalse();
    }

    // Regression: #15917
    /**
     * The root of a correlated level with an edge runs two contexts below the one that binds {@code $matched}, and the one in between
     * is the tracking context of the level's result cache: the scan must stay on the thread that holds the row, whose records its
     * workers would otherwise read concurrently, answering no rows once in a while. Asserted on who reads the candidates, the parallel
     * scan (in a worker or on the consumer) or the sequential one, so it depends neither on the interleaving nor on the load.
     */
    @Test
    void correlatedLevelIsNotScannedInParallel() {
      final AtomicInteger parallelReads = new AtomicInteger();
      final AfterRecordReadListener listener = record -> {
        // THE ONE VERTEX THAT IS AN MA AND NOTHING ELSE: ONLY THE SCAN OF THE SOURCE READS IT, THE INDEPENDENT SEED MAY SCAN IN PARALLEL
        if (record instanceof Document document && "MA".equals(document.getTypeName()) && StackWalker.getInstance()
            .walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(ParallelTypeScan.class.getName()))))
          parallelReads.incrementAndGet();
        return record;
      };
      database.getEvents().registerListener(listener);
      try {
        // THE SAME SCAN IN A STATEMENT OF ITS OWN IS PARALLEL, SO THE LISTENER WOULD SEE IT
        try (final ResultSet rs = database.query("sql", "SELECT FROM MA WHERE id < 2")) {
          assertThat(rs.stream().count()).isEqualTo(1);
        }
        assertThat(parallelReads.getAndSet(0)).as("the scan of the type is parallel on its own").isPositive();

        assertThat(pairs("""
            MATCH {type: MB, as: seed, where: (id = 2)},
                  {type: MA, as: n0, where: (id < $matched.seed.id)}.out('MR'){type: MC, as: n1, while: ($depth < 2), where: ($depth = 2)}
            RETURN n0.id AS a, n1.id AS b ORDER BY a, b""")).isEqualTo(List.of("1-3"));
        assertThat(parallelReads.get()).as("the source that reads $matched").isZero();
      } finally {
        database.getEvents().unregisterListener(listener);
      }
    }

    private String ridOf(final int id) {
      try (final ResultSet rs = database.query("sql", "SELECT FROM MA WHERE id = ?", id)) {
        return rs.next().getIdentity().get().toString();
      }
    }

    private String bucketOf(final int id) {
      try (final ResultSet rs = database.query("sql", "SELECT FROM MA WHERE id = ?", id)) {
        return database.getSchema().getBucketById(rs.next().getIdentity().get().getBucketId()).getName();
      }
    }

    private List<String> pairs(final String match) {
      final List<String> result = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", match)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          result.add(row.getProperty("a") + "-" + row.getProperty("b"));
        }
      }
      return result;
    }
  }

  /**
   * The untyped SQL MATCH root of #12743 walks the buckets of every vertex type, so it must read them through the per-bucket gate,
   * as an unlabelled openCypher {@code MATCH (n)} and a {@code SELECT FROM V} do: a user who may not read one vertex type is
   * refused the statement whatever the value its {@code where:} asks for, so the refusal cannot tell whether the denied type holds
   * it, and the answer is never a silent subset that would differ from the openCypher one.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class RootWithoutTypeAcl {
    private static final String PATH = "target/databases/MatchRootWithoutTypeAclTest";

    private DatabaseFactory factory;
    private Database        database;

    @BeforeEach
    void setUp() {
      factory = new DatabaseFactory(PATH).setSecurity(db -> {
      });
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        for (final String name : new String[] { "Open", "Secret" }) {
          final VertexType type = database.getSchema().createVertexType(name);
          type.createProperty("uuid", String.class);
          type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "uuid");
        }
        database.command("opencypher", "CREATE (:Open {uuid: 'open-1'}), (:Secret {uuid: 'secret-1'})");
      });
    }

    @AfterEach
    void tearDown() {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
      factory.close();
    }

    // Regression: #12743
    @Test
    void aVertexTypeTheUserMayNotReadRefusesTheUntypedRoot() {
      deny("Secret");

      assertThat(catchThrowable(() -> drain("sql", "MATCH {as: n} RETURN n.uuid AS uuid", null))).isInstanceOf(SecurityException.class);
      for (final String value : new String[] { "open-1", "secret-1", "nobody" }) {
        assertThat(catchThrowable(() -> drain("sql", "MATCH {as: n, where: (uuid = :u)} RETURN n.uuid AS uuid", value)))
            .as("the value %s: a denied type refuses the statement, it does not tell whether it holds the value", value)
            .isInstanceOf(SecurityException.class);
        // THE SAME ANSWER AS THE UNLABELLED openCypher NODE
        assertThat(catchThrowable(() -> drain("opencypher", "MATCH (n) WHERE n.uuid = $u RETURN n.uuid AS uuid", value)))
            .as("the value %s", value).isInstanceOf(SecurityException.class);
      }
    }

    // Regression: #12743
    @Test
    void aUserWhoMayReadEveryVertexTypeIsAnswered() {
      deny();

      assertThat(drain("sql", "MATCH {as: n} RETURN n.uuid AS uuid", null)).isEqualTo(2);
      assertThat(drain("sql", "MATCH {as: n, where: (uuid = :u)} RETURN n.uuid AS uuid", "secret-1")).isEqualTo(1);
      assertThat(drain("sql", "MATCH {as: n, where: (uuid = :u)} RETURN n.uuid AS uuid", "nobody")).isZero();
    }

    private int drain(final String language, final String query, final String value) {
      final Map<String, Object> params = new HashMap<>();
      if (value != null)
        params.put("u", value);
      int rows = 0;
      try (final ResultSet rs = database.query(language, query, params)) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      return rows;
    }

    /** Denies the read of every record of the types, and grants everything else. */
    private void deny(final String... typeNames) {
      final Set<Integer> deniedBucketIds = new HashSet<>();
      for (final String typeName : typeNames)
        deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));

      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
        @Override
        public String getName() {
          return "restricted";
        }

        @Override
        public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
          return true;
        }

        @Override
        public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
          return !deniedBucketIds.contains(fileId);
        }

        @Override
        public boolean requestAccessOnType(final String typeName, final ACCESS access) {
          return true;
        }

        @Override
        public long getResultSetLimit() {
          return -1L;
        }

        @Override
        public long getReadTimeout() {
          return -1L;
        }
      });
    }
  }

  /**
   * Regression test for #12949: a SQL MATCH node that is the root of the pattern, and whose {@code where:} reads
   * {@code $currentMatch}, never matched. The root is fetched by a SELECT built from the node, in which nothing bound
   * {@code $currentMatch}, so {@code $currentMatch.c = 2} was {@code null = 2}. The same {@code where:} on a node reached through a
   * hop worked, because the traversers bind the variable to the candidate.
   * <p>
   * Each case runs on a graph small enough for the planner to prefetch the root (fewer than 100 records) and on one too big for that,
   * so the root is fetched by the plan of the single-node pattern or of the edge pattern instead.
   */
  @Nested
  class RootCurrentMatch {
    abstract static class Cases extends TestHelper {
      abstract int fillers();

      /** {@code V{id:0,c:1} -A-> V{id:1,c:2}}, plus {@link #fillers()} isolated vertices with {@code c = 0} and a negative id. */
      @Override
      protected void beginTest() {
        database.getSchema().createVertexType("V").createProperty("id", Integer.class).createIndex(Schema.INDEX_TYPE.LSM_TREE, true);
        database.getSchema().createEdgeType("A");
        final int fillers = fillers();
        database.transaction(() -> {
          final MutableVertex v0 = database.newVertex("V").set("id", 0).set("c", 1).save();
          final MutableVertex v1 = database.newVertex("V").set("id", 1).set("c", 2).save();
          v0.newEdge("A", v1).save();
          for (int i = 0; i < fillers; i++)
            database.newVertex("V").set("id", -1 - i).set("c", 0).save();
        });
      }

      // Regression: #12949
      @Test
      void aPlainWhereOnTheRootStillMatches() {
        assertThat(rows("MATCH {type:V, as:a, where:(c = 2)} RETURN a.id AS a")).containsExactly("1");
      }

      // Regression: #12949
      @Test
      void currentMatchOnTheRootOfASingleNodePattern() {
        assertThat(rows("MATCH {type:V, as:a, where:($currentMatch.c = 2)} RETURN a.id AS a")).containsExactly("1");
      }

      // Regression: #12949
      @Test
      void currentMatchOnTheRootOfAnEdgePattern() {
        assertThat(rows("MATCH {type:V, as:a, where:($currentMatch.c = 1)}.out('A'){as:b} RETURN a.id AS a, b.id AS b"))
            .containsExactly("0,1");
      }

      // Regression: #12949
      @Test
      void currentMatchOnTheRootAndOnTheHopTarget() {
        assertThat(rows(
            "MATCH {type:V, as:a, where:($currentMatch.c = 1)}.out('A'){as:b, where:($currentMatch.c = 2)} RETURN a.id AS a, b.id AS b"))
            .containsExactly("0,1");
        assertThat(rows(
            "MATCH {type:V, as:a, where:($currentMatch.c = 1)}.out('A'){as:b, where:($currentMatch.c = 1)} RETURN a.id AS a, b.id AS b"))
            .isEmpty();
      }

      // Regression: #12949
      @Test
      void currentMatchOnAHopTargetIsUnchanged() {
        assertThat(rows("MATCH {type:V, as:a}.out('A'){as:b, where:($currentMatch.c = 2)} RETURN a.id AS a, b.id AS b"))
            .containsExactly("0,1");
      }

      // Regression: #12949
      @Test
      void currentMatchOnTheRootReachedBackward() {
        // b is the cheaper root (its where: is an indexed equality), so a is reached from b through the reverse traverser
        assertThat(rows(
            "MATCH {type:V, as:a, where:($currentMatch.c = 1)}.out('A'){type:V, as:b, where:(id = 1)} RETURN a.id AS a, b.id AS b"))
            .containsExactly("0,1");
      }

      // Regression: #12949
      @Test
      void currentMatchNextToAnIndexedConjunct() {
        assertThat(rows("MATCH {type:V, as:a, where:(id = 1 AND $currentMatch.c = 2)} RETURN a.id AS a")).containsExactly("1");
        assertThat(rows("MATCH {type:V, as:a, where:(id = 1 AND $currentMatch.c = 1)} RETURN a.id AS a")).isEmpty();
        assertThat(rows("MATCH {type:V, as:a, where:(id = 0 AND $currentMatch.c = 1)}.out('A'){as:b} RETURN a.id AS a, b.id AS b"))
            .containsExactly("0,1");
      }

      // Regression: #12949
      @Test
      void currentMatchInsideADisjunction() {
        assertThat(rows("MATCH {type:V, as:a, where:($currentMatch.c = 2 OR id = 0)} RETURN a.id AS a ORDER BY a"))
            .containsExactly("0", "1");
        assertThat(rows("MATCH {type:V, as:a, where:(not ($currentMatch.c <> 2))} RETURN a.id AS a")).containsExactly("1");
      }

      // Regression: #12949
      @Test
      void currentMatchReadThroughAMethodOfTheRecord() {
        assertThat(rows("MATCH {type:V, as:a, where:($currentMatch.out('A').size() > 0)} RETURN a.id AS a")).containsExactly("0");
        assertThat(rows("MATCH {type:V, as:a, where:($currentMatch.@rid = @rid AND c > 0)} RETURN a.id AS a ORDER BY a"))
            .containsExactly("0", "1");
      }

      // Regression: #12949
      @Test
      void currentMatchOnARootFetchedByRid() {
        final String rid;
        try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM V WHERE id = 1")) {
          rid = rs.next().getProperty("rid").toString();
        }
        assertThat(rows("MATCH {type:V, rid:" + rid + ", as:a, where:($currentMatch.c = 2)} RETURN a.id AS a")).containsExactly("1");
        assertThat(rows("MATCH {type:V, rid:" + rid + ", as:a, where:($currentMatch.c = 1)} RETURN a.id AS a")).isEmpty();
      }

      // Regression: #12949
      @Test
      void currentMatchOnTheRootOfASecondDisjointPattern() {
        assertThat(rows(
            "MATCH {type:V, as:a, where:($currentMatch.c = 1)}, {type:V, as:b, where:($currentMatch.c = 2)} RETURN a.id AS a, b.id AS b"))
            .containsExactly("0,1");
      }

      // Regression: #12949
      @Test
      void currentMatchComparedWithAParameterOnACachedPlan() {
        // THE SAME STATEMENT TEXT, SO THE SECOND RUN IS SERVED FROM THE CACHED PLAN: THE STEP MUST READ THE PARAMETER OF ITS OWN RUN
        final String match = "MATCH {type:V, as:a, where:($currentMatch.c = :c)} RETURN a.id AS a";
        for (int run = 0; run < 3; run++) {
          assertThat(rowsWith(match, 2)).containsExactly("1");
          assertThat(rowsWith(match, 1)).containsExactly("0");
          assertThat(rowsWith(match, 7)).isEmpty();
        }
      }

      // Regression: #12949
      @Test
      void currentMatchIsRestoredAfterTheRootIsFetched() {
        // THE VARIABLE IS UNBOUND OUTSIDE OF A NODE: THE RETURN DOES NOT SEE THE LAST CANDIDATE OF THE ROOT
        assertThat(rows("MATCH {type:V, as:a, where:($currentMatch.c = 2)} RETURN a.id AS a, $currentMatch AS cm")).containsExactly("1,null");
      }

      List<String> rows(final String match) {
        try (final ResultSet rs = database.query("sql", match)) {
          return rows(rs);
        }
      }

      List<String> rowsWith(final String match, final Object c) {
        try (final ResultSet rs = database.query("sql", match, Map.of("c", c))) {
          return rows(rs);
        }
      }

      private List<String> rows(final ResultSet rs) {
        final List<String> out = new ArrayList<>();
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder sb = new StringBuilder();
          for (final String name : row.getPropertyNames()) {
            if (!sb.isEmpty())
              sb.append(',');
            sb.append((Object) row.getProperty(name));
          }
          out.add(sb.toString());
        }
        return out;
      }
    }

    /** Two vertices: the planner prefetches every root. */
    @Nested
    class Prefetched extends Cases {
      @Override
      int fillers() {
        return 0;
      }
    }

    /** Too many vertices to prefetch: the root is fetched by the plan of its pattern. */
    @Nested
    class FetchedByThePattern extends Cases {
      @Override
      int fillers() {
        return 300;
      }

      // Regression: #12949
      @Test
      void theIndexedConjunctStillServesTheFetch() {
        final String plan;
        try (final ResultSet rs = database.query("sql", "EXPLAIN MATCH {type:V, as:a, where:(id = 1 AND $currentMatch.c = 2)} RETURN a.id AS a")) {
          plan = rs.next().getProperty("executionPlanAsString");
        }
        assertThat(plan).contains("FETCH FROM INDEX");
      }
    }
  }

  /**
   * When the typed source of an {@code outE().inV()} (or {@code inE().outV()}, {@code bothE().bothV()}) hop reads its untyped target through
   * {@code $matched}, the source cannot start the pattern, and the planner took the next dependency-free node in pattern order: the untyped node
   * between the two hops. An untyped root scans the vertex buckets (#12743), and that node only ever binds an edge, so the MATCH answered no rows.
   * The vertex at the other end now starts it.
   */
  // Regression: #14712
  @Nested
  class EdgeNodeIsNotTheRoot extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("V");
        database.getSchema().createEdgeType("F");
        database.command("sql", "CREATE VERTEX V SET k = 1");
        database.command("sql", "CREATE VERTEX V SET k = 2");
        database.command("sql", "CREATE EDGE F FROM (SELECT FROM V WHERE k = 1) TO (SELECT FROM V WHERE k = 2) SET i = 7");
      });
    }

    @Test
    void anonymousEdgeNodeIsNotTheRoot() {
      assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.outE('F').inV(){as:w} RETURN v.k AS a, w.k AS b"))
          .containsExactly("1-2");
    }

    @Test
    void namedEdgeNodeIsNotTheRoot() {
      assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.outE('F'){as:e}.inV(){as:w} RETURN v.k AS a, e.i AS b, w.k AS c"))
          .containsExactly("1-7-2");
    }

    @Test
    void incomingEdgeNodeIsNotTheRoot() {
      assertThat(rows("MATCH {type:V, as:v, where:(k > $matched.w.k)}.inE('F').outV(){as:w} RETURN v.k AS a, w.k AS b"))
          .containsExactly("2-1");
    }

    @Test
    void bothEdgeNodeIsNotTheRoot() {
      assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.bothE('F').bothV(){as:w} RETURN v.k AS a, w.k AS b"))
          .containsExactly("1-2");
    }

    @Test
    void shapesThatAlreadyWorkedAreUnchanged() {
      assertThat(rows("MATCH {type:V, as:v}.outE('F').inV(){as:w, where:(k > $matched.v.k)} RETURN v.k AS a, w.k AS b"))
          .containsExactly("1-2");
      assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.out('F'){as:w} RETURN v.k AS a, w.k AS b"))
          .containsExactly("1-2");
      assertThat(rows("MATCH {type:V, as:v, where:(k < $matched.w.k)}.outE('F').inV(){as:w, type:V} RETURN v.k AS a, w.k AS b"))
          .containsExactly("1-2");
      assertThat(rows("MATCH {as:w}.inE('F'){as:e} RETURN e.i AS a, w.k AS b")).containsExactly("7-2");
    }

    /**
     * An untyped node written as the source of {@code inV()} is a vertex by the #12743 rule: it is not the target of an edge hop,
     * so it may still start the pattern, and a vertex has no {@code inV()}.
     */
    @Test
    void untypedSourceOfAVertexHopIsStillAVertex() {
      assertThat(rows("MATCH {as:e, where:(i = 7)}.inV(){as:w} RETURN e.i AS a, w.k AS b")).isEmpty();
      assertThat(rows("MATCH {as:e}.inV(){as:w, where:(k = 2)} RETURN e.i AS a, w.k AS b")).isEmpty();
    }

    private List<String> rows(final String match) {
      final List<String> result = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", match)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder line = new StringBuilder();
          for (final String column : new String[] { "a", "b", "c" })
            if (row.hasProperty(column)) {
              if (!line.isEmpty())
                line.append('-');
              line.append(row.<Object>getProperty(column));
            }
          result.add(line.toString());
        }
      }
      return result;
    }
  }
}
