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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for schema constraints checked by openCypher writes: NOTNULL properties written with a null and
 * existence constraints satisfied by a SET of the same statement.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherWriteConstraintRegressionTest {
  /**
   * Issue #13227: a null written through openCypher to a NOTNULL property was accepted, because openCypher never stores a null
   * (it removes the property, or leaves it out of a record it creates) and the NOTNULL rule of the validator is read from the
   * presence of the property. SQL refuses the same write with "cannot be null". Every write form below is refused the same way
   * now, and leaves the stored state as it was.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class NotNullNullWrite extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE T");
      database.command("sql", "CREATE EDGE TYPE R");
      database.command("sql", "CREATE PROPERTY T.id STRING");
      database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
      database.command("sql", "CREATE PROPERTY T.nn STRING (notnull true)");
      database.command("sql", "CREATE PROPERTY R.nn STRING (notnull true)");
      database.command("sql", "CREATE VERTEX TYPE U");
      database.command("sql", "CREATE PROPERTY U.nn STRING (notnull true)");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO T SET id = 'a', nn = 'x'");
        database.command("sql", "INSERT INTO T SET id = 'b', nn = 'y'");
        database.command("sql",
            "CREATE EDGE R FROM (SELECT FROM T WHERE id = 'a') TO (SELECT FROM T WHERE id = 'b') SET nn = 'z'");
      });
    }

    static Stream<Arguments> nullWrites() {
      return Stream.of(
          // single-property forms
          Arguments.of("MATCH (n:T {id:'a'}) SET n.nn = null", false),
          Arguments.of("UNWIND $rows AS row MATCH (n:T {id: row.id}) SET n.nn = row.v", false),
          Arguments.of("MERGE (n:T {id:'a'}) ON MATCH SET n.nn = null", false),
          Arguments.of("MATCH (n:T {id:'a'}) FOREACH (_ IN [1] | SET n.nn = null)", false),
          Arguments.of("MATCH (n:T {id:'a'}) SET n['nn'] = null", false),
          Arguments.of("MATCH (n:T {id:'a'}) SET (CASE WHEN true THEN n END).nn = null", false),
          // map forms
          Arguments.of("MATCH (n:T {id:'a'}) SET n += {nn: null}", false),
          Arguments.of("MATCH (n:T {id:'a'}) SET n += $m", false),
          Arguments.of("MATCH (n:T {id:'a'}) SET n = {id: 'a', nn: null}", false),
          Arguments.of("MATCH (n:T {id:'a'}) SET n = $m", false),
          Arguments.of("UNWIND $rows AS row MATCH (n:T {id: row.id}) SET n += row.props", false),
          Arguments.of("UNWIND $rows AS row MATCH (n:T {id: row.id}) SET n = row.props", false),
          Arguments.of("UNWIND $rows AS row MERGE (n:T {id: row.id}) SET n += row.props", false),
          Arguments.of("MERGE (n:T {id:'a'}) ON MATCH SET n += $m", false),
          Arguments.of("MERGE (n:T {id:'a'}) ON MATCH SET n = $m", false),
          Arguments.of("MATCH (n:T {id:'a'}) FOREACH (_ IN [1] | SET n += $m)", false),
          Arguments.of("UNWIND $rows AS row MERGE (n:T {id: row.id}) WITH n, row "
              + "FOREACH (_ IN CASE WHEN true THEN [1] ELSE [] END | SET n += row.props)", false),
          // an earlier item of the clause must not be written either
          Arguments.of("MATCH (n:T {id:'a'}), (m:T {id:'b'}) SET m.nn = 'changed', n += {nn: null}", false),
          // create forms
          Arguments.of("CREATE (n:T {id:'c', nn: null})", true),
          Arguments.of("CREATE (n:T $m)", true),
          Arguments.of("CREATE (n:T {id:'c'}) SET n.nn = null", true),
          Arguments.of("CREATE (n:T) SET n += $m", true),
          Arguments.of("CREATE (n:T) SET n = $m", true),
          Arguments.of("UNWIND $rows AS row CREATE (n:T {id: row.id, nn: row.v})", true),
          Arguments.of("UNWIND $rows AS row CREATE (n:T) SET n += row.props", true),
          Arguments.of("MERGE (n:T {id:'c'}) ON CREATE SET n.nn = null", true),
          Arguments.of("MERGE (n:T {id:'c'}) ON CREATE SET n += $m", true),
          // relationships
          Arguments.of("MATCH ()-[r:R]->() SET r.nn = null", false),
          Arguments.of("MATCH ()-[r:R]->() SET r += {nn: null}", false),
          Arguments.of("MATCH ()-[r:R]->() SET r = {nn: null}", false),
          Arguments.of("CREATE (:T {id:'e1'})-[:R {nn: null}]->(:T {id:'e2'})", true),
          Arguments.of("CREATE (:T {id:'e1'})-[:R $m]->(:T {id:'e2'})", true),
          Arguments.of("MATCH (a:T {id:'a'}), (b:T {id:'b'}) CREATE (a)-[:R {nn: $v}]->(b)", false),
          Arguments.of("MATCH (a:T {id:'a'}), (b:T {id:'b'}) MERGE (a)-[r:R {k: 1}]->(b) ON CREATE SET r += $m", false),
          // the label written by the same clause moves the node to a type with a NOTNULL property
          Arguments.of("CREATE (n:V {id:'c'}) WITH n SET n:U, n.nn = null", true));
    }

    // Regression: #13227
    @ParameterizedTest(name = "{0}")
    @MethodSource("nullWrites")
    void aNullWrittenToANotNullPropertyIsRefused(final String statement, final boolean create) {
      final String before = state();

      final Throwable thrown = catchThrowable(() -> run(statement, params(create)));

      assertThat(thrown).as("statement accepted a null for a NOTNULL property").isNotNull();
      assertThat(rootValidation(thrown)).as("refusal %s", thrown).isNotNull();
      assertThat(rootValidation(thrown).getMessage()).contains("cannot be null");
      assertThat(state()).isEqualTo(before);
    }

    // Regression: #13227
    @Test
    void sqlRefusesTheSameNull() {
      final Throwable thrown = catchThrowable(
          () -> database.transaction(() -> database.command("sql", "UPDATE T SET nn = null WHERE id = 'a'")));
      assertThat(rootValidation(thrown)).isNotNull();
      assertThat(rootValidation(thrown).getMessage()).contains("cannot be null");
    }

    // Regression: #13227
    /** A removal is not a null write (#13039): REMOVE and the keys SET n = map leaves out stay accepted. */
    @Test
    void removalsStayAccepted() {
      run("MATCH (n:T {id:'a'}) REMOVE n.nn", Map.of());
      run("MATCH (n:T {id:'b'}) SET n = {id: 'b'}", Map.of());
      run("MATCH ()-[r:R]->() SET r = {other: 1}", Map.of());
      assertThat(state()).isEqualTo("a:<absent> b:<absent> R:<absent>");
    }

    // Regression: #13227
    /** A null for a property that is not NOTNULL keeps the openCypher meaning: it removes the property, or is not stored. */
    @Test
    void aNullForAnUnconstrainedPropertyIsStillARemoval() {
      run("MATCH (n:T {id:'a'}) SET n += {free: 1}", Map.of());
      run("MATCH (n:T {id:'a'}) SET n += {free: null}", Map.of());
      run("CREATE (n:T {id:'c', nn: 'w', free: null})", Map.of());
      try (final ResultSet rs = database.query("sql", "SELECT FROM T WHERE id IN ['a', 'c']")) {
        while (rs.hasNext())
          assertThat(rs.next().getPropertyNames()).doesNotContain("free");
      }
    }

    // Regression: #13227
    /** A non-null value for the NOTNULL property is still written by every map form. */
    @Test
    void nonNullValuesAreStillWritten() {
      run("MATCH (n:T {id:'a'}) SET n += {nn: 'p'}", Map.of());
      run("MATCH (n:T {id:'b'}) SET n = {id: 'b', nn: 'q'}", Map.of());
      run("MATCH ()-[r:R]->() SET r += {nn: 's'}", Map.of());
      assertThat(state()).isEqualTo("a:p b:q R:s");
    }

    private void run(final String statement, final Map<String, Object> params) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement, params)) {
          while (rs.hasNext())
            rs.next();
        }
      });
    }

    private static Map<String, Object> params(final boolean create) {
      final String id = create ? "c" : "a";
      final Map<String, Object> props = new LinkedHashMap<>();
      props.put("id", id);
      props.put("nn", null);
      final Map<String, Object> row = new LinkedHashMap<>();
      row.put("id", id);
      row.put("v", null);
      row.put("props", props);
      final Map<String, Object> params = new LinkedHashMap<>();
      params.put("m", props);
      params.put("rows", List.of(row));
      params.put("v", null);
      return params;
    }

    private String state() {
      final StringBuilder sb = new StringBuilder();
      try (final ResultSet rs = database.query("sql", "SELECT FROM V ORDER BY id")) {
        while (rs.hasNext())
          sb.append(rs.next().getIdentity().get()).append(' ');
      } catch (final Exception ignored) {
        // type V does not exist yet
      }
      for (final String type : List.of("T", "U")) {
        try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " ORDER BY id")) {
          while (rs.hasNext()) {
            final Result r = rs.next();
            sb.append(r.<Object>getProperty("id")).append(':').append(nn(r)).append(' ');
          }
        }
      }
      try (final ResultSet rs = database.query("sql", "SELECT FROM R")) {
        while (rs.hasNext())
          sb.append("R:").append(nn(rs.next())).append(' ');
      }
      return sb.toString().trim();
    }

    private static Object nn(final Result r) {
      return r.getPropertyNames().contains("nn") ? r.getProperty("nn") : "<absent>";
    }

    private static ValidationException rootValidation(Throwable t) {
      while (t != null) {
        if (t instanceof ValidationException v)
          return v;
        t = t.getCause();
      }
      return null;
    }
  }

  /**
   * Regression for issue #7945: an existence constraint ({@code REQUIRE n.prop IS NOT NULL}, which ArcadeDB models as
   * a MANDATORY property) was enforced the instant {@code MERGE}/{@code CREATE} wrote the node, before the {@code SET}
   * of the very same statement had supplied the property. That made the constraint unusable with
   * {@code MERGE (n:L {id: $id}) SET n.prop = $v}, the standard openCypher upsert - which is exactly how Neo4j, the
   * reference implementation, is used, and Neo4j accepts it because existence constraints are enforced once the write
   * has fully applied.
   * <p>
   * The tests below pin both halves: the deferral itself, and the fact that nothing else about the constraint moved -
   * a statement that never supplies the property still fails and still leaves no record behind, and a write that is
   * not part of the statement that created the record is validated as eagerly as it always was.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ExistenceConstraintWithSet {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/issue-7945");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("cypher", "CREATE CONSTRAINT rec_org_exists IF NOT EXISTS FOR (n:Record) REQUIRE n.orgId IS NOT NULL");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #7945
    @Test
    void mergeThenSetPopulatesTheRequiredProperty() {
      try (final ResultSet rs = database.command("cypher", "MERGE (n:Record {id: $id}) SET n.orgId = $orgId RETURN n.orgId AS o",
          Map.of("id", "r1", "orgId", "org-1"))) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("o")).isEqualTo("org-1");
      }
      assertThat(countRecords()).isEqualTo(1);
    }

    // Regression: #7945
    @Test
    void createThenSetPopulatesTheRequiredProperty() {
      try (final ResultSet rs = database.command("cypher", "CREATE (n:Record {id: $id}) SET n.orgId = $orgId RETURN n.orgId AS o",
          Map.of("id", "r2", "orgId", "org-2"))) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("o")).isEqualTo("org-2");
      }
      assertThat(countRecords()).isEqualTo(1);
    }

    // Regression: #7945
    /**
     * The upsert run twice: the second run takes the MATCH branch, which never creates and so never defers.
     */
    @Test
    void theUpsertIsIdempotent() {
      for (int i = 0; i < 2; i++)
        database.command("cypher", "MERGE (n:Record {id: $id}) SET n.orgId = $orgId",
            Map.of("id", "r3", "orgId", "org-" + i)).close();

      assertThat(countRecords()).isEqualTo(1);
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record {id: 'r3'}) RETURN n.orgId AS o")) {
        assertThat(rs.next().<String>getProperty("o")).isEqualTo("org-1");
      }
    }

    // Regression: #7945
    /**
     * A property the constraint requires may be supplied by any clause of the statement, not only by one that
     * immediately follows the creation.
     */
    @Test
    void aLaterClauseMaySupplyTheProperty() {
      database.command("cypher", "MERGE (n:Record {id: $id}) SET n.name = 'first' SET n.orgId = $orgId",
          Map.of("id", "r4", "orgId", "org-4")).close();

      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record {id: 'r4'}) RETURN n.orgId AS o, n.name AS n")) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("o")).isEqualTo("org-4");
        assertThat(row.<String>getProperty("n")).isEqualTo("first");
      }
    }

    // Regression: #7945
    /**
     * The constraint is deferred, not dropped: a statement that ends without supplying the property still fails, and
     * the provisional record it created is taken back rather than left behind for good - a record that violates its
     * own type's constraints could not be updated afterwards either.
     */
    @Test
    void aStatementThatNeverSuppliesThePropertyStillFailsAndLeavesNothingBehind() {
      assertThatThrownBy(() -> database.command("cypher", "CREATE (n:Record {id: $id})", Map.of("id", "r5")))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class)
          .hasMessageContaining("orgId");

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    @Test
    void aMergeThatNeverSuppliesThePropertyStillFailsAndLeavesNothingBehind() {
      assertThatThrownBy(() -> database.command("cypher", "MERGE (n:Record {id: $id})", Map.of("id", "r6")))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class)
          .hasMessageContaining("orgId");

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * Once a clause of the statement has supplied the property, the record is no longer provisional: a later clause
     * clearing it again is an ordinary write that leaves a complete record incomplete, and fails where any such write
     * does - at the write. The statement is one transaction, so nothing of it survives (issue #10190: the earlier clauses
     * used to, each write step committing its own transaction).
     */
    @Test
    void clearingThePropertyAgainLaterInTheStatementFailsAtTheWrite() {
      assertThatThrownBy(() -> database.command("cypher", "CREATE (n:Record {id: $id}) SET n.orgId = 'x' SET n.orgId = null",
          Map.of("id", "r7")))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class);

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * A statement that fails before ever completing the record it created takes that record back: the creation was
     * provisional, and nothing that never satisfied its existence constraints outlives the statement that wrote it.
     */
    @Test
    void aStatementThatFailsWhileTheRecordIsStillProvisionalTakesItBack() {
      assertThatThrownBy(() -> database.command("cypher", "CREATE (n:Record {id: $id}) SET n.orgId = 1 / 0",
          Map.of("id", "r11")))
          .isInstanceOf(CommandExecutionException.class);

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * A record this statement did not create is a complete write of its own: clearing a required property on it fails
     * where it always did, at the write, and the earlier value survives.
     */
    @Test
    void clearingTheRequiredPropertyOfAnExistingRecordStillFailsEagerly() {
      database.command("cypher", "CREATE (n:Record {id: 'r8', orgId: 'org-8'})").close();

      assertThatThrownBy(() -> database.command("cypher", "MATCH (n:Record {id: 'r8'}) SET n.orgId = null"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class);

      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record {id: 'r8'}) RETURN n.orgId AS o")) {
        assertThat(rs.next().<String>getProperty("o")).isEqualTo("org-8");
      }
    }

    // Regression: #7945
    /**
     * The deferral belongs to the openCypher statement that opened it, and to nothing else: the SQL engine and the
     * record API validate at the write, as they always have.
     */
    @Test
    void theRecordApiStillValidatesEagerly() {
      assertThatThrownBy(() -> database.transaction(() -> database.newVertex("Record").set("id", "r9").save()))
          .isInstanceOf(ValidationException.class);

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    @Test
    void theSqlEngineStillValidatesEagerly() {
      assertThatThrownBy(() -> database.command("sql", "INSERT INTO Record SET id = 'r10'"))
          .isInstanceOf(ValidationException.class);

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * A whole path is one provisional region - the vertices and the relationship between them - so a statement that
     * completes only one side must not leave the other half of a freshly created path behind. Deleting the vertex
     * goes through the ordinary delete, which detaches its edges, so what survives is a consistent graph rather than
     * a dangling relationship.
     */
    @Test
    void aPathWhoseVertexIsNeverCompletedLeavesNoHalfOfItBehind() {
      database.command("cypher", "CREATE CONSTRAINT rel_since_exists IF NOT EXISTS FOR ()-[r:KNOWS]-() REQUIRE r.since IS NOT NULL")
          .close();

      // The relationship is completed by the SET, the vertices never are.
      assertThatThrownBy(() -> database.command("cypher",
          "CREATE (a:Record {id: 'p1'})-[r:KNOWS]->(b:Record {id: 'p2'}) SET r.since = 2020"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class)
          .hasMessageContaining("orgId");

      assertThat(countRecords()).isZero();
      try (final ResultSet rs = database.query("cypher", "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #7945
    /**
     * The same partial completion through MERGE rather than CREATE. It is worth its own test because the two are
     * structured differently: CreateStep opens one pattern-create region around the whole path, while MergeStep
     * opens one per vertex and one per relationship. The depth is only ever asked "greater than zero?" at the
     * moment an element is written, so both shapes must answer the same way.
     */
    @Test
    void aMergedPathWhoseElementsAreNeverCompletedLeavesNothingBehind() {
      database.command("cypher", "CREATE CONSTRAINT rel_since_exists IF NOT EXISTS FOR ()-[r:KNOWS]-() REQUIRE r.since IS NOT NULL")
          .close();

      assertThatThrownBy(() -> database.command("cypher",
          "MERGE (a:Record {id: 'm1'})-[r:KNOWS]->(b:Record {id: 'm2'})"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class);

      assertThat(countRecords()).isZero();
      try (final ResultSet rs = database.query("cypher", "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #7945
    /**
     * A MERGE path whose vertices are completed but whose relationship is not: the statement fails, and being one
     * transaction it takes the completed vertices back with the relationship (issue #10190: they used to survive).
     */
    @Test
    void aMergedPathWhoseRelationshipIsNeverCompletedLeavesNothingBehind() {
      database.command("cypher", "CREATE CONSTRAINT rel_since_exists IF NOT EXISTS FOR ()-[r:KNOWS]-() REQUIRE r.since IS NOT NULL")
          .close();

      assertThatThrownBy(() -> database.command("cypher",
          "MERGE (a:Record {id: 'm3'})-[r:KNOWS]->(b:Record {id: 'm4'}) SET a.orgId = 'o', b.orgId = 'o'"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class)
          .hasMessageContaining("since");

      assertThat(countRecords()).isZero();
      try (final ResultSet rs = database.query("cypher", "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #7945
    /**
     * The same through CREATE: the vertices are completed and the relationship is not, and the failed statement takes all
     * three back (issue #10190: the two nodes used to stay).
     */
    @Test
    void aPathWhoseRelationshipIsNeverCompletedLeavesNothingBehind() {
      database.command("cypher", "CREATE CONSTRAINT rel_since_exists IF NOT EXISTS FOR ()-[r:KNOWS]-() REQUIRE r.since IS NOT NULL")
          .close();

      assertThatThrownBy(() -> database.command("cypher",
          "CREATE (a:Record {id: 'p3'})-[r:KNOWS]->(b:Record {id: 'p4'}) SET a.orgId = 'o', b.orgId = 'o'"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class)
          .hasMessageContaining("since");

      assertThat(countRecords()).isZero();
      try (final ResultSet rs = database.query("cypher", "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #7945
    /**
     * A bulk upsert: every row creates a provisional record that the SET a few steps later completes. Pinned because
     * the pending set is swept rather than grown, so this shape must not depend on how many rows it carries.
     */
    @Test
    @Tag("slow")
    void aBulkUpsertCompletesEveryRow() {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 2_500; i++)
        rows.add(Map.of("id", "bulk-" + i, "org", "org-" + i));

      database.command("cypher", "UNWIND $rows AS r MERGE (n:Record {id: r.id}) SET n.orgId = r.org",
          Map.of("rows", rows)).close();

      assertThat(countRecords()).isEqualTo(rows.size());
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record) WHERE n.orgId IS NULL RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #7945
    /**
     * The same bulk shape on {@code CREATE} rather than {@code MERGE}, which is the harder one: {@code CreateStep}
     * batches (OPENCYPHER_BULK_CREATE_BATCH_SIZE defaults to 20,000) and runs every pattern creation of a batch
     * before yielding a single row downstream, so all of these records are provisional at once, before any of them
     * reaches the {@code SET} that completes it. The pending set therefore grows to the batch rather than to the
     * pull window, which is exactly the case the sweep has to stay linear for.
     */
    @Test
    @Tag("slow")
    void aBulkCreateThenSetCompletesEveryRow() {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 3_000; i++)
        rows.add(Map.of("id", "batch-" + i, "org", "org-" + i));

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();

      database.command("cypher", "UNWIND $rows AS r CREATE (n:Record {id: r.id}) SET n.orgId = r.org",
          Map.of("rows", rows)).close();

      stopwatch.assertGaveUpWithin(60_000, "a linear end-of-statement sweep from a quadratic one");

      assertThat(countRecords()).isEqualTo(rows.size());
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record) WHERE n.orgId IS NULL RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #7945
    /**
     * The mistake the deferral makes possible: a bulk write that never supplies the required property at all. Every
     * row stays provisional to the end, which is the one shape where the pending set grows instead of draining.
     * <p>
     * The bound is a tripwire between a bounded operation and an unbounded one, not a latency budget: the sweep that
     * keeps the pending set honest used to run on every registration past the first thousand, re-reading the whole
     * (growing) set each time, which is quadratic in the number of rows. It is generous on purpose - what must not
     * happen here is minutes, not milliseconds.
     */
    @Test
    @Tag("slow")
    void aBulkWriteThatCompletesNothingStillFailsQuickly() {
      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 5_000; i++)
        rows.add(Map.of("id", "never-" + i));

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();

      assertThatThrownBy(() -> database.command("cypher", "UNWIND $rows AS r CREATE (n:Record {id: r.id})",
          Map.of("rows", rows)))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class);

      stopwatch.assertGaveUpWithin(60_000, "a linear end-of-statement sweep from a quadratic one");

      // Nothing this statement created satisfied its constraints, so nothing it created survives.
      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * Inside an explicit transaction the provisional records are the caller's to keep or discard: the statement
     * fails, its own creations are taken back, and a COMMIT the client issues anyway commits what is left rather
     * than the incomplete records.
     */
    @Test
    void insideAnExplicitTransactionTheFailedStatementLeavesNothingToCommit() {
      database.command("cypher", "START TRANSACTION").close();
      database.command("cypher", "CREATE (n:Record {id: 'tx-ok', orgId: 'org'})").close();

      assertThatThrownBy(() -> database.command("cypher", "CREATE (n:Record {id: 'tx-bad'})"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class);

      database.command("cypher", "COMMIT").close();

      assertThat(countRecords()).isEqualTo(1);
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record) RETURN n.id AS id")) {
        assertThat(rs.next().<String>getProperty("id")).isEqualTo("tx-ok");
      }
    }

    // Regression: #7945
    /**
     * The invariant the end-of-statement check rests on: a write statement is drained to completion before
     * {@code command()} returns, so the moment after it is the end of the statement. Pinned behaviourally - the
     * record is there before the caller has pulled a single row - because if writes ever became lazy again the
     * deferred check would run before the writes it is meant to check (the profile path was converted from draining
     * to streaming once already, in #7330).
     */
    @Test
    void aWriteStatementIsDrainedBeforeItsResultIsReturned() {
      try (final ResultSet unconsumed = database.command("cypher",
          "CREATE (n:Record {id: 'drained', orgId: 'org'}) RETURN n")) {
        // Deliberately not pulled: the write must already have happened.
        assertThat(countRecords()).isEqualTo(1);
        assertThat(unconsumed.hasNext()).isTrue();
      }
    }

    // Regression: #7945
    /**
     * A record can be provisional on one property and break a rule that is not deferrable at all on another. The
     * value-shaped constraints (here a max) still fail at the write, and the provisional record the statement had
     * already created is taken back on the way out - the discard path rather than the end-of-statement check.
     */
    @Test
    void aProvisionalRecordIsTakenBackWhenANonDeferrableConstraintFails() {
      database.getSchema().getType("Record").createProperty("score", Type.INTEGER).setMax("10");

      assertThatThrownBy(() -> database.command("cypher", "CREATE (n:Record {id: 'r12'}) SET n.score = 99"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class)
          .hasMessageContaining("score");

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * An embedded document has no identity and never will, so it can never be completed by a later clause and must
     * not be deferred by one. Its owner being a pattern element is what would otherwise put its validation inside
     * the pattern-create region.
     */
    @Test
    void anEmbeddedDocumentStillValidatesEagerly() {
      database.getSchema().createDocumentType("Tag").createProperty("label", Type.STRING).setMandatory(true);
      database.getSchema().getType("Record").createProperty("tag", Type.EMBEDDED).setOfType("Tag");

      assertThatThrownBy(() -> database.transaction(() -> {
        final MutableDocument record = database.newVertex("Record").set("id", "r13").set("orgId", "org");
        record.set("tag", record.newEmbeddedDocument("Tag", "tag"));
        record.save();
      })).isInstanceOf(ValidationException.class).hasMessageContaining("Tag.label");

      assertThat(countRecords()).isZero();
    }

    // Regression: #7945
    /**
     * The same upsert under PROFILE, which takes a different branch of the engine
     * ({@code plan.profile()} rather than {@code plan.execute()}). Both drain a write statement before returning,
     * which is what the end-of-statement check rests on - and the profile path is the one that was converted from
     * draining to streaming once before (#7330), so the combination is worth pinning rather than assuming.
     */
    @Test
    void theDeferredCheckStillAppliesUnderProfile() {
      try (final ResultSet rs = database.command("cypher",
          "PROFILE MERGE (n:Record {id: $id}) SET n.orgId = $orgId RETURN n.orgId AS o",
          Map.of("id", "prof-1", "orgId", "org-p"))) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("o")).isEqualTo("org-p");
      }
      assertThat(countRecords()).isEqualTo(1);

      // And a profiled statement that never completes its record still fails, and still leaves nothing behind.
      assertThatThrownBy(() -> database.command("cypher", "PROFILE CREATE (n:Record {id: 'prof-2'})"))
          .isInstanceOf(CommandExecutionException.class)
          .rootCause().isInstanceOf(ValidationException.class);

      assertThat(countRecords()).isEqualTo(1);
    }

    // Regression: #7945
    /**
     * A record created inside a {@code CALL} subquery and completed by a {@code SET} of the enclosing statement. It
     * is the nesting the scope's "join, don't open" rule exists for: were the subquery to open a scope of its own, it
     * would check - and delete - the record at the end of the subquery, before the outer {@code SET} ever ran. It is
     * also what pins the thread-affinity the class Javadoc calls out, since a nested plan moved onto another thread
     * would silently fall back to eager validation and fail here.
     */
    @Test
    void aRecordCreatedInACallSubqueryIsCompletedByTheOuterStatement() {
      database.command("cypher", "CALL { CREATE (n:Record {id: 'sub-1'}) RETURN n } SET n.orgId = 'org-sub'").close();

      assertThat(countRecords()).isEqualTo(1);
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record {id: 'sub-1'}) RETURN n.orgId AS o")) {
        assertThat(rs.next().<String>getProperty("o")).isEqualTo("org-sub");
      }
    }

    // Regression: #7945
    /**
     * The same through a correlated subquery, which is driven once per input row.
     */
    @Test
    void aRecordCreatedInACorrelatedCallSubqueryIsCompletedByTheOuterStatement() {
      database.command("cypher",
          "UNWIND [1, 2] AS x CALL { WITH x CREATE (n:Record {id: 'sub-' + x}) RETURN n } SET n.orgId = 'org-' + x")
          .close();

      assertThat(countRecords()).isEqualTo(2);
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record) WHERE n.orgId IS NULL RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    private long countRecords() {
      try (final ResultSet rs = database.query("cypher", "MATCH (n:Record) RETURN count(n) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }
  }

  /**
   * Issue #14509: a label item of a SET clause moves the node to the composite type of the new label at once, and that write ran the
   * MANDATORY check of the new label on the node as it was before the items that follow the label item, so the order of the items
   * decided whether the clause was accepted ({@code SET n:E, n.k = 1} refused, {@code SET n.k = 1, n:E} accepted) although the
   * final record is the same. The check is made once the clause has applied every item, as it is for the items of a clause that
   * creates the node. A clause that leaves the constraint unmet is still refused, and leaves the stored state as it was.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class LabelItemBeforeTheMandatoryProperty extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:E {k: 1}), (:X {id: 1}), (:X {id: 2}), (:X {id: 3}), (:X {id: 4}), (:X {id: 5})");
      database.command("opencypher", "CREATE CONSTRAINT FOR (n:E) REQUIRE n.k IS NOT NULL");
      database.command("opencypher", "CREATE CONSTRAINT FOR (n:F) REQUIRE n.m IS NOT NULL");
    }

    // Regression: #14509
    @Test
    void theLabelItemMayComeBeforeThePropertyItemThatSuppliesTheProperty() {
      assertThat(labelsAfter("MATCH (n:X {id: 1}) SET n:E, n.k = 1 RETURN labels(n) AS l")).containsExactlyInAnyOrder("E", "X");
      assertThat(storedK(1)).isEqualTo(1L);
    }

    // Regression: #14509
    @Test
    void bothOrdersOfTheItemsGiveTheSameRecord() {
      assertThat(labelsAfter("MATCH (n:X {id: 2}) SET n.k = 2, n:E RETURN labels(n) AS l")).containsExactlyInAnyOrder("E", "X");
      assertThat(labelsAfter("MATCH (n:X {id: 3}) SET n:E, n.k = 2 RETURN labels(n) AS l")).containsExactlyInAnyOrder("E", "X");
      assertThat(storedK(2)).isEqualTo(2L);
      assertThat(storedK(3)).isEqualTo(2L);
    }

    // Regression: #14509
    @Test
    void theNodeIsMovedOnceAndKeepsItsOtherProperties() {
      database.command("opencypher", "MATCH (n:X {id: 4}) SET n.a = 'a'").close();
      database.command("opencypher", "MATCH (n:X {id: 4}) SET n:E, n.k = 4, n.b = 'b'").close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:E:X {id: 4}) RETURN n.k AS k, n.a AS a, n.b AS b")) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("k").longValue()).isEqualTo(4L);
        assertThat(row.<String>getProperty("a")).isEqualTo("a");
        assertThat(row.<String>getProperty("b")).isEqualTo("b");
        assertThat(rs.hasNext()).isFalse();
      }
      assertThat(count("MATCH (n:X {id: 4}) RETURN count(n) AS c")).isEqualTo(1L);
    }

    // Regression: #14509
    @Test
    void aClauseThatMovesTheNodeUnderTwoConstrainedLabelsChecksBothAtTheEnd() {
      assertThat(labelsAfter("MATCH (n:X {id: 5}) SET n:E, n.k = 5, n:F, n.m = 6 RETURN labels(n) AS l"))
          .containsExactlyInAnyOrder("E", "F", "X");
    }

    // Regression: #14509
    @Test
    void theClauseOfACreateOrAMergeIsCheckedAtTheEndToo() {
      database.command("opencypher", "CREATE (n:Y {id: 10}) SET n:E, n.k = 3").close();
      database.command("opencypher", "MERGE (n:Y {id: 11}) ON CREATE SET n:E, n.k = 3").close();

      assertThat(count("MATCH (n:E:Y) WHERE n.k = 3 RETURN count(n) AS c")).isEqualTo(2L);
    }

    // Regression: #14509
    @Test
    void aClauseThatNeverSuppliesThePropertyIsStillRefusedAndLeavesTheNodeAsItWas() {
      for (final String statement : List.of("MATCH (n:X {id: 1}) SET n:E", "MATCH (n:X {id: 1}) SET n:E, n.z = 1",
          "MATCH (n:X {id: 1}) SET n:E, n.k = null", "MATCH (n:X {id: 1}) SET n:E, n.k = 1, n.k = null",
          "MATCH (n:X {id: 1}) SET n:E, n.k = 1, n:F")) {
        final Throwable thrown = catchThrowable(() -> database.transaction(() -> database.command("opencypher", statement).close()));

        assertThat(thrown).as(statement).isNotNull();
        assertThat(rootValidation(thrown)).as("%s: %s", statement, thrown).isNotNull();
        assertThat(count("MATCH (n:X {id: 1}) RETURN count(n) AS c")).as(statement).isEqualTo(1L);
        assertThat(count("MATCH (n:E:X) RETURN count(n) AS c")).as(statement).isZero();
        assertThat(count("MATCH (n:F:X) RETURN count(n) AS c")).as(statement).isZero();
      }
    }

    // Regression: #14509
    @Test
    void aNodeWithRelationshipsKeepsThemWhenItIsMovedBeforeItsMandatoryProperty() {
      database.command("opencypher", "MATCH (a:X {id: 1}), (b:X {id: 2}) CREATE (a)-[:R {w: 1}]->(b), (b)-[:R {w: 2}]->(a), (a)-[:S]->(a)")
          .close();

      database.command("opencypher", "MATCH (n:X {id: 1}) SET n:E, n.k = 7").close();

      assertThat(count("MATCH (n:E:X {id: 1})-[r:R]->(:X {id: 2}) WHERE r.w = 1 RETURN count(r) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (:X {id: 2})-[r:R]->(n:E:X {id: 1}) WHERE r.w = 2 RETURN count(r) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:E:X {id: 1})-[r:S]->(n) RETURN count(r) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:X {id: 1}) RETURN count(n) AS c")).isEqualTo(1L);
    }

    // Regression: #14509
    @Test
    void aNodeWithRelationshipsIsLeftAsItWasWhenTheClauseIsRefused() {
      database.command("opencypher", "MATCH (a:X {id: 1}), (b:X {id: 2}) CREATE (a)-[:R]->(b), (b)-[:R]->(a)").close();

      final Throwable thrown = catchThrowable(
          () -> database.transaction(() -> database.command("opencypher", "MATCH (n:X {id: 1}) SET n:E, n.z = 1").close()));

      assertThat(rootValidation(thrown)).isNotNull();
      assertThat(count("MATCH (n:X {id: 1})-[r:R]->(:X {id: 2}) RETURN count(r) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (:X {id: 2})-[r:R]->(n:X {id: 1}) RETURN count(r) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (n:E:X) RETURN count(n) AS c")).isZero();
    }

    // Regression: #14509
    @Test
    void aSecondRowOfTheSameClauseIsCheckedToo() {
      final Throwable thrown = catchThrowable(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:X) WHERE n.id IN [1, 2] SET n:E, n.k = CASE n.id WHEN 1 THEN 1 ELSE null END")
              .close()));

      assertThat(rootValidation(thrown)).isNotNull();
      assertThat(count("MATCH (n:E:X) RETURN count(n) AS c")).isZero();
    }

    private List<String> labelsAfter(final String statement) {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        final Object labels = rs.next().getProperty("l");
        final List<String> result = new ArrayList<>();
        for (final Object label : (Iterable<?>) labels)
          result.add(label.toString());
        return result;
      }
    }

    private Long storedK(final long id) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:E:X {id: " + id + "}) RETURN n.k AS k")) {
        return rs.next().<Number>getProperty("k").longValue();
      }
    }

    private long count(final String statement) {
      try (final ResultSet rs = database.query("opencypher", statement)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    private static ValidationException rootValidation(Throwable t) {
      while (t != null) {
        if (t instanceof ValidationException v)
          return v;
        t = t.getCause();
      }
      return null;
    }
  }
}
