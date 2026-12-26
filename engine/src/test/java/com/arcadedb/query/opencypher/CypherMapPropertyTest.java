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
import com.arcadedb.database.Document;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for map-valued properties in openCypher: every write clause refuses a map value the same way, whether it
 * comes from a literal or a parameter, and a map property written by SQL is readable and diagnosed consistently.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherMapPropertyTest {
  /**
   * Regression tests for issue #7629: {@code SET n += $p} raised {@code TypeError: InvalidPropertyType} when a
   * parameter map contained a nested map value, while {@code CREATE (n {m: $m})} silently stored the very same value.
   * <p>
   * Real Neo4j refuses a map-valued property everywhere - "Property values can only be of primitive types or arrays
   * thereof" applies to the stored value regardless of which clause writes it, or whether the map came from a literal
   * or a bound parameter (confirmed by the pre-existing {@code CypherMergeSetRegressionTest.MergeSetClauseParity} and
   * {@code CypherSetWriteRegressionTest.SetFromEntity}, which already reject the equivalent literal-map forms on SET/MERGE's
   * {@code ON MATCH SET}). So {@code SET}'s rejection in the reported repro is correct, Neo4j-faithful behaviour, not a
   * regression: the actual bug is that {@code CreateStep} and {@code MergeStep}'s creation branch never applied the
   * same check, silently storing a value no other openCypher write clause accepts. These tests pin CREATE and MERGE's
   * creation branch to the same behaviour as SET/MERGE's SET actions, for both a literal map and a parameter-sourced
   * one.
   * <p>
   * Every refusal below is asserted on the thrown exception itself rather than on its {@code .rootCause()}: since
   * #7729 it is an {@link InvalidPropertyTypeException}, a {@code CommandExecutionException} the openCypher engine
   * rethrows unchanged instead of wrapping, so the diagnosis IS the outermost throwable - which is exactly what makes
   * it reach a Bolt or HTTP client rather than only the server log.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MapPropertyConsistency {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testcypher-7629").create();
      database.getSchema().createVertexType("R");
      database.getSchema().createEdgeType("REL");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        if (database.isTransactionActive())
          database.rollback();
        database.drop();
        database = null;
      }
    }

    // Regression: #7629
    @Test
    void createRejectsAMapValuedParameterProperty() {
      final Map<String, Object> mapValue = Map.of("k", 1, "nested", Map.of("deep", true));

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "CREATE (n:R {id: 1, m: $m})", Map.of("m", mapValue))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      assertThat(database.query("opencypher", "MATCH (n:R) RETURN n").hasNext()).isFalse();
    }

    // Regression: #7629
    @Test
    void createRejectsALiteralNestedMapProperty() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "CREATE (n:R {id: 1, m: {nested: 1}})")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #7629
    @Test
    void createRejectsAMapValuedEdgeProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:R {id: 1}), (:R {id: 2})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (a:R {id: 1}), (b:R {id: 2}) CREATE (a)-[r:REL {m: $m}]->(b)", Map.of("m", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #7629
    /**
     * The bare-parameter property syntax ({@code CREATE (n:R $props)}) goes through
     * {@code CreateStep.setPropertiesFromParameter}, a different method from the {@code CREATE (n:R {m: $m})} map-
     * literal form's {@code setProperties} - this pins that it funnels through the same validation.
     */
    @Test
    void createRejectsAMapValuedPropertyViaBareParameterSyntax() {
      final Map<String, Object> props = Map.of("id", 1, "m", Map.of("k", 1));

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "CREATE (n:R $props)", Map.of("props", props))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      assertThat(database.query("opencypher", "MATCH (n:R) RETURN n").hasNext()).isFalse();
    }

    // Regression: #7629
    /** The edge equivalent of {@link #createRejectsAMapValuedPropertyViaBareParameterSyntax}, going through
     *  {@code CreateStep.buildPropertiesFromParameter}. */
    @Test
    void createRejectsAMapValuedEdgePropertyViaBareParameterSyntax() {
      database.transaction(() -> database.command("opencypher", "CREATE (:R {id: 1}), (:R {id: 2})"));
      final Map<String, Object> props = Map.of("m", Map.of("k", 1));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (a:R {id: 1}), (b:R {id: 2}) CREATE (a)-[r:REL $props]->(b)", Map.of("props", props))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #7629
    @Test
    void createStillAcceptsOrdinaryScalarAndListParameters() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 1, s: $s, tags: $tags})", Map.of("s", "ok", "tags", List.of("x", "y"))));

      final ResultSet rs = database.query("opencypher", "MATCH (n:R) RETURN n.s AS s, n.tags AS tags");
      final var row = rs.next();
      assertThat(row.<String>getProperty("s")).isEqualTo("ok");
      assertThat(row.<List<Object>>getProperty("tags")).containsExactly("x", "y");
    }

    // Regression: #7629
    @Test
    void createRejectsAListContainingAMapParameter() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 1, tags: $tags})", Map.of("tags", List.of(Map.of("k", 1))))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      assertThat(database.query("opencypher", "MATCH (n:R) RETURN n").hasNext()).isFalse();
    }

    // Regression: #7629
    /**
     * {@code point()} is internally a plain map of coordinate keys (ArcadeDB has no dedicated Geometry runtime type
     * yet, issue #4870), so a naive "reject every map property" check - the fix above - would also reject a Point,
     * which real Neo4j treats as a primitive property type. {@code CypherValues.isPointShaped} recognises one
     * structurally (the {@code x}/{@code y}/{@code crs} keys every branch of {@code CypherPointFunction} writes) so
     * the validator can tell the two apart; this pins that a Point still stores through CREATE (already covered more
     * broadly by {@code OpenCypherSpatialFunctionsTest} and {@code OpenCypherSpatialFunctionsComprehensiveTest}, which
     * regressed without it).
     */
    @Test
    void createStillAcceptsAPointValuedProperty() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 1, loc: point({longitude: 12.5, latitude: 55.6})})"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:R) RETURN n.loc AS loc");
      final Object loc = rs.next().getProperty("loc");
      assertThat(loc).isInstanceOf(Map.class);
      assertThat(((Map<?, ?>) loc).get("latitude")).isEqualTo(55.6);
    }

    // Regression: #7629
    /**
     * A Point read back off storage is deserialized as a plain {@link Map}, with no trace of having come from
     * {@code point()} - which is why the exemption above has to be structural rather than by class identity. This
     * pins the shape that would break under an identity-based check: copying a previously-stored Point property into
     * a new node, in an entirely separate query/transaction from the one that created it.
     */
    @Test
    void createAcceptsAPointPropertyCopiedFromAPreviouslyStoredNode() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 1, loc: point({longitude: 12.5, latitude: 55.6})})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (a:R {id: 1}) CREATE (b:R {id: 2, loc: a.loc})"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:R {id: 2}) RETURN n.loc AS loc");
      final Object loc = rs.next().getProperty("loc");
      assertThat(loc).isInstanceOf(Map.class);
      assertThat(((Map<?, ?>) loc).get("latitude")).isEqualTo(55.6);
    }

    // Regression: #7629
    /**
     * The Point exemption waives the "is a Map" check on a point-shaped map itself, but not on its own entries: a map
     * that pads out the x/y/crs keys a Point needs with an extra map-valued key must still be refused, or the
     * exemption would double as a general escape hatch from the whole check.
     */
    @Test
    void createRejectsAPointShapedMapSmugglingANestedMap() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 1, loc: {x: 1, y: 2, crs: 'cartesian', payload: {secret: 1}}})")))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #7629
    @Test
    void createAcceptsAListOfPoints() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 1, stops: [point({x: 1, y: 2}), point({x: 3, y: 4})]})"));

      final ResultSet rs = database.query("opencypher", "MATCH (n:R) RETURN n.stops AS stops");
      final List<Object> stops = rs.next().getProperty("stops");
      assertThat(stops).hasSize(2);
      assertThat(((Map<?, ?>) stops.get(0)).get("x")).isEqualTo(1.0);
      assertThat(((Map<?, ?>) stops.get(1)).get("x")).isEqualTo(3.0);
    }

    // Regression: #7629
    @Test
    void mergeCreationBranchRejectsAMapValuedParameterProperty() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MERGE (n:R {id: 1, m: $m})", Map.of("m", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      assertThat(database.query("opencypher", "MATCH (n:R) RETURN n").hasNext()).isFalse();
    }

    // Regression: #7629
    @Test
    void mergeCreationBranchRejectsAMapValuedEdgeProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:R {id: 1}), (:R {id: 2})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (a:R {id: 1}), (b:R {id: 2}) MERGE (a)-[r:REL {m: $m}]->(b)", Map.of("m", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");
    }

    // Regression: #7629
    /**
     * A null-valued property of a MERGE pattern is refused, as Neo4j refuses it: nothing can match a null, so the MERGE
     * would create a node without the property on every run (issue #10191). It used to be skipped on the creation branch.
     */
    @Test
    void mergeRefusesANullVertexProperty() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MERGE (n:R {id: 1, s: $s})", Collections.singletonMap("s", null))))
          .hasMessageContaining("cannot be used with a graph element property value that is null");

      try (final ResultSet rs = database.query("opencypher", "MATCH (n:R) RETURN count(n) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isZero();
      }
    }

    // Regression: #7629
    /** The edge equivalent of {@link #mergeRefusesANullVertexProperty}. */
    @Test
    void mergeRefusesANullEdgeProperty() {
      database.transaction(() -> database.command("opencypher", "CREATE (:R {id: 1}), (:R {id: 2})"));

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (a:R {id: 1}), (b:R {id: 2}) MERGE (a)-[r:REL {s: $s}]->(b)", Collections.singletonMap("s", null))))
          .hasMessageContaining("cannot be used with a graph element property value that is null");

      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:REL]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).isZero();
      }
    }

    // Regression: #7629
    /**
     * A side effect worth pinning explicitly: before this PR, {@code SetClauseApplier}'s private validation (#6863)
     * rejected any {@code Map} unconditionally, including the plain map {@code point()} returns internally - so
     * {@code SET n.loc = point(...)} threw {@code TypeError: InvalidPropertyType} on {@code main} today, the mirror
     * image of the CREATE/MERGE gap this PR closes. Now that {@code SetClauseApplier} delegates to the same
     * {@code CypherValues.coerceAndValidatePropertyValue}/{@code isPointShaped}, SET accepts a Point-valued property
     * exactly like CREATE and MERGE do.
     */
    @Test
    void setAcceptsAPointValuedPropertyLikeCreateAndMerge() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:R {id: 1})"));

      database.transaction(() -> database.command("opencypher",
          "MATCH (n:R {id: 1}) SET n.loc = point({longitude: 12.5, latitude: 55.6})"));

      final ResultSet dotAssign = database.query("opencypher", "MATCH (n:R {id: 1}) RETURN n.loc AS loc");
      assertThat(((Map<?, ?>) dotAssign.next().<Object>getProperty("loc")).get("latitude")).isEqualTo(55.6);

      database.transaction(() -> database.command("opencypher",
          "MATCH (n:R {id: 1}) SET n += {loc2: point({x: 1, y: 2})}"));

      final ResultSet mergeMap = database.query("opencypher", "MATCH (n:R {id: 1}) RETURN n.loc2 AS loc2");
      assertThat(((Map<?, ?>) mergeMap.next().<Object>getProperty("loc2")).get("x")).isEqualTo(1.0);
    }

    // Regression: #7629
    /**
     * The exact reported repro: {@code SET n += $p} with a parameter map whose own value is itself a map. This is the
     * behaviour that reads as a regression against CREATE without the two tests above - it was already correct.
     */
    @Test
    void setStillRejectsAMapValuedParameterPropertyMatchingCreate() {
      database.transaction(() -> database.command("opencypher", "CREATE (n:R {id: 1})"));

      final Map<String, Object> mapValue = Map.of("k", 1, "nested", Map.of("deep", true));
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (n:R {id: 1}) SET n += $p", Map.of("p", Map.of("m", mapValue)))))
          .isInstanceOf(InvalidPropertyTypeException.class) // outermost, not a cause: see the class javadoc
          .hasMessageContaining("TypeError: InvalidPropertyType");

      // Scalars in the same parameter map still work, matching the reported repro's earlier successful step.
      database.transaction(() -> database.command("opencypher",
          "MATCH (n:R {id: 1}) SET n += $p", Map.of("p", Map.of("s", "ok"))));
      final ResultSet rs = database.query("opencypher", "MATCH (n:R {id: 1}) RETURN n.s AS s");
      assertThat(rs.next().<String>getProperty("s")).isEqualTo("ok");
    }
  }

  /**
   * Regression tests for issue #7729, the follow-up to #7629.
   * <p>
   * #7629 settled that a map-valued property is refused by every openCypher write clause, matching Neo4j's "Property
   * values can only be of primitive types or arrays thereof" ({@code Neo.ClientError.Statement.TypeError}). SQL is
   * deliberately not bound by that rule - {@code MAP} is a first-class ArcadeDB schema type - so a record can carry a
   * map property that openCypher can read but can never write. That leaves two gaps this class closes.
   * <p>
   * First, the SQL-written / openCypher-read path had no test at all, so nothing stopped a future change from hiding
   * or stringifying such a property. Reads are and must stay permissive: in a multi-model database openCypher is one
   * lens on a store shared with SQL, and silently dropping what another query language wrote would be worse than
   * returning a value Neo4j itself would never have produced.
   * <p>
   * Second, the refusal message was written for the literal case ({@code SET n.x = {y: 1}}), where the offending value
   * is visible in the query text. On the copy paths - {@code SET t = n} and {@code SET t.m2 = n.m} against a record
   * whose map was written by SQL - the caller wrote no map at all, and the message named neither the property being
   * written nor where the value came from. Worse, it was an {@link IllegalArgumentException}, which Bolt could only
   * classify as {@code Neo.DatabaseError.General.UnknownError}, and whose message the {@code CommandExecutionException}
   * wrapper replaced with the query text - so the reporter's client saw an unexplained server fault. It is now an
   * {@link InvalidPropertyTypeException}, which passes the wrapper unchanged and carries its own diagnosis.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @SuppressWarnings("unchecked")
  @Nested
  class MapPropertyDiagnostics {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testcypher-7729").create();
      database.getSchema().createVertexType("R");
      database.getSchema().createVertexType("T");
      database.getSchema().createEdgeType("REL");
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX R SET id = 1, m = {'k': 1, 'nested': {'deep': true}}, plain = 'x'");
        database.command("sql", "CREATE VERTEX T SET id = 2");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        if (database.isTransactionActive())
          database.rollback();
        database.drop();
        database = null;
      }
    }

    private Result single(final String cypher) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next();
      }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Reads: permissive, and must stay that way.
    // ---------------------------------------------------------------------------------------------------------------

    // Regression: #7729
    @Test
    void aSqlWrittenMapPropertyIsReturnedWholeByCypher() {
      final Object value = single("MATCH (n:R) RETURN n.m AS m").getProperty("m");
      assertThat(value).isInstanceOf(Map.class);
      assertThat((Map<String, Object>) value).containsEntry("k", 1).containsEntry("nested", Map.of("deep", true));
    }

    // Regression: #7729
    @Test
    void aSqlWrittenMapPropertyRidesAlongInsideTheNode() {
      final Result row = single("MATCH (n:R) RETURN n");
      final Object node = row.getProperty("n");
      assertThat(node).isInstanceOf(Document.class);
      assertThat(((Document) node).get("m")).isInstanceOf(Map.class);
    }

    // Regression: #7729
    @Test
    void aSqlWrittenMapPropertyIsNavigableWithDotAndBracketSyntax() {
      assertThat(single("MATCH (n:R) RETURN n.m.k AS k").<Object>getProperty("k")).isEqualTo(1);
      assertThat(single("MATCH (n:R) RETURN n.m['k'] AS k").<Object>getProperty("k")).isEqualTo(1);
      assertThat(single("MATCH (n:R) RETURN n.m.nested.deep AS d").<Object>getProperty("d")).isEqualTo(true);
    }

    // Regression: #7729
    @Test
    void aSqlWrittenMapPropertyIsUsableInAPredicate() {
      assertThat(single("MATCH (n:R) WHERE n.m.k = 1 RETURN n.id AS id").<Object>getProperty("id")).isEqualTo(1);
    }

    // Regression: #7729
    @Test
    void aSqlWrittenMapPropertyIsVisibleToPropertiesAndKeys() {
      final Object properties = single("MATCH (n:R) RETURN properties(n) AS p").getProperty("p");
      assertThat((Map<String, Object>) properties).containsKey("m");
      assertThat(single("MATCH (n:R) RETURN keys(n) AS k").<List<Object>>getProperty("k")).contains("m");
    }

    // Regression: #7729
    @Test
    void writingASiblingPropertyLeavesTheMapAloneAndDoesNotRevalidateIt() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:R) SET n.other = 1"));

      assertThat(single("MATCH (n:R) RETURN n.other AS o").<Object>getProperty("o")).isEqualTo(1L);
      assertThat(single("MATCH (n:R) RETURN n.m AS m").<Object>getProperty("m")).isInstanceOf(Map.class);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Writes: refused, and the refusal has to say why.
    // ---------------------------------------------------------------------------------------------------------------

    // Regression: #7729
    @Test
    void copyingAWholeRecordThatCarriesAMapNamesThePropertyAndTheSourceRecord() {
      final String sourceRid = single("MATCH (n:R) RETURN n.id AS id, elementId(n) AS rid").getProperty("rid").toString();

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t = n")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("TypeError: InvalidPropertyType")
          .hasMessageContaining("property 'm'")
          .hasMessageContaining(sourceRid)
          .hasMessageContaining("SQL");
    }

    // Regression: #7729
    @Test
    void copyingASingleMapPropertyNamesTheTargetPropertyAndTheExpressionItCameFrom() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t.m2 = n.m")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm2'")
          .hasMessageContaining("n.m");
    }

    // Regression: #7729
    @Test
    void mergingAWholeRecordThatCarriesAMapNamesTheProperty() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t += n")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm'");
    }

    // Regression: #7729
    @Test
    void aNewlineInAnIdentifierCannotForgeALogLine() {
      // A property name is caller-supplied text - Cypher's backtick-quoted identifiers accept a newline inside one -
      // and this message is written to the server log as a line (CWE-117).
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.`a\nFAKE LOG LINE` = {k: 1}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .satisfies(e -> assertThat(e.getMessage()).doesNotContain("\n"))
          .hasMessageContaining("FAKE LOG LINE");
    }

    // Regression: #7729
    @Test
    void aNewlineInAParameterNameCannotForgeALogLineEither() {
      // The parameter clause is the third place a caller-supplied name reaches the message, and it used to be the one
      // that neither cleaned nor bounded it. Cypher's backtick quoting applies to a parameter name as much as to a
      // property name.
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 9, m: $`a\nFAKE LOG LINE`})", Map.of("a\nFAKE LOG LINE", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .satisfies(e -> assertThat(e.getMessage()).doesNotContain("\n"))
          .hasMessageContaining("FAKE LOG LINE");
    }

    // Regression: #7729
    @Test
    void aVeryLongPropertyNameIsCutShortLikeEveryOtherNameTheMessageEchoes() {
      final String longName = "p".repeat(200);

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.`" + longName + "` = {k: 1}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .satisfies(e -> assertThat(e.getMessage()).doesNotContain(longName));
    }

    // Regression: #7729
    @Test
    void cuttingALongNameShortNeverSplitsACharacterInHalf() {
      // An astral character is two chars in UTF-16. Cutting between its halves leaves a lone surrogate, which renders
      // as a replacement character wherever the message is read. 39 letters puts one straddling the cut.
      final String name = "p".repeat(39) + "\uD83D\uDE00".repeat(5);

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.`" + name + "` = {k: 1}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .satisfies(e -> {
            for (int i = 0; i < e.getMessage().length(); i++)
              assertThat(Character.isSurrogate(e.getMessage().charAt(i))
                  && !(Character.isHighSurrogate(e.getMessage().charAt(i)) && i + 1 < e.getMessage().length()
                      && Character.isLowSurrogate(e.getMessage().charAt(i + 1)))
                  && !(Character.isLowSurrogate(e.getMessage().charAt(i)) && i > 0
                      && Character.isHighSurrogate(e.getMessage().charAt(i - 1))))
                  .as("lone surrogate at %d in: %s", i, e.getMessage()).isFalse();
          });
    }

    // Regression: #7729
    @Test
    void aUnicodeLineSeparatorIsTreatedAsALineBreakToo() {
      // U+2028 is not an ISO control character, but plenty of log viewers and parsers break a line on it.
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.`a\u2028FAKE LOG LINE` = {k: 1}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .satisfies(e -> assertThat(e.getMessage()).doesNotContain("\u2028"))
          .hasMessageContaining("FAKE LOG LINE");
    }

    // Regression: #7729
    @Test
    void anExpressionTooLongToNameIsSimplyNotNamed() {
      // The third bound in the message, and the only one without a test of its own: an expression's text is echoed
      // only up to MAX_ECHOED_EXPRESSION_LENGTH. Past it the clause is dropped rather than truncated, because half an
      // expression names nothing.
      final String longParameter = "p".repeat(150);

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.m = $" + longParameter, Map.of(longParameter, Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm'")
          .satisfies(e -> assertThat(e.getMessage()).doesNotContain(longParameter))
          .hasMessageNotContaining("produced by the expression");
    }

    // Regression: #7729
    @Test
    void aLongParameterNameIsCutToTheSameLengthWhicheverClauseRefusedIt() {
      // SET reaches the parameter through the expression, CREATE resolves it to a name first. Both are naming the
      // same thing, so both bound it the same way - the expression cap is for expressions, not for names.
      final String longParameter = "p".repeat(60);
      final Map<String, Object> args = Map.of(longParameter, Map.of("k", 1));

      final String fromSet = catchThrowable(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.m = $" + longParameter, args))).getMessage();
      final String fromCreate = catchThrowable(() -> database.transaction(
          () -> database.command("opencypher", "CREATE (n:R {id: 9, m: $" + longParameter + "})", args))).getMessage();

      assertThat(fromSet).contains("supplied by parameter $" + "p".repeat(40) + "...");
      assertThat(fromCreate).contains("supplied by parameter $" + "p".repeat(40) + "...");
    }

    // Regression: #7729
    @Test
    void aBareParameterReadsTheSameWhicheverClauseRefusedIt() {
      // CREATE and MERGE resolve a bare parameter to its name before validating; SET passes the expression. Both
      // describe the same thing, so both say it the same way.
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.m = $p", Map.of("p", Map.of("k", 1)))))
          .hasMessageContaining("supplied by parameter $p");

      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "CREATE (n:R {id: 9, m: $p})", Map.of("p", Map.of("k", 1)))))
          .hasMessageContaining("supplied by parameter $p");
    }

    // Regression: #7729
    @Test
    void aParameterSourcedMapNamesTheEntryAndTheParameterItCameFrom() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t += $p", Map.of("p", Map.of("payload", Map.of("k", 1))))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'payload'")
          .hasMessageContaining("$p");
    }

    // Regression: #7729
    @Test
    void createNamesThePropertyItRefused() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "CREATE (n:R {id: 9, m: $m})", Map.of("m", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm'");
    }

    // Regression: #7729
    @Test
    void mergeCreationBranchNamesThePropertyAndTheParameterItRefused() {
      // MERGE used to name only the property, because evaluateProperties() hands back the evaluated values alone.
      // The pattern's own property map is still in scope at the write, so the origin is read back out of it there.
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MERGE (n:R {id: 9, m: $m})", Map.of("m", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm'")
          .hasMessageContaining("$m");
    }

    // Regression: #7729
    @Test
    void mergeEdgeCreationBranchAlsoNamesTheParameter() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (n:R), (t:T) MERGE (n)-[r:REL {m: $m}]->(t)", Map.of("m", Map.of("k", 1)))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm'")
          .hasMessageContaining("$m");
    }

    // Regression: #7729
    @Test
    void aListCarryingAMapNamesThePropertyAndSaysTheMapWasInsideTheList() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.tags = [1, {k: 2}]")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'tags'")
          .hasMessageContaining("list");
    }

    // Regression: #7729
    @Test
    void aWideMapNamesTheFirstFewKeysAndCountsTheRest() {
      // The one piece of message-building that reads a magic constant: MAX_DESCRIBED_KEYS caps the enumeration so a
      // wide map cannot turn one refusal into a page of client response and server log. Six keys, so exactly one is
      // left to count. The keys named are whichever the map iterates first, which is why only the count is asserted
      // exactly - the cap, not the ordering, is the behaviour being pinned.
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.wide = {a: 1, b: 2, c: 3, d: 4, e: 5, f: {nested: 1}}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'wide'")
          .hasMessageContaining("... 1 more");
    }

    // Regression: #7729
    @Test
    void aMapNarrowerThanTheCapNamesEveryKeyAndCountsNothing() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.narrow = {a: 1, b: 2, c: 3, d: 4, e: 5}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("[a, b, c, d, e]")
          .hasMessageNotContaining("more");
    }

    // Regression: #7729
    @Test
    void aLiteralRightHandSideIsNeverEchoedBackSoItsValuesStayOutOfTheMessageAndTheLog() {
      // The message reports a refused map by its keys and never its contents, because it reaches both a client and
      // the server log. An expression's text is only named when it NAMES the value (n.m, $p); a map literal's text
      // IS its values, so echoing it would put back exactly what the key-only rule keeps out.
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.creds = {password: 'hunter2', token: 'abc'}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'creds'")
          .hasMessageContaining("password")   // the key identifies what was refused
          .hasMessageNotContaining("hunter2") // the value never leaves the query
          .hasMessageNotContaining("abc");
    }

    // Regression: #7729
    @Test
    void createDoesNotEchoALiteralRightHandSideEither() {
      // The SET counterpart is aLiteralRightHandSideIsNeverEchoedBackSoItsValuesStayOutOfTheMessageAndTheLog. CREATE
      // reaches the same place by a different road - a literal map arrives already evaluated, so there is no origin
      // to echo rather than one that is refused - and the two must agree on what the caller is told.
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "CREATE (n:R {id: 9, creds: {password: 'hunter2'}})")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'creds'")
          .hasMessageContaining("password")
          .hasMessageNotContaining("hunter2");
    }

    // Regression: #7729
    @Test
    void aValueCopiedFromAnotherPropertyIsStillNamedByTheExpressionThatReadIt() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t.m2 = n.m")))
          .hasMessageContaining("produced by the expression n.m");
    }

    // Regression: #7729
    @Test
    void anEmptyMapIsStillRefusedAndSaysItHadNoEntries() {
      // Not point-shaped, so it takes the ordinary map branch - and the branch of describeKeys that has no keys to
      // name at all.
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (t:T) SET t.m = {}")))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("property 'm'")
          .hasMessageContaining("with no entries");
    }

    // Regression: #7729
    @Test
    void oneVeryLongKeyIsCutShortSoItCannotCarryItsOwnPayloadIntoTheLog() {
      // Capping how MANY keys are named is only half the bound: a key is caller-supplied text too.
      final String longKey = "k".repeat(200);

      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.m = $p", Map.of("p", Map.of(longKey, Map.of("x", 1))))))
          .isInstanceOf(InvalidPropertyTypeException.class)
          .hasMessageContaining("...")
          .hasMessageNotContaining(longKey);
    }

    // Regression: #7729
    @Test
    void theRefusalNamesTheOffendingKeysSoTheValueCanBeIdentified() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t.m2 = n.m")))
          .hasMessageContaining("k")
          .hasMessageContaining("nested");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // The refusal has to survive the trip to a client: right category, right message, no generic server fault.
    // ---------------------------------------------------------------------------------------------------------------

    // Regression: #7729
    @Test
    void theRefusalIsAClientValidationErrorAndNotAServerFault() {
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t = n")))
          .satisfies(e -> assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION));
    }

    // Regression: #7729
    @Test
    void theDiagnosisReachesTheOutermostMessageInsteadOfBeingReplacedByTheQueryText() {
      // The Bolt/HTTP layers report the outermost throwable's message. Before #7729 the openCypher engine wrapped the
      // IllegalArgumentException in a CommandExecutionException whose message is just the query text, so the caller
      // was told only that "MATCH ... SET t = n" failed. Subclassing CommandExecutionException makes the engine
      // rethrow it untouched, so the diagnosis is what the client reads.
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("opencypher", "MATCH (n:R), (t:T) SET t = n")))
          .hasMessageContaining("TypeError: InvalidPropertyType")
          .hasMessageContaining("property 'm'");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Nothing above may loosen the rule itself.
    // ---------------------------------------------------------------------------------------------------------------

    // Regression: #7729
    @Test
    void aPointValuedPropertyStaysExemptAndIsStillWritable() {
      database.transaction(
          () -> database.command("opencypher", "MATCH (t:T) SET t.loc = point({x: 1.0, y: 2.0, crs: 'cartesian'})"));

      final Object loc = single("MATCH (t:T) RETURN t.loc AS loc").getProperty("loc");
      assertThat(loc).isInstanceOf(Map.class);
      assertThat((Map<String, Object>) loc).containsEntry("x", 1.0).containsEntry("y", 2.0);
    }

    // Regression: #7729
    @Test
    void aMapSmuggledUnderAPointShapedKeyIsStillRefused() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
          "MATCH (t:T) SET t.loc = {x: 1.0, y: 2.0, crs: 'cartesian', payload: {secret: 1}}")))
          .isInstanceOf(InvalidPropertyTypeException.class);
    }
  }

  // Regression: #14017
  /**
   * Issue #14017: in a map projection {@code .*} is applied before the other items, wherever it is written, so an explicit entry written before it is kept and a selector
   * or entry after it overrides it. The null handling and the null receiver of the projection are pinned too (a mutation batch on MapProjectionExpression found them
   * unpinned). Every answer was read from a live Neo4j 5.26.33.
   */
  @Nested
  class MapProjectionAllProperties extends TestHelper {
    @Test
    void allPropertiesIsAppliedFirstWhereverItIsWritten() {
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, a: 9} AS v")).isEqualTo(map("a", 9L, "b", 2L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, .*} AS v")).isEqualTo(map("a", 9L, "b", 2L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, .*, .b} AS v")).isEqualTo(map("a", 9L, "b", 2L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: null, .*} AS v")).isEqualTo(map("a", null, "b", 2L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {k: n.a + 1, .*} AS v")).isEqualTo(map("k", 2L, "a", 1L, "b", 2L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, .a} AS v")).isEqualTo(map("a", 1L, "b", 2L));
      // a repeated .* is still applied once, first: the entry written between the two is kept
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, a: 9, .*} AS v")).isEqualTo(map("a", 9L, "b", 2L));
    }

    @Test
    void aSelectorAndAnExplicitEntryOverrideEachOtherInTheOrderWritten() {
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, .a} AS v")).isEqualTo(map("a", 1L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.a, a: 9} AS v")).isEqualTo(map("a", 9L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, a: 9, .a} AS v")).isEqualTo(map("a", 1L, "b", 2L));
      assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, a: 8} AS v")).isEqualTo(map("a", 8L));
    }

    @Test
    void aMissingPropertyAndANullValueAreKeptAsNullEntries() {
      assertThat(value("CREATE (n:MPX {a:1}) RETURN n {.missing} AS v")).isEqualTo(map("missing", null));
      assertThat(value("CREATE (n:MPX {a:1}) RETURN n {.a, .missing} AS v")).isEqualTo(map("a", 1L, "missing", null));
      assertThat(value("CREATE (n:MPX {a:1}) RETURN n {k: null} AS v")).isEqualTo(map("k", null));
      assertThat(value("CREATE (n:MPX {a:1}) RETURN n {.a, k: null, j: 2} AS v")).isEqualTo(map("a", 1L, "j", 2L, "k", null));
      assertThat(value("WITH {a:1} AS m RETURN m {.zz} AS v")).isEqualTo(map("zz", null));
    }

    @Test
    void aNullReceiverIsNullAndAnEmptyProjectionIsAnEmptyMap() {
      assertThat(value("WITH null AS n RETURN n {.a} AS v")).isNull();
      assertThat(value("WITH null AS n RETURN n {} AS v")).isNull();
      assertThat(value("CREATE (n:MPX {a:1}) RETURN n {} AS v")).isEqualTo(Map.of());
      assertThat(value("CREATE (n:MPX {a:1, b:'x'}) RETURN n {.a} AS v")).isEqualTo(map("a", 1L));
    }

    private static Map<String, Object> map(final Object... keysAndValues) {
      final Map<String, Object> map = new HashMap<>();
      for (int i = 0; i < keysAndValues.length; i += 2)
        map.put((String) keysAndValues[i], keysAndValues[i + 1]);
      return map;
    }

    private Object value(final String query) {
      try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
        final Object value = rs.next().getProperty("v");
        if (value instanceof Map<?, ?> m) {
          final Map<String, Object> result = new HashMap<>();
          m.forEach((k, v) -> result.put((String) k, v instanceof Integer i ? (Object) i.longValue() : v));
          return result;
        }
        return value;
      }
    }
  }
}
