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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the targets of SQL write statements: a bucket given as a parameter to UPDATE, SELECT, TRAVERSE,
 * DELETE and UPSERT is the bucket of each run, UPSERT refuses an edge type (or its bucket) before writing anything, and
 * CREATE EDGE refuses an endpoint that is not a vertex as a caller mistake, leaving no edge behind.
 */
class SqlWriteTargetTest extends TestHelper {
  /*
   * Regression test for issue #12480: an {@code UPDATE} whose target is a bucket named by an input parameter
   * ({@code UPDATE bucket::name}, {@code UPDATE bucket:?}) failed with a {@code NullPointerException} while it was planned. The read
   * side ({@code SELECT FROM bucket::name}) resolved the parameter, the write side read the bucket number of a target that has none.
   * The statement fails before any row is read, so it failed with or without {@code UPSERT}.
   */
  /** A vertex type of two buckets, a row in each: Rome in the first, Paris in the second. */
  private List<Bucket> cityWithTwoBuckets() {
    final VertexType type = database.getSchema().createVertexType("City", 2);
    type.createProperty("name", Type.STRING);
    final List<Bucket> buckets = type.getBuckets(false);
    assertThat(buckets).hasSize(2);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO bucket:" + buckets.get(0).getName() + " SET name = 'Rome'");
      database.command("sql", "INSERT INTO bucket:" + buckets.get(1).getName() + " SET name = 'Paris'");
    });
    assertThat(visits(1)).isZero();
    return buckets;
  }

  // Regression: #12480
  @Test
  void updateOfABucketGivenAsANamedParameterUpdatesOnlyThatBucket() {
    final List<Bucket> buckets = cityWithTwoBuckets();

    final long updated = update("UPDATE bucket::name SET visits = 1", Map.of("name", buckets.get(0).getName()));

    assertThat(updated).isEqualTo(1L);
    assertThat(visits(1)).isEqualTo(1L);
    assertThat(visitedCities()).containsExactly("Rome");
  }

  // Regression: #12480
  @Test
  void updateOfABucketGivenAsAPositionalParameterUpdatesOnlyThatBucket() {
    final List<Bucket> buckets = cityWithTwoBuckets();

    final long[] updated = new long[1];
    database.transaction(() -> updated[0] = count(
        database.command("sql", "UPDATE bucket:? SET visits = 1 WHERE name = ?", buckets.get(1).getName(), "Paris")));

    assertThat(updated[0]).isEqualTo(1L);
    assertThat(visitedCities()).containsExactly("Paris");
  }

  // Regression: #12480
  @Test
  void theWhereClauseStillFiltersWithinTheBucketGivenAsAParameter() {
    final List<Bucket> buckets = cityWithTwoBuckets();

    // Paris lives in the second bucket: nothing of the first one matches
    final long updated = update("UPDATE bucket::name SET visits = 1 WHERE name = 'Paris'", Map.of("name", buckets.get(0).getName()));

    assertThat(updated).isZero();
    assertThat(visits(1)).isZero();
  }

  // Regression: #12480
  @Test
  void aSecondRunWithAnotherBucketDoesNotReuseTheFirstOne() {
    final List<Bucket> buckets = cityWithTwoBuckets();
    final String statement = "UPDATE bucket::name SET visits = visits + 1";
    database.transaction(() -> database.command("sql", "UPDATE City SET visits = 0"));

    // the same statement text, a different bucket each time: a plan that kept the first bucket would update Rome four times
    assertThat(update(statement, Map.of("name", buckets.get(0).getName()))).isEqualTo(1L);
    assertThat(update(statement, Map.of("name", buckets.get(1).getName()))).isEqualTo(1L);
    assertThat(update(statement, Map.of("name", buckets.get(1).getName()))).isEqualTo(1L);
    assertThat(update(statement, Map.of("name", buckets.get(0).getName()))).isEqualTo(1L);

    assertThat(visitsOf("Rome")).isEqualTo(2);
    assertThat(visitsOf("Paris")).isEqualTo(2);
  }

  // Regression: #12480
  /**
   * The read side of the same statement: its plan is cached under the text of the statement, so a plan that kept the bucket of the
   * first execution would answer the rows of that bucket to every later one, and the UPDATE built on it would read one bucket and
   * save into another.
   */
  @Test
  void aSelectOfABucketGivenAsAParameterReadsTheBucketOfEachRun() {
    final List<Bucket> buckets = cityWithTwoBuckets();
    final String statement = "SELECT name FROM bucket::name";

    for (int i = 0; i < 3; i++) {
      assertThat(namesIn(statement, Map.of("name", buckets.get(0).getName()))).containsExactly("Rome");
      assertThat(namesIn(statement, Map.of("name", buckets.get(1).getName()))).containsExactly("Paris");
    }
  }

  // Regression: #12480
  @Test
  void aSelectOfABucketGivenAsAPositionalParameterReadsTheBucketOfEachRun() {
    final List<Bucket> buckets = cityWithTwoBuckets();

    for (int i = 0; i < 3; i++) {
      assertThat(database.query("sql", "SELECT name FROM bucket:?", buckets.get(0).getName()).stream()
          .map(r -> r.<String>getProperty("name")).toList()).containsExactly("Rome");
      assertThat(database.query("sql", "SELECT name FROM bucket:?", buckets.get(1).getName()).stream()
          .map(r -> r.<String>getProperty("name")).toList()).containsExactly("Paris");
    }
  }

  // Regression: #12480
  @Test
  void aTraverseFromABucketGivenAsAParameterWalksTheBucketOfEachRun() {
    final List<Bucket> buckets = cityWithTwoBuckets();
    final String statement = "TRAVERSE out() FROM bucket::name MAXDEPTH 1";

    for (int i = 0; i < 2; i++) {
      assertThat(namesIn(statement, Map.of("name", buckets.get(0).getName()))).containsExactly("Rome");
      assertThat(namesIn(statement, Map.of("name", buckets.get(1).getName()))).containsExactly("Paris");
    }
  }

  // Regression: #12480
  @Test
  void deleteFromABucketGivenAsAParameterDeletesOnlyTheBucketOfEachRun() {
    final List<Bucket> buckets = cityWithTwoBuckets();
    final String statement = "DELETE FROM bucket::name";

    // the same text twice, a different bucket each time: the second run must not delete from the first bucket again
    assertThat(update(statement, Map.of("name", buckets.get(1).getName()))).isEqualTo(1L);
    assertThat(update(statement, Map.of("name", buckets.get(0).getName()))).isEqualTo(1L);

    assertThat(((Number) database.query("sql", "SELECT count(@rid) AS n FROM City").next().getProperty("n")).longValue()).isZero();
  }

  // Regression: #12480
  @Test
  void aBucketGivenAsANameAnIdOrAParameterUpdatesTheSameRows() {
    final List<Bucket> buckets = cityWithTwoBuckets();
    final Bucket second = buckets.get(1);

    assertThat(update("UPDATE bucket:" + second.getName() + " SET visits = 1", null)).isEqualTo(1L);
    assertThat(update("UPDATE bucket:" + second.getFileId() + " SET visits = 2", null)).isEqualTo(1L);
    assertThat(update("UPDATE bucket::name SET visits = 3", Map.of("name", second.getName()))).isEqualTo(1L);

    assertThat(visitsOf("Paris")).isEqualTo(3);
    assertThat(visitedCities()).containsExactly("Paris");
  }

  // Regression: #12480
  @Test
  void updateReturnAfterOfABucketGivenAsAParameterReturnsTheUpdatedRecords() {
    final List<Bucket> buckets = cityWithTwoBuckets();

    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> database.command("sql", "UPDATE bucket::name SET visits = 7 RETURN AFTER",
        Map.of("name", buckets.get(0).getName())).forEachRemaining(rows::add));

    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<String>getProperty("name")).isEqualTo("Rome");
    assertThat(rows.getFirst().<Integer>getProperty("visits")).isEqualTo(7);
  }

  // Regression: #12480
  @Test
  void anUnknownBucketGivenAsAParameterIsRefusedAsAMissingBucket() {
    cityWithTwoBuckets();

    assertThatThrownBy(() -> update("UPDATE bucket::name SET visits = 1", Map.of("name", "NoSuchBucket"))).isInstanceOf(
        SchemaException.class).hasMessageContaining("does not exist");

    assertThat(visits(1)).isZero();
  }

  // Regression: #12480
  @Test
  void aNullBucketParameterIsRefusedAsAMissingBucket() {
    cityWithTwoBuckets();
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("name", null);

    assertThatThrownBy(() -> update("UPDATE bucket::name SET visits = 1", parameters)).isInstanceOf(SchemaException.class)
        .hasMessageContaining("does not exist");

    assertThat(visits(1)).isZero();
  }

  // Regression: #12480
  @Test
  void explainOfAnUpdateOfABucketGivenAsAParameterIsPlanned() {
    final List<Bucket> buckets = cityWithTwoBuckets();

    final Result plan = database.command("sql", "EXPLAIN UPDATE bucket::name SET visits = 1",
        Map.of("name", buckets.get(0).getName())).next();

    assertThat(plan.<String>getProperty("executionPlanAsString")).contains(buckets.get(0).getName());
  }

  // Regression: #12480
  @Test
  void upsertOnABucketGivenAsAParameterCreatesTheRecordInThatBucketThenFindsIt() {
    final VertexType type = database.getSchema().createVertexType("City", 2);
    type.createProperty("name", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "name");
    final Bucket second = type.getBuckets(false).get(1);

    // once to create the vertex, once more to find it: both runs resolve the bucket from the parameter
    for (int i = 0; i < 2; i++)
      assertThat(update("UPDATE bucket::name SET visits = 1 UPSERT WHERE name = 'Rome'", Map.of("name", second.getName()))).isEqualTo(
          1L);

    assertThat(((Number) database.query("sql", "SELECT count(@rid) AS n FROM City").next().getProperty("n")).longValue()).isEqualTo(1L);
    final RID rid = database.query("sql", "SELECT FROM City WHERE name = 'Rome'").next().getIdentity().orElseThrow();
    assertThat(database.getSchema().getBucketById(rid.getBucketId()).getName()).isEqualTo(second.getName());
  }

  /** Runs the statement in its own transaction and answers the number of records it updated. */
  private long update(final String statement, final Map<String, Object> parameters) {
    final long[] updated = new long[1];
    database.transaction(() -> updated[0] = count(
        parameters == null ? database.command("sql", statement) : database.command("sql", statement, parameters)));
    return updated[0];
  }

  private static long count(final ResultSet resultSet) {
    return ((Number) resultSet.next().getProperty("count")).longValue();
  }

  private List<String> namesIn(final String statement, final Map<String, Object> parameters) {
    return database.query("sql", statement, parameters).stream().map(r -> r.<String>getProperty("name")).toList();
  }

  private long visits(final int value) {
    return ((Number) database.query("sql", "SELECT count(@rid) AS n FROM City WHERE visits = ?", value).next()
        .getProperty("n")).longValue();
  }

  private int visitsOf(final String name) {
    return database.query("sql", "SELECT visits FROM City WHERE name = ?", name).next().<Number>getProperty("visits").intValue();
  }

  /** The names of the cities that have been given a number of visits, whatever it is. */
  private List<String> visitedCities() {
    return database.query("sql", "SELECT name FROM City WHERE visits IS NOT NULL").stream().map(r -> r.<String>getProperty("name"))
        .toList();
  }

  /*
   * Regression test for issue #12418: {@code UPSERT} was accepted on an edge type and wrote an edge record whose
   * endpoints pointed at records that did not exist, a record the engine cannot read back: the second run of the same
   * statement failed with a {@code SerializationException} and the damage survived a restart of the server.
   * <p>
   * The reference page states that {@code UPSERT} is not available on edge types, because an edge always requires
   * {@code FROM} and {@code TO} endpoints, so the statement is refused and nothing is written.
   */
  // Regression: #12418
  @Test
  void upsertOnAnEdgeTypeIsRefusedAndNothingIsWritten() {
    final EdgeType type = database.getSchema().createEdgeType("Knows");
    type.createProperty("w", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "w");

    // inside a transaction: outside one the statement fails with "Transaction not begun" before it reaches the UPSERT
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Knows SET w = 1 UPSERT WHERE w = 1")))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("UPSERT is not available on the edge type 'Knows'")
        .hasMessageContaining("CREATE EDGE ... IF NOT EXISTS");

    // no edge with missing endpoints, and no record that cannot be decoded again
    assertThat(storedEdges()).isZero();
  }

  // Regression: #12418
  @Test
  void upsertOnAnEdgeTypeIsRefusedAlsoWhenTheEdgeAlreadyExists() {
    final EdgeType type = database.getSchema().createEdgeType("Knows");
    type.createProperty("w", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "w");

    database.getSchema().createVertexType("Person");
    database.transaction(() -> {
      final var alice = database.newVertex("Person").save();
      final var bob = database.newVertex("Person").save();
      alice.newEdge("Knows", bob).set("w", 1).save();
    });

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Knows SET w = 2 UPSERT WHERE w = 1")))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("UPSERT is not available on the edge type 'Knows'");

    assertThat(storedEdges()).isEqualTo(1L);
  }

  // Regression: #12418
  @Test
  void upsertOnAVertexTypeStillCreatesTheVertex() {
    final var type = database.getSchema().createVertexType("City");
    type.createProperty("name", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "name");

    database.transaction(() -> database.command("sql", "UPDATE City SET name = 'Rome' UPSERT WHERE name = 'Rome'"));

    assertThat(stored("City")).isEqualTo(1L);
    final Object name = database.query("sql", "SELECT name FROM City").next().getProperty("name");
    assertThat(name).isEqualTo("Rome");
  }

  // Regression: #12418
  @Test
  void upsertOnAnEdgeTypeWithNoUniqueIndexIsRefusedForTheEdgeTypeNotForTheIndex() {
    database.getSchema().createEdgeType("Knows").createProperty("w", Type.INTEGER);

    assertRefusedOnKnows("UPDATE Knows SET w = 1 UPSERT WHERE w = 1", null);
    assertThat(storedEdges()).isZero();
  }

  // Regression: #12418
  @Test
  void upsertOnTheBucketOfAnEdgeTypeIsRefusedByNameByIdAndByParameter() {
    final EdgeType type = edgeTypeWithUniqueIndex();
    final var bucket = type.getBuckets(false).getFirst();

    assertRefusedOnKnows("UPDATE bucket:" + bucket.getName() + " SET w = 1 UPSERT WHERE w = 1", null);
    assertRefusedOnKnows("UPDATE bucket:" + bucket.getFileId() + " SET w = 1 UPSERT WHERE w = 1", null);
    assertRefusedOnKnows("UPDATE bucket::name SET w = 1 UPSERT WHERE w = 1", Map.of("name", bucket.getName()));
    assertThat(storedEdges()).isZero();
  }

  // Regression: #12418
  @Test
  void upsertOnAnEdgeTypeGivenAsAParameterIsRefused() {
    edgeTypeWithUniqueIndex();

    assertRefusedOnKnows("UPDATE :target SET w = 1 UPSERT WHERE w = 1", Map.of("target", "Knows"));
    assertThat(storedEdges()).isZero();
  }

  // Regression: #12418
  @Test
  void explainOfAnUpsertOnAnEdgeTypeIsRefusedToo() {
    edgeTypeWithUniqueIndex();

    assertRefusedOnKnows("EXPLAIN UPDATE Knows SET w = 1 UPSERT WHERE w = 1", null);
  }

  // Regression: #12418
  @Test
  void upsertOnAVertexTypeGivenAsAParameterCreatesTheVertexThenFindsIt() {
    final var type = database.getSchema().createVertexType("City");
    type.createProperty("name", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "name");

    // once to create the vertex, once more to find it: the target is resolved the same way on both paths
    for (int i = 0; i < 2; i++)
      database.transaction(
          () -> database.command("sql", "UPDATE :target SET visits = 1 UPSERT WHERE name = 'Rome'", Map.of("target", "City")));

    assertThat(stored("City")).isEqualTo(1L);
    assertThat(database.query("sql", "SELECT FROM City").next().getRecord().orElseThrow().asVertex()).isNotNull();
  }

  // Regression: #12418
  /**
   * The root cause, whoever the caller is: a null endpoint is not written at all, so the record starts with its properties where
   * the two vertex pointers are read back. The generic record factory hands out such an edge, and saving it is now refused.
   */
  @Test
  void anEdgeWithNoEndpointsIsNeverWritten() {
    final EdgeType type = database.getSchema().createEdgeType("Knows");

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument edge = (MutableDocument) ((DatabaseInternal) database).getRecordFactory()
          .newMutableRecord(database, type);
      edge.set("w", 1).save();
    })).isInstanceOf(SerializationException.class).hasMessageContaining("Knows").hasMessageContaining("@out");

    assertThat(storedEdges()).isZero();
  }

  private EdgeType edgeTypeWithUniqueIndex() {
    final EdgeType type = database.getSchema().createEdgeType("Knows");
    type.createProperty("w", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "w");
    return type;
  }

  private void assertRefusedOnKnows(final String statement, final Map<String, Object> parameters) {
    assertThatThrownBy(() -> database.transaction(() -> {
      if (parameters == null)
        database.command("sql", statement);
      else
        database.command("sql", statement, parameters);
    })).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("UPSERT is not available on the edge type 'Knows'");
  }

  private long storedEdges() {
    return stored("Knows");
  }

  /** The records the type holds, counted from storage (count(@rid)), not from the bucket's metadata counter. */
  private long stored(final String typeName) {
    return ((Number) database.query("sql", "SELECT count(@rid) AS n FROM " + typeName).next().getProperty("n")).longValue();
  }

  /*
   * Issue #12425: a graph statement refused for a mistake of the caller has to say so with a typed exception the servers
   * answer as a client error (HTTP 400, Postgres 42804, Bolt VALIDATION), not with a plain {@code CommandExecutionException}
   * (HTTP 500) and never with the raw {@link ClassCastException} of a record cast. A refused statement writes nothing.
   */
  private RID vertexRid;

  private RID otherVertexRid;

  private RID documentRid;

  private RID edgeRid;

  // Regression: #12425
  @Test
  void aDocumentRidLiteralAsAnEndpointIsRefusedAndNamed() {
    createFixtures();

    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM " + documentRid + " TO " + vertexRid, "document", documentRid);
    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM " + vertexRid + " TO " + documentRid, "document", documentRid);
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void aDocumentRidGivenAsAStringIsRefusedAndNamedNotAnsweredAsMissing() {
    createFixtures();

    // the record exists: a "record not found" would be a wrong answer, the endpoint is the wrong kind of record
    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM ? TO ?", "document", documentRid, documentRid.toString(),
        vertexRid.toString());
    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM ? TO ?", "document", documentRid, vertexRid.toString(),
        documentRid.toString());
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void anEdgeAsAnEndpointIsRefusedAndNamed() {
    createFixtures();

    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM " + edgeRid + " TO " + vertexRid, "edge", edgeRid);
    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM ? TO ?", "edge", edgeRid, vertexRid.toString(), edgeRid.toString());
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void aQueryThatReturnsADocumentOrAnEdgeAsAnEndpointIsRefusedAndNamed() {
    createFixtures();

    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM (SELECT FROM Doc12425) TO (SELECT FROM V12425)", "document", documentRid);
    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM (SELECT FROM V12425) TO (SELECT FROM Doc12425)", "document", documentRid);
    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM (SELECT FROM Wire12425) TO (SELECT FROM V12425)", "edge", edgeRid);
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void aProjectedRidOfADocumentIsRefusedAndNamed() {
    createFixtures();

    assertRefusedAsNotAVertex("CREATE EDGE Link12425 FROM (SELECT @rid AS rid FROM Doc12425) TO (SELECT FROM V12425)", "document",
        documentRid);
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void aDocumentAmongSeveralEndpointsLeavesNoEdgeOfTheOnesBeforeIt() {
    createFixtures();

    // the endpoints are read one at a time: the edge to the first vertex is built before the document is reached, and the
    // refused statement must not leave it behind once its transaction ends
    database.begin();
    try {
      assertThatThrownBy(() -> drainCommand("CREATE EDGE Link12425 FROM " + vertexRid + " TO [" + otherVertexRid + ", " + documentRid + "]"))//
          .isExactlyInstanceOf(TypeMismatchException.class)//
          .hasMessageContaining("the document " + documentRid + " is not a vertex");
    } finally {
      database.rollback();
    }

    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void anEndpointThatIsNotARecordAtAllIsRefused() {
    createFixtures();

    assertThatThrownBy(() -> inTransaction("CREATE EDGE Link12425 FROM ? TO ?", "nothing", vertexRid.toString()))//
        .isExactlyInstanceOf(TypeMismatchException.class)//
        .hasMessageContaining("Invalid vertex for edge creation: nothing");
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void aRidThatNamesNothingIsStillRecordNotFound() {
    createFixtures();

    // not a mistake of the kind above: the RID is well-formed and the record is simply not there
    assertThatThrownBy(
        () -> inTransaction("CREATE EDGE Link12425 FROM ? TO ?", "#" + documentRid.getBucketId() + ":99999", vertexRid.toString()))//
        .isInstanceOf(RecordNotFoundException.class);
    assertThat(linkCount()).isZero();
  }

  // Regression: #12425
  @Test
  void validEndpointsStillMakeTheEdge() {
    createFixtures();

    inTransaction("CREATE EDGE Link12425 FROM " + vertexRid + " TO " + otherVertexRid);
    inTransaction("CREATE EDGE Link12425 FROM ? TO ?", otherVertexRid.toString(), vertexRid.toString());
    inTransaction("CREATE EDGE Link12425 FROM (SELECT FROM V12425 WHERE k = 'a') TO (SELECT @rid FROM V12425 WHERE k = 'b')");

    assertThat(linkCount()).isEqualTo(3L);
  }

  // Regression: #12425
  @ParameterizedTest
  @ValueSource(strings = { "garbage", "#1", "#1:2:3:4", "#1:a:3", "#a:b", "#1:", "#:1" })
  void aRidThatIsNotARidIsRefusedAsATypeMismatch(final String text) {
    createFixtures();

    assertThatThrownBy(() -> {
      try (final ResultSet resultSet = database.query("sql", "MATCH {rid: '" + text + "', as: p} RETURN p")) {
        while (resultSet.hasNext())
          resultSet.next();
      }
    })//
        .isExactlyInstanceOf(TypeMismatchException.class)//
        .hasMessageContaining("Cannot convert to RID: " + text);
  }

  private void assertRefusedAsNotAVertex(final String sql, final String kind, final RID offender, final Object... parameters) {
    assertThatThrownBy(() -> inTransaction(sql, parameters))//
        .isExactlyInstanceOf(TypeMismatchException.class)//
        .as("the refusal is a typed one, with no Java cast exception under it: %s", sql)//
        .hasNoCause()//
        .hasMessage("Invalid vertex for edge creation: the " + kind + " " + offender + " is not a vertex");
  }

  private void inTransaction(final String sql, final Object... parameters) {
    database.transaction(() -> drainCommand(sql, parameters));
  }

  /** Runs the command to its end: the statements are lazy, and one that is not pulled does nothing. */
  private void drainCommand(final String sql, final Object... parameters) {
    try (final ResultSet resultSet = database.command("sql", sql, parameters)) {
      while (resultSet.hasNext())
        resultSet.next();
    }
  }

  /** The count of the stored links, read by a scan: the counter {@code count(*)} answers from is not ground truth. */
  private long linkCount() {
    try (final ResultSet resultSet = database.query("sql", "SELECT count(@rid) AS n FROM Link12425")) {
      return resultSet.next().<Number>getProperty("n").longValue();
    }
  }

  private void createFixtures() {
    database.getSchema().createVertexType("V12425");
    database.getSchema().createEdgeType("Link12425");
    database.getSchema().createEdgeType("Wire12425");
    database.getSchema().createDocumentType("Doc12425");

    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V12425").set("k", "a").save();
      final MutableVertex b = database.newVertex("V12425").set("k", "b").save();
      vertexRid = a.getIdentity();
      otherVertexRid = b.getIdentity();
      documentRid = database.newDocument("Doc12425").set("k", "d").save().getIdentity();
      edgeRid = a.newEdge("Wire12425", b).getIdentity();
    });
  }
}
