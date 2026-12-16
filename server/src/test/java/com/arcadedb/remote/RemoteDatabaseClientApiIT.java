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
package com.arcadedb.remote;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Methods of the HTTP {@link RemoteDatabase} client API answer what the embedded API answers: whole-result iteration, the schema
 * cache, record factories, vertex neighbourhood paging and index lookups.
 * <p>
 * Each nested class keeps its own server fixture.
 */
class RemoteDatabaseClientApiIT {
  // Regression: #12185
  // The driver's own whole-result reads (iterateType, iterateBucket) and the streaming API stopped at the
  // server's default row limit, while countType() reported every record. The server cap is lowered to 50 so 120 records
  // cross it.
  @Nested
  class IterationBeyondTheDefaultLimit extends BaseGraphServerTest {
    private static final int    CAP       = 50;
    private static final int    CEILING   = 100;
    private static final int    RECORDS   = 120;
    private static final String TYPE_NAME = "Item12185";

    @Override
    protected void onServerConfiguration(final ContextConfiguration config) {
      config.setValue(GlobalConfiguration.SERVER_HTTP_QUERY_DEFAULT_LIMIT, CAP);
    }

    @BeforeEach
    void createRecords() {
      final Database database = getServerDatabase(0, getDatabaseName());
      // ONE BUCKET, SO iterateBucket() ON IT COVERS THE WHOLE TYPE
      database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument(TYPE_NAME).set("i", i).save();
      });
    }

    @Test
    void iterateTypeYieldsEveryRecord() {
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        assertThat(remote.countType(TYPE_NAME, true)).isEqualTo(RECORDS);
        assertThat(count(remote.iterateType(TYPE_NAME, true))).isEqualTo(RECORDS);
        assertThat(count(remote.iterateType(TYPE_NAME, false))).isEqualTo(RECORDS);
      }
    }

    @Test
    void iterateBucketYieldsEveryRecord() {
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        final String bucket = remote.getSchema().getType(TYPE_NAME).getBuckets(false).getFirst().getName();
        assertThat(remote.countBucket(bucket)).isEqualTo(RECORDS);
        assertThat(count(remote.iterateBucket(bucket))).isEqualTo(RECORDS);
      }
    }

    @Test
    void iterationIgnoresTheApplicationRowCap() {
      // setMaxResultRows() caps the commands the application writes; an iteration is "every record of the type"
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        remote.setMaxResultRows(10);
        assertThat(count(remote.iterateType(TYPE_NAME, true))).isEqualTo(RECORDS);
      }
    }

    @Test
    void queryStreamYieldsEveryRow() {
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        try (final ResultSet rs = remote.queryStream("sql", "SELECT i FROM " + TYPE_NAME, Map.of())) {
          assertThat(rs.stream().count()).isEqualTo(RECORDS);
        }
        try (final ResultSet rs = remote.commandStream("sql", "SELECT i FROM " + TYPE_NAME, Map.of())) {
          assertThat(rs.stream().count()).isEqualTo(RECORDS);
        }
      }
    }

    @Test
    void queryStreamStillHonorsTheApplicationRowCap() {
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        remote.setMaxResultRows(30);
        try (final ResultSet rs = remote.queryStream("sql", "SELECT i FROM " + TYPE_NAME, Map.of())) {
          assertThat(rs.stream().count()).isEqualTo(30);
        }
      }
    }

    @Test
    void aWholeTypeAboveTheServerCeilingIsRefusedNotCut() {
      // The hard ceiling is the operator's bound on one response, and asking for every row cannot widen it. What the driver
      // must never do is end short without saying so, which is the defect: the buffered iteration is refused (HTTP 413)
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING);
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        assertThatThrownBy(() -> remote.iterateType(TYPE_NAME, true)).hasMessageContaining("maximum of " + CEILING + " rows");
        assertThatThrownBy(() -> remote.iterateType(TYPE_NAME, false)).hasMessageContaining("maximum of " + CEILING + " rows");

        final String bucket = remote.getSchema().getType(TYPE_NAME).getBuckets(false).getFirst().getName();
        assertThatThrownBy(() -> remote.iterateBucket(bucket)).hasMessageContaining("maximum of " + CEILING + " rows");
      } finally {
        resetCeiling();
      }
    }

    @Test
    void aStreamAboveTheServerCeilingEndsWithAnErrorNotAShortResult() {
      // A 200 is already on the wire when the ceiling is reached, so the refusal travels in band: reading past the rows
      // that fit raises, it does not look like a stream that ended on its own
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, CEILING);
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        assertThatThrownBy(() -> {
          try (final ResultSet rs = remote.queryStream("sql", "SELECT i FROM " + TYPE_NAME, Map.of())) {
            rs.stream().count();
          }
        }).hasMessageContaining("maximum of " + CEILING + " rows");
      } finally {
        resetCeiling();
      }
    }

    @Test
    void aStreamWithinTheServerCeilingIsStreamedInFull() {
      // The ceiling is above the record count here, so asking for every row must return every row (and not be refused)
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, RECORDS + 5);
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        assertThat(count(remote.iterateType(TYPE_NAME, true))).isEqualTo(RECORDS);
        try (final ResultSet rs = remote.queryStream("sql", "SELECT i FROM " + TYPE_NAME, Map.of())) {
          assertThat(rs.stream().count()).isEqualTo(RECORDS);
        }
      } finally {
        resetCeiling();
      }
    }

    @Test
    void bufferedQueryKeepsTheServerDefaultCap() {
      // Unchanged on purpose: the buffered query() is capped by the server default and warns (issue #5711)
      try (final RemoteDatabase remote = newRemoteDatabase()) {
        try (final ResultSet rs = remote.query("sql", "SELECT i FROM " + TYPE_NAME)) {
          assertThat(rs.stream().count()).isEqualTo(CAP);
        }
      }
    }

    private void resetCeiling() {
      getServer(0).getConfiguration()
          .setValue(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS, GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS.getDefValue());
    }

    private static long count(final Iterator<Record> iterator) {
      long n = 0;
      while (iterator.hasNext()) {
        iterator.next();
        n++;
      }
      return n;
    }

    private RemoteDatabase newRemoteDatabase() {
      return new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    }
  }

  // Regression: #12188
  // A property dropped or renamed stayed in the remote client's cached type for the life of the connection,
  // {@link RemoteSchema#reload()} included, and its declared type kept decoding the values of the records read through it.
  @Nested
  class DroppedOrRenamedProperty extends BaseGraphServerTest {
    @Override
    protected String getDatabaseName() {
      return "issue12188";
    }

    @Test
    void droppedAndRenamedPropertiesLeaveTheCachedType() {
      final RemoteDatabase database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      try {
        final Schema schema = database.getSchema();
        final DocumentType type = schema.createDocumentType("Doc12188");
        type.createProperty("created", Type.DATETIME);
        type.createProperty("oldName", Type.STRING);

        schema.getType("Doc12188").dropProperty("created");
        assertThat(schema.getType("Doc12188").existsProperty("created")).isFalse();
        assertThat(schema.getType("Doc12188").getPropertyNames()).containsExactly("oldName");

        schema.getType("Doc12188").renameProperty("oldName", "newName");
        assertThat(schema.getType("Doc12188").getPropertyNames()).containsExactly("newName");

        ((RemoteSchema) schema).reload();
        assertThat(schema.getType("Doc12188").getPropertyNames()).containsExactly("newName");

        // the dropped declarations no longer decode the record: it reads the way a new connection and the embedded API read it
        final RID rid = database.command("sql", "INSERT INTO Doc12188 SET created = 1700000000000, oldName = 42").next()
            .getIdentity().get();
        final var read = database.lookupByRID(rid, true).asDocument();
        assertThat(read.get("created")).isEqualTo(1700000000000L);
        assertThat(read.get("oldName")).isEqualTo(42);
      } finally {
        database.close();
      }
    }

    @Test
    void propertyDroppedByAnotherClientLeavesTheCacheOnReload() {
      final RemoteDatabase database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      final RemoteDatabase other = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      try {
        database.getSchema().createDocumentType("Other12188").createProperty("gone", Type.STRING);
        assertThat(database.getSchema().getType("Other12188").existsProperty("gone")).isTrue();

        other.command("sql", "DROP PROPERTY Other12188.gone");
        ((RemoteSchema) database.getSchema()).reload();

        assertThat(database.getSchema().getType("Other12188").existsProperty("gone")).isFalse();
        assertThat(database.getSchema().getType("Other12188").getPropertyNames()).isEmpty();
      } finally {
        other.close();
        database.close();
      }
    }

    @Test
    void propertyDeclaredAgainWithAnotherTypeByAnotherClientDecodesWithTheNewType() {
      final RemoteDatabase database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      final RemoteDatabase other = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      try {
        database.getSchema().createDocumentType("Again12188").createProperty("stamp", Type.DATETIME);
        assertThat(database.getSchema().getType("Again12188").getProperty("stamp").getType()).isEqualTo(Type.DATETIME);

        // the name never leaves the schema, so only the declaration tells that it is another property now
        other.command("sql", "DROP PROPERTY Again12188.stamp");
        other.command("sql", "CREATE PROPERTY Again12188.stamp LONG");
        ((RemoteSchema) database.getSchema()).reload();

        assertThat(database.getSchema().getType("Again12188").getProperty("stamp").getType()).isEqualTo(Type.LONG);
        final RID rid = database.command("sql", "INSERT INTO Again12188 SET stamp = 1700000000000").next().getIdentity().get();
        assertThat(database.lookupByRID(rid, true).asDocument().get("stamp")).isEqualTo(1700000000000L);
      } finally {
        other.close();
        database.close();
      }
    }

    @Test
    void constraintClearedByAnotherClientLeavesTheCachedProperty() {
      final RemoteDatabase database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      final RemoteDatabase other = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      try {
        database.getSchema().createDocumentType("Cleared12188").createProperty("code", Type.STRING);
        other.command("sql", "ALTER PROPERTY Cleared12188.code MANDATORY true");
        other.command("sql", "ALTER PROPERTY Cleared12188.code MIN 2");
        ((RemoteSchema) database.getSchema()).reload();
        assertThat(database.getSchema().getType("Cleared12188").getProperty("code").isMandatory()).isTrue();
        assertThat(database.getSchema().getType("Cleared12188").getProperty("code").getMin()).isEqualTo("2");

        other.command("sql", "ALTER PROPERTY Cleared12188.code MANDATORY false");
        other.command("sql", "ALTER PROPERTY Cleared12188.code MIN null");
        ((RemoteSchema) database.getSchema()).reload();

        assertThat(database.getSchema().getType("Cleared12188").getProperty("code").isMandatory()).isFalse();
        assertThat(database.getSchema().getType("Cleared12188").getProperty("code").getMin()).isNull();
      } finally {
        other.close();
        database.close();
      }
    }
  }

  // Regression: #12190
  // {@code newEmbeddedDocument()} on a remote record threw a NullPointerException, {@code newDocument()} on a vertex
  // type saved a vertex, and {@code newVertex()} on a document type threw a ClassCastException.
  @Nested
  class RecordFactories extends BaseGraphServerTest {
    private RemoteDatabase database;

    @Override
    protected String getDatabaseName() {
      return "issue12190";
    }

    @BeforeEach
    void openAndPopulate() {
      database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      database.command("sql", "create document type Doc12190");
      database.command("sql", "create document type Address12190");
      database.command("sql", "create vertex type Person12190");
      database.command("sql", "create document type Note12190");
      database.command("sql", "create edge type Knows12190");
    }

    @AfterEach
    void closeDatabase() {
      if (database != null)
        database.close();
    }

    @Test
    void newEmbeddedDocumentIsSavedWithItsOwner() {
      final MutableDocument doc = database.newDocument("Doc12190");
      doc.set("name", "owner");
      final MutableEmbeddedDocument address = doc.newEmbeddedDocument("Address12190", "address");
      address.set("city", "Rome");
      final MutableEmbeddedDocument nested = address.newEmbeddedDocument("Address12190", "previous");
      nested.set("city", "Milan");
      doc.save();

      try (final ResultSet rs = database.query("sql",
          "SELECT address.city AS city, address.@type AS type, address.previous.city AS previousCity FROM " + doc.getIdentity())) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("city")).isEqualTo("Rome");
        assertThat(row.<String>getProperty("type")).isEqualTo("Address12190");
        assertThat(row.<String>getProperty("previousCity")).isEqualTo("Milan");
      }
    }

    @Test
    void newEmbeddedDocumentInListAndMap() {
      final MutableDocument doc = database.newDocument("Doc12190");
      doc.set("addresses", new ArrayList<>());
      doc.newEmbeddedDocument("Address12190", "addresses").set("city", "Rome");
      doc.newEmbeddedDocument("Address12190", "addresses").set("city", "Milan");
      doc.newEmbeddedDocument("Address12190", "byName", "home").set("city", "Turin");
      doc.save();

      try (final ResultSet rs = database.query("sql",
          "SELECT addresses.city AS cities, byName.home.city AS home FROM " + doc.getIdentity())) {
        final Result row = rs.next();
        assertThat(row.<List<String>>getProperty("cities")).containsExactly("Rome", "Milan");
        assertThat(row.<String>getProperty("home")).isEqualTo("Turin");
      }
    }

    @Test
    void newEmbeddedDocumentOnAVertex() {
      final MutableVertex vertex = database.newVertex("Person12190");
      vertex.newEmbeddedDocument("Address12190", "address").set("city", "Rome");
      vertex.save();

      try (final ResultSet rs = database.query("sql", "SELECT address.city AS city FROM " + vertex.getIdentity())) {
        assertThat(rs.next().<String>getProperty("city")).isEqualTo("Rome");
      }
    }

    @Test
    void newEmbeddedDocumentOfAVertexTypeIsRefused() {
      final MutableDocument doc = database.newDocument("Doc12190");
      assertThatThrownBy(() -> doc.newEmbeddedDocument("Person12190", "address"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Person12190");
    }

    @Test
    void newDocumentOnAVertexTypeIsRefused() {
      assertThatThrownBy(() -> database.newDocument("Person12190"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("is not a document type");
      assertThat(database.countType("Person12190", false)).isZero();
    }

    @Test
    void newVertexOnADocumentTypeIsRefused() {
      assertThatThrownBy(() -> database.newVertex("Note12190"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("is not a vertex type");
    }

    @Test
    void newDocumentAndNewVertexOnTheirOwnKindsStillWork() {
      final MutableDocument doc = database.newDocument("Note12190");
      doc.set("text", "hello");
      doc.save();
      final RID docRid = doc.getIdentity();
      assertThat(database.lookupByRID(docRid, true).asDocument().getString("text")).isEqualTo("hello");

      final MutableVertex vertex = database.newVertex("Person12190");
      vertex.set("name", "alice");
      vertex.save();
      assertThat(database.countType("Person12190", false)).isEqualTo(1);
    }

    @Test
    void newEmbeddedDocumentOnAnEdge() {
      final MutableVertex from = database.newVertex("Person12190").save();
      final MutableVertex to = database.newVertex("Person12190").save();
      final MutableEdge edge = from.newEdge("Knows12190", to);
      edge.newEmbeddedDocument("Address12190", "address").set("city", "Rome");
      edge.save();

      try (final ResultSet rs = database.query("sql", "SELECT address.city AS city FROM " + edge.getIdentity())) {
        assertThat(rs.next().<String>getProperty("city")).isEqualTo("Rome");
      }
    }

    @Test
    void newDocumentAndNewVertexOnAnEdgeTypeAreRefused() {
      assertThatThrownBy(() -> database.newDocument("Knows12190"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("is not a document type");
      assertThatThrownBy(() -> database.newVertex("Knows12190"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("is not a vertex type");
    }

    @Test
    void newDocumentOnATimeSeriesTypeIsNotRefused() {
      // as the embedded API, which accepts a time-series type next to a plain document type
      database.command("sql", "create timeseries type Metric12190 timestamp ts fields (value double)");
      assertThat(database.newDocument("Metric12190")).isNotNull();
    }

    @Test
    void typeNewRecordBuildsTheRecordOfItsKind() {
      final MutableDocument doc = database.getSchema().getType("Note12190").newRecord();
      doc.set("text", "hello");
      doc.save();
      assertThat(database.lookupByRID(doc.getIdentity(), true).asDocument().getString("text")).isEqualTo("hello");

      // a vertex type builds a vertex, as the embedded API: it used to build a document that saved a vertex
      final MutableDocument vertex = database.getSchema().getType("Person12190").newRecord();
      assertThat(vertex).isInstanceOf(MutableVertex.class);
      vertex.set("name", "alice");
      vertex.save();
      assertThat(database.lookupByRID(vertex.getIdentity(), true).asVertex().getString("name")).isEqualTo("alice");
      assertThat(database.countType("Person12190", false)).isEqualTo(1);
    }

    @Test
    void edgeTypeNewRecordIsRefused() {
      // as the embedded API: an edge needs its two vertices
      assertThatThrownBy(() -> database.getSchema().getType("Knows12190").newRecord())
          .isInstanceOf(UnsupportedOperationException.class);
    }
  }

  // Regression: #12191
  // {@link RemoteVertex} paged the neighbourhood of a vertex with SKIP over a list that changes, so deleting the
  // edges (or the vertices) while iterating removed only part of them and a concurrent delete made it skip live edges.
  @Nested
  class VertexNeighbourhoodPaging extends BaseGraphServerTest {
    private static final int LEAVES    = 4_500;
    private static final int PAGE_SIZE = 1_000;

    private RemoteDatabase database;

    @Override
    protected String getDatabaseName() {
      return "issue12191";
    }

    @BeforeEach
    void openAndPopulate() {
      database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      database.command("sql", "create vertex type V12191");
      database.command("sql", "create edge type E12191");
      database.command("sql", "create vertex V12191 set name = 'hub'");
      final StringBuilder leaves = new StringBuilder("INSERT INTO V12191 (name, i) VALUES ");
      for (int i = 0; i < LEAVES; i++)
        leaves.append(i > 0 ? ", " : "").append("('leaf', ").append(i).append(')');
      database.command("sql", leaves.toString());
      database.command("sql",
          "create edge E12191 from (select from V12191 where name = 'hub') to (select from V12191 where name = 'leaf')");
      assertThat(database.countType("E12191", true)).isEqualTo(LEAVES);
    }

    @AfterEach
    void closeDatabase() {
      if (database != null)
        database.close();
    }

    private Vertex hub() {
      return database.query("sql", "select from V12191 where name = 'hub'").next().getVertex().get();
    }

    @Test
    void deletingTheEdgesWhileIteratingDeletesThemAll() {
      int n = 0;
      for (final Edge e : hub().getEdges(Vertex.DIRECTION.OUT)) {
        e.delete();
        ++n;
      }
      assertThat(n).isEqualTo(LEAVES);
      assertThat(database.countType("E12191", true)).isZero();
    }

    @Test
    void deletingTheVerticesWhileIteratingDeletesThemAll() {
      int n = 0;
      for (final Vertex v : hub().getVertices(Vertex.DIRECTION.OUT)) {
        assertThat(v.getString("name")).isEqualTo("leaf");
        v.delete();
        ++n;
      }
      assertThat(n).isEqualTo(LEAVES);
      assertThat(database.countType("V12191", true)).isEqualTo(1);
    }

    @Test
    void edgesDeletedByAnotherClientDoNotHideLiveOnes() {
      final RemoteVertex remoteHub = new RemoteVertex(hub(), database);
      final Iterator<Edge> it = remoteHub.getEdgesPaged(Vertex.DIRECTION.OUT, PAGE_SIZE).iterator();

      final Set<RID> yielded = new HashSet<>();
      final List<RID> firstPage = new ArrayList<>();
      for (int i = 0; i < PAGE_SIZE; i++) {
        final RID rid = it.next().getIdentity();
        firstPage.add(rid);
        yielded.add(rid);
      }

      // another client deletes 100 edges this iteration already read
      final RemoteDatabase other = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
      try {
        for (int i = 0; i < 100; i++)
          other.command("sql", "delete from " + firstPage.get(i));
      } finally {
        other.close();
      }

      while (it.hasNext())
        yielded.add(it.next().getIdentity());

      assertThat(yielded).hasSize(LEAVES);
      assertThat(database.countType("E12191", true)).isEqualTo(LEAVES - 100);
    }

    @Test
    void bothDirectionsAndTypeFilterYieldEveryEdgeOnce() {
      final Vertex hub = hub();
      final Set<RID> edges = new HashSet<>();
      int n = 0;
      for (final Edge e : hub.getEdges(Vertex.DIRECTION.BOTH, "E12191")) {
        edges.add(e.getIdentity());
        ++n;
      }
      assertThat(n).isEqualTo(LEAVES);
      assertThat(edges).hasSize(LEAVES);

      final Vertex leaf = database.query("sql", "select from V12191 where name = 'leaf' and i = 7").next().getVertex().get();
      final List<Vertex> back = new ArrayList<>();
      leaf.getVertices(Vertex.DIRECTION.IN).forEach(back::add);
      assertThat(back).extracting(Vertex::getIdentity).containsExactly(hub.getIdentity());
    }

    @Test
    void bothDirectionsReturnASelfLoopTwiceAsTheEmbeddedApiDoes() {
      database.command("sql", "create edge E12191 from (select from V12191 where name = 'hub') to (select from V12191 where name = 'hub')");
      final Vertex hub = hub();
      final RID hubRid = hub.getIdentity();

      // the embedded API reads the outgoing list, then the incoming one, so a self loop sits in both
      final int[] embedded = new int[2];
      final Database embeddedDatabase = getServerDatabase(0, getDatabaseName());
      embeddedDatabase.transaction(() -> {
        final Vertex embeddedHub = embeddedDatabase.lookupByRID(hubRid, true).asVertex();
        for (final Edge e : embeddedHub.getEdges(Vertex.DIRECTION.BOTH))
          if (e.getOut().equals(e.getIn()))
            ++embedded[0];
        for (final Vertex v : embeddedHub.getVertices(Vertex.DIRECTION.BOTH))
          if (v.getIdentity().equals(hubRid))
            ++embedded[1];
      });
      assertThat(embedded).containsExactly(2, 2);

      final RemoteVertex remoteHub = new RemoteVertex(hub, database);
      int selfLoopEdges = 0;
      int total = 0;
      for (final Edge e : remoteHub.getEdgesPaged(Vertex.DIRECTION.BOTH, PAGE_SIZE)) {
        if (e.getOut().equals(e.getIn()))
          ++selfLoopEdges;
        ++total;
      }
      int selfNeighbours = 0;
      for (final Vertex v : remoteHub.getVerticesPaged(Vertex.DIRECTION.BOTH, PAGE_SIZE))
        if (v.getIdentity().equals(hubRid))
          ++selfNeighbours;

      assertThat(selfLoopEdges).isEqualTo(embedded[0]);
      assertThat(selfNeighbours).isEqualTo(embedded[1]);
      assertThat(total).isEqualTo(LEAVES + 2);
    }

    @Test
    void lightweightEdgesArePagedWithoutRepeatingOrLosingAny() {
      database.command("sql", "create vertex V12191 set name = 'lightHub'");
      final Database embeddedDatabase = getServerDatabase(0, getDatabaseName());
      final RID[] hubRid = new RID[1];
      embeddedDatabase.transaction(() -> {
        final MutableVertex lightHub = embeddedDatabase.query("sql", "select from V12191 where name = 'lightHub'").next().getVertex()
            .get().modify();
        hubRid[0] = lightHub.getIdentity();
        for (int i = 0; i < 5; i++) {
          final MutableVertex target = embeddedDatabase.newVertex("V12191").set("name", "lightLeaf").save();
          lightHub.newLightEdge("E12191", target);
          // a twin: a second lightweight edge with the same type and endpoints
          if (i == 2)
            lightHub.newLightEdge("E12191", target);
        }
        // and record-backed edges after them
        for (int i = 0; i < 3; i++)
          lightHub.newEdge("E12191", embeddedDatabase.newVertex("V12191").set("name", "recordLeaf").save());
      });

      final RemoteVertex remoteHub = new RemoteVertex(database.lookupByRID(hubRid[0]).asVertex(), database);
      for (final int pageSize : new int[] { 1, 2, 4, 100 }) {
        int edges = 0;
        for (final Edge ignored : remoteHub.getEdgesPaged(Vertex.DIRECTION.OUT, pageSize))
          ++edges;
        final Map<String, Integer> neighbours = new HashMap<>();
        for (final Vertex v : remoteHub.getVerticesPaged(Vertex.DIRECTION.OUT, pageSize))
          neighbours.merge(v.getString("name"), 1, Integer::sum);

        assertThat(edges).as("edges at page size %d", pageSize).isEqualTo(9);
        assertThat(neighbours).as("neighbours at page size %d", pageSize).containsEntry("lightLeaf", 6).containsEntry("recordLeaf", 3);
      }
    }

    @Test
    void lightweightEdgesDeletedBetweenPagesDoNotHideLiveOnes() {
      // the lightweight edges of a bucket share one RID, so the cursor resumes by the far endpoint of the last one read (the list
      // is ordered by it): deleting an edge already read, as another client can, does not move what comes next
      final int pageSize = 2;
      for (final boolean vertices : new boolean[] { false, true }) {
        final LightweightHub fixture = createLightweightHub(Vertex.DIRECTION.OUT, -1);
        final RemoteVertex remoteHub = new RemoteVertex(database.lookupByRID(fixture.hub).asVertex(), database);

        final Iterator<?> it = vertices ?
            remoteHub.getVerticesPaged(Vertex.DIRECTION.OUT, pageSize).iterator() :
            remoteHub.getEdgesPaged(Vertex.DIRECTION.OUT, pageSize).iterator();
        final List<RID> read = new ArrayList<>();
        for (int i = 0; i < pageSize; i++)
          read.add(farEndpoint(it.next(), Vertex.DIRECTION.OUT));

        deleteLightweightEdge(fixture.hub, read.getFirst(), Vertex.DIRECTION.OUT);

        while (it.hasNext())
          read.add(farEndpoint(it.next(), Vertex.DIRECTION.OUT));

        assertThat(read).as("%s of the lightweight hub", vertices ? "vertices" : "edges")
            .containsExactlyInAnyOrderElementsOf(fixture.leaves);
      }
    }

    @Test
    void incomingLightweightEdgesDeletedBetweenPagesDoNotHideLiveOnes() {
      final int pageSize = 3;
      for (final boolean vertices : new boolean[] { false, true }) {
        final LightweightHub fixture = createLightweightHub(Vertex.DIRECTION.IN, -1);
        final RemoteVertex remoteHub = new RemoteVertex(database.lookupByRID(fixture.hub).asVertex(), database);

        final Iterator<?> it = vertices ?
            remoteHub.getVerticesPaged(Vertex.DIRECTION.IN, pageSize).iterator() :
            remoteHub.getEdgesPaged(Vertex.DIRECTION.IN, pageSize).iterator();
        final List<RID> read = new ArrayList<>();
        for (int i = 0; i < pageSize; i++)
          read.add(farEndpoint(it.next(), Vertex.DIRECTION.IN));

        deleteLightweightEdge(fixture.hub, read.getFirst(), Vertex.DIRECTION.IN);

        while (it.hasNext())
          read.add(farEndpoint(it.next(), Vertex.DIRECTION.IN));

        assertThat(read).as("%s of the lightweight hub", vertices ? "vertices" : "edges")
            .containsExactlyInAnyOrderElementsOf(fixture.leaves);
      }
    }

    @Test
    void aTwinLightweightEdgeIsNotSkippedWhenAnEdgeAlreadyReadIsDeleted() {
      // two lightweight edges of the same type and endpoints: the page ends between them, so the cursor skips the one already
      // read and still returns the other, whatever happens to the edges before them
      final int pageSize = 3;
      for (final boolean vertices : new boolean[] { false, true }) {
        final LightweightHub fixture = createLightweightHub(Vertex.DIRECTION.OUT, 2);
        final RemoteVertex remoteHub = new RemoteVertex(database.lookupByRID(fixture.hub).asVertex(), database);

        final Iterator<?> it = vertices ?
            remoteHub.getVerticesPaged(Vertex.DIRECTION.OUT, pageSize).iterator() :
            remoteHub.getEdgesPaged(Vertex.DIRECTION.OUT, pageSize).iterator();
        final List<RID> read = new ArrayList<>();
        for (int i = 0; i < pageSize; i++)
          read.add(farEndpoint(it.next(), Vertex.DIRECTION.OUT));

        // the third of the edges read is the first of the twins: the leaf before it is not
        deleteLightweightEdge(fixture.hub, read.getFirst(), Vertex.DIRECTION.OUT);

        while (it.hasNext())
          read.add(farEndpoint(it.next(), Vertex.DIRECTION.OUT));

        final List<RID> expected = new ArrayList<>(fixture.leaves);
        expected.add(fixture.leaves.get(2));
        assertThat(read).as("%s of the lightweight hub", vertices ? "vertices" : "edges")
            .containsExactlyInAnyOrderElementsOf(expected);
      }
    }

    @Test
    void lightweightAndRecordEdgesOfSeveralTypesAreWalkedWholeAtEveryPageSize() {
      // lightweight and record-backed edges of two types, whose records sit in several buckets, with a twin, walked at page sizes
      // that end a page inside a bucket, at its end and across buckets: every edge is read once, in both directions
      database.command("sql", "create edge type E12191B");
      for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN }) {
        final MixedHub fixture = createMixedHub(direction);
        final RemoteVertex remoteHub = new RemoteVertex(database.lookupByRID(fixture.hub).asVertex(), database);

        for (final int pageSize : new int[] { 1, 2, 3, 5, 7, 100 }) {
          final List<String> edges = new ArrayList<>();
          for (final Edge e : remoteHub.getEdgesPaged(direction, pageSize))
            edges.add(describe(e, direction));
          final List<RID> neighbours = new ArrayList<>();
          for (final Vertex v : remoteHub.getVerticesPaged(direction, pageSize))
            neighbours.add(v.getIdentity());

          assertThat(edges).as("%s edges at page size %d", direction, pageSize).containsExactlyInAnyOrderElementsOf(fixture.edges);
          assertThat(neighbours).as("%s neighbours at page size %d", direction, pageSize)
              .containsExactlyInAnyOrderElementsOf(fixture.neighbours);
        }
      }
    }

    @Test
    void anEdgeAlreadyReadDeletedBetweenPagesDoesNotHideLiveOnesAmongSeveralTypes() {
      database.command("sql", "create edge type E12191B");
      for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN }) {
        for (final int pageSize : new int[] { 2, 3, 5, 7 }) {
          final MixedHub fixture = createMixedHub(direction);
          final RemoteVertex remoteHub = new RemoteVertex(database.lookupByRID(fixture.hub).asVertex(), database);

          final Iterator<Edge> it = remoteHub.getEdgesPaged(direction, pageSize).iterator();
          final List<String> read = new ArrayList<>();
          Edge first = null;
          for (int i = 0; i < pageSize; i++) {
            final Edge e = it.next();
            if (first == null)
              first = e;
            read.add(describe(e, direction));
          }
          // the first edge in RID order is a lightweight one of the type created first: the lightweight edges of a bucket sort
          // before its records, and the buckets of the first type before those of the second
          assertThat(first.getIdentity().getPosition()).isNegative();
          assertThat(first.getTypeName()).isEqualTo("E12191");
          deleteLightweightEdge(fixture.hub, direction == Vertex.DIRECTION.OUT ? first.getIn() : first.getOut(), direction);

          while (it.hasNext())
            read.add(describe(it.next(), direction));

          assertThat(read).as("%s edges at page size %d", direction, pageSize).containsExactlyInAnyOrderElementsOf(fixture.edges);
        }
      }
    }

    private static String describe(final Edge edge, final Vertex.DIRECTION direction) {
      return edge.getIdentity() + " -> " + (direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut());
    }

    private record MixedHub(RID hub, List<String> edges, List<RID> neighbours) {
    }

    /**
     * A hub with, for each of two edge types, six lightweight edges to five leaves (the one to the third twice) and three
     * record-backed edges, outgoing or incoming. The edges are described as the client tells them from each other: the RID, which
     * does not tell lightweight edges apart, and the vertex at their other end.
     */
    private MixedHub createMixedHub(final Vertex.DIRECTION direction) {
      final Database embeddedDatabase = getServerDatabase(0, getDatabaseName());
      final RID[] hub = new RID[1];
      final List<String> edges = new ArrayList<>();
      final List<RID> neighbours = new ArrayList<>();
      embeddedDatabase.transaction(() -> {
        final MutableVertex hubVertex = embeddedDatabase.newVertex("V12191").set("name", "mixedHub").save();
        hub[0] = hubVertex.getIdentity();
        final List<MutableVertex> leaves = new ArrayList<>();
        for (int i = 0; i < 6; i++)
          leaves.add(embeddedDatabase.newVertex("V12191").set("name", "mixedLeaf").save());
        // in RID order, which is the order the lightweight edges of the hub are read in: the first leaf has no twin
        leaves.sort(Comparator.comparing(MutableVertex::getIdentity));

        for (final String type : new String[] { "E12191", "E12191B" })
          for (int i = 0; i < leaves.size(); i++) {
            final MutableVertex from = direction == Vertex.DIRECTION.OUT ? hubVertex : leaves.get(i);
            final MutableVertex to = direction == Vertex.DIRECTION.OUT ? leaves.get(i) : hubVertex;
            final int lightweight = i < 5 ? (i == 2 ? 2 : 1) : 0;
            for (int t = 0; t < lightweight; t++) {
              final Edge edge = from.newLightEdge(type, to);
              edges.add(describe(edge, direction));
              neighbours.add(leaves.get(i).getIdentity());
            }
            if (i >= 3) {
              final Edge edge = from.newEdge(type, to);
              edges.add(describe(edge, direction));
              neighbours.add(leaves.get(i).getIdentity());
            }
          }
      });
      return new MixedHub(hub[0], edges, neighbours);
    }

    /** The vertex at the other side of an edge or, for a vertex, the vertex itself. */
    private static RID farEndpoint(final Object element, final Vertex.DIRECTION direction) {
      if (element instanceof Vertex vertex)
        return vertex.getIdentity();
      final Edge edge = (Edge) element;
      return direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut();
    }

    private record LightweightHub(RID hub, List<RID> leaves) {
    }

    /**
     * A hub with eight lightweight edges to (or, for IN, from) eight leaves, the one at {@code twinOf} twice when it is not
     * negative. The leaves are listed in RID order, which is the order the edges of the hub are read in.
     */
    private LightweightHub createLightweightHub(final Vertex.DIRECTION direction, final int twinOf) {
      final Database embeddedDatabase = getServerDatabase(0, getDatabaseName());
      final RID[] hub = new RID[1];
      final List<RID> leaves = new ArrayList<>();
      embeddedDatabase.transaction(() -> {
        final MutableVertex hubVertex = embeddedDatabase.newVertex("V12191").set("name", "lightHub").save();
        hub[0] = hubVertex.getIdentity();
        final List<MutableVertex> leafVertices = new ArrayList<>();
        for (int i = 0; i < 8; i++)
          leafVertices.add(embeddedDatabase.newVertex("V12191").set("name", "lightLeaf").save());
        leafVertices.sort(Comparator.comparing(MutableVertex::getIdentity));

        for (int i = 0; i < leafVertices.size(); i++) {
          final MutableVertex leaf = leafVertices.get(i);
          leaves.add(leaf.getIdentity());
          final int times = i == twinOf ? 2 : 1;
          for (int t = 0; t < times; t++)
            if (direction == Vertex.DIRECTION.OUT)
              hubVertex.newLightEdge("E12191", leaf);
            else
              leaf.newLightEdge("E12191", hubVertex);
        }
      });
      return new LightweightHub(hub[0], leaves);
    }

    /** Deletes one lightweight edge between the hub and {@code far}, as another client does with the database embedded. */
    private void deleteLightweightEdge(final RID hub, final RID far, final Vertex.DIRECTION direction) {
      final Database embeddedDatabase = getServerDatabase(0, getDatabaseName());
      embeddedDatabase.transaction(() -> {
        final Vertex hubVertex = embeddedDatabase.lookupByRID(hub, true).asVertex();
        for (final Edge edge : hubVertex.getEdges(direction, "E12191")) {
          final RID otherEnd = direction == Vertex.DIRECTION.OUT ? edge.getIn() : edge.getOut();
          if (otherEnd.equals(far)) {
            edge.delete();
            return;
          }
        }
        throw new AssertionError("No lightweight edge between " + hub + " and " + far);
      });
    }
  }

  // Regression: #12193
  // The index lookups of the remote client answered null or an empty list for an index that exists, and the index
  // creation methods returned null.
  @Nested
  class IndexLookups extends BaseGraphServerTest {
    private RemoteDatabase database;

    @Override
    protected String getDatabaseName() {
      return "issue12193";
    }

    @BeforeEach
    void open() {
      database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
          BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    }

    @AfterEach
    void closeDatabase() {
      if (database != null)
        database.close();
    }

    @Test
    void createReturnsTheIndexAndTheLookupsFindIt() {
      final Schema schema = database.getSchema();
      schema.createDocumentType("Customer12193").createProperty("email", Type.STRING);

      final TypeIndex created = schema.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Customer12193", "email");
      assertThat(created).isNotNull();
      assertThat(created.getName()).isEqualTo("Customer12193[email]");
      assertThat(created.getTypeName()).isEqualTo("Customer12193");
      assertThat(created.getPropertyNames()).containsExactly("email");
      assertThat(created.getType()).isEqualTo(Schema.INDEX_TYPE.LSM_TREE);
      assertThat(created.isUnique()).isTrue();
      assertThat(created.getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);

      final DocumentType type = schema.getType("Customer12193");
      assertThat(type.getIndexByProperties("email")).isEqualTo(created);
      assertThat(type.getIndexByProperties(List.of("email"))).isEqualTo(created);
      assertThat(type.getPolymorphicIndexByProperties("email")).isEqualTo(created);
      assertThat(type.getIndexesByProperties(List.of("email"))).containsExactly(created);
      assertThat(type.getIndexesByProperties("email")).containsExactly(created);
      assertThat(type.getAllIndexes(true)).containsExactly(created);

      // no index on another property: the "no index" answer stays null / empty
      type.createProperty("name", Type.STRING);
      assertThat(type.getIndexByProperties("name")).isNull();
      assertThat(type.getIndexesByProperties(List.of("name"))).isEmpty();

      // the idempotent create answers the existing index
      assertThat(type.getOrCreateTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "email")).isEqualTo(created);
    }

    @Test
    void subTypeFindsTheIndexOfItsSuperTypePolymorphically() {
      final Schema schema = database.getSchema();
      schema.createDocumentType("Parent12193").createProperty("code", Type.STRING);
      final TypeIndex parentIndex = schema.getType("Parent12193")
          .createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "code");
      assertThat(parentIndex).isNotNull();
      database.command("sql", "create document type Child12193 extends Parent12193");

      final DocumentType child = schema.getType("Child12193");
      assertThat(child.getIndexByProperties("code")).isNull();
      assertThat(child.getPolymorphicIndexByProperties("code")).isEqualTo(parentIndex);
      assertThat(child.getAllIndexes(false)).isEmpty();
      assertThat(child.getAllIndexes(true)).containsExactly(parentIndex);
    }

    @Test
    void theEntriesAreReadOnTheServerAndDropWorks() {
      final Schema schema = database.getSchema();
      schema.createDocumentType("Entry12193").createProperty("k", Type.STRING);
      final TypeIndex index = schema.getType("Entry12193").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");

      // never read by a client side planner, and a direct read says why instead of answering empty
      assertThat(index.isReadyForQueries()).isFalse();
      assertThatThrownBy(() -> index.get(new Object[] { "x" })).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(index::countEntries).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(() -> index.setNullStrategy(LSMTreeIndexAbstract.NULL_STRATEGY.ERROR))
          .isInstanceOf(UnsupportedOperationException.class);

      index.drop();
      assertThat(schema.existsIndex("Entry12193[k]")).isFalse();
      assertThat(schema.getType("Entry12193").getIndexByProperties("k")).isNull();
    }
  }
}
