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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the read rules cost in reads, which the profile of a scan over hidden records and of edges found: a property mask alone hides
 * no record, so no read is made to find that out; a rule on the endpoints of an edge is still asked of them, and a record a rule hides
 * is refused with the exception of a missing record, without the stack trace that was a quarter of the CPU of the walks that skip it.
 */
class FineGrainedReadCostTest {
  private static final String   PATH = "target/databases/FineGrainedReadCostTest";
  private static final String[] ALL  = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private static final String DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String DENY_SSN    = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}";

  private DatabaseFactory factory;
  private Database        database;
  private final AtomicInteger reads = new AtomicInteger();

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    final VertexType person = database.getSchema().createVertexType("Person");
    person.createProperty("name", Type.STRING);
    person.createProperty("ssn", Type.STRING);
    person.createProperty("secret", Type.BOOLEAN);
    person.createProperty("k", Type.INTEGER);
    database.getSchema().createEdgeType("Knows").createProperty("hid", Type.BOOLEAN);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Person", "k");
    database.transaction(() -> {
      MutableVertex previous = null;
      for (int i = 0; i < 10; i++) {
        final MutableVertex v = database.newVertex("Person").set("name", "n" + i).set("ssn", "s" + i).set("secret", i % 5 == 0)
            .set("k", 1).save();
        if (previous != null)
          previous.newEdge("Knows", v, "hid", false);
        previous = v;
      }
    });
    database.getEvents().registerListener((AfterRecordReadListener) record -> {
      reads.incrementAndGet();
      return record;
    });
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private int edgeScanReads() {
    reads.set(0);
    int edges = 0;
    database.begin();
    try {
      for (final Iterator<Record> it = database.iterateType("Knows", true); it.hasNext(); it.next())
        ++edges;
    } finally {
      database.rollback();
    }
    return edges;
  }

  @Test
  void aPropertyMaskAloneReadsNeitherEndpointOfAnEdge() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).type("Knows", ALL).bind();

    final int edges = edgeScanReads();

    assertThat(edges).isEqualTo(9);
    // one read per edge, no more: the endpoints were not read to find out whether they are hidden
    assertThat(reads.get()).isEqualTo(9);
  }

  @Test
  void aRecordRuleOnTheEndpointsIsStillAskedOfThemAndHidesTheEdge() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).type("Knows", ALL).bind();

    final int edges = edgeScanReads();

    // persons 0 and 5 are hidden: the edges 0-1, 4-5 and 5-6 go with them
    assertThat(edges).isEqualTo(6);
    assertThat(reads.get()).as("each edge read, and each of its endpoints").isGreaterThan(edges);
  }

  @Test
  void aRuleOnAnotherTypeLeavesTheEdgesOfAnUnruledTypeAloneToo() {
    database.getSchema().createDocumentType("Other").createProperty("secret", Type.BOOLEAN);
    PolicyTestUser.forDatabase(database).type("Other", ALL, DENY_SECRET).type("Person", ALL).type("Knows", ALL).bind();

    assertThat(edgeScanReads()).isEqualTo(9);
    assertThat(reads.get()).isEqualTo(9);
  }

  /** The edge records read while {@code algo.wcc} builds its adjacency: counted by an after-read listener that only counts edges. */
  private int edgeReadsOfWcc() {
    final AtomicInteger edgeReads = new AtomicInteger();
    database.getEvents().registerListener((AfterRecordReadListener) record -> {
      if (record instanceof Edge)
        edgeReads.incrementAndGet();
      return record;
    });
    try (final ResultSet rs = database.query("opencypher", "CALL algo.wcc() YIELD node, componentId RETURN count(node) AS c")) {
      rs.next();
    }
    return edgeReads.get();
  }

  @Test
  void anAlgorithmReadsNoEdgeRecordOfATypeNoRecordRuleCanHide() {
    // a rule on the vertices: the edges are not asked, their ends are the nodes the mapping holds
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).type("Knows", ALL).bind();
    assertThat(edgeReadsOfWcc()).isZero();
  }

  @Test
  void anAlgorithmStillReadsTheEdgeRecordsOfATypeCarryingARecordRule() {
    PolicyTestUser.forDatabase(database).type("Person", ALL).type("Knows", ALL,
        "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"hid\",\"operator\":\"=\",\"value\":true}}").bind();
    assertThat(edgeReadsOfWcc()).isPositive();
  }

  @Test
  void anIndexEntryOfARecordNoRuleCanHideIsNotReadTwice() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SSN).bind();
    reads.set(0);

    int rows = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM Person WHERE k = 1")) {
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
    }

    assertThat(rows).isEqualTo(10);
    assertThat(reads.get()).as("one read per row: the entry was not read to check it was readable, then read again").isEqualTo(10);
  }

  @Test
  void anIndexEntryOfARecordARuleCanHideIsStillCheckedAndFiltered() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).bind();

    int rows = 0;
    try (final ResultSet rs = database.query("sql", "SELECT FROM Person WHERE k = 1")) {
      while (rs.hasNext()) {
        rs.next();
        ++rows;
      }
    }

    assertThat(rows).isEqualTo(8);
  }

  @Test
  void aRecordARuleHidesIsRefusedLikeAMissingOneButWithNoStackTrace() {
    PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).bind();
    final RID hidden = firstRidOf("n0");

    database.begin();
    try {
      assertThatThrownBy(() -> database.lookupByRID(hidden, true)).isInstanceOfSatisfying(RecordNotFoundException.class, e -> {
        assertThat(e.isHiddenByReadRule()).isTrue();
        assertThat(e.getMessage()).isEqualTo(new RecordNotFoundException("Record " + hidden + " not found", hidden).getMessage());
        assertThat(e.getStackTrace()).as("no stack trace is filled in for a record that is skipped, not reported").isEmpty();
        assertThat(e.getSuppressed()).isEmpty();
      });
    } finally {
      database.rollback();
    }
    // a record that is really missing keeps its stack trace
    assertThat(new RecordNotFoundException("Record #1:1 not found", null).getStackTrace()).isNotEmpty();
  }

  private RID firstRidOf(final String name) {
    PolicyTestUser.unbind(database);
    try (final ResultSet rs = database.query("sql", "SELECT FROM Person WHERE name = '" + name + "'")) {
      return rs.next().getIdentity().get();
    } finally {
      PolicyTestUser.forDatabase(database).type("Person", ALL, DENY_SECRET).bind();
    }
  }
}
