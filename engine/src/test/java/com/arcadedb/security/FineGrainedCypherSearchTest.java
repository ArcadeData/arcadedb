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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The openCypher full-text procedures ({@code db.index.fulltext.queryNodes} and {@code queryRelationships}) answer from a shared
 * index, so a user with a read rule must not be handed a record, an edge or an edge whose endpoint the rules hide, and must not
 * find a hidden record by its rank: a {@code limit} is filled by readable rows only, whatever outranks them.
 * <p>
 * {@code hidden} outranks {@code visible} for the query (more occurrences of the term), so a search that cuts to its limit before
 * the rules are applied would answer nothing.
 */
class FineGrainedCypherSearchTest {
  private static final String   PATH        = "target/databases/FineGrainedCypherSearchTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;
  private static final String   DENY_BODY   = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"body\"]}";
  private static final String   DENY_HID    =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"hid\",\"operator\":\"=\",\"value\":true}}";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.name STRING");
    database.command("sql", "CREATE PROPERTY Doc.body STRING");
    database.command("sql", "CREATE PROPERTY Doc.secret BOOLEAN");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    database.command("sql", "CREATE EDGE TYPE Cites");
    database.command("sql", "CREATE PROPERTY Cites.note STRING");
    database.command("sql", "CREATE PROPERTY Cites.hid BOOLEAN");
    database.command("sql", "CREATE INDEX ON Cites (note) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");

    database.transaction(() -> {
      final MutableVertex visible = doc("visible", "zebra quartz", false);
      final MutableVertex hidden = doc("hidden", "zebra zebra zebra quartz", true);
      final MutableVertex other = doc("other", "plain", false);
      // an edge of readable endpoints, one hidden by its own property, one to a hidden vertex (hidden through its endpoint)
      visible.newEdge("Cites", other, "note", "okapi quartz", "hid", false);
      visible.newEdge("Cites", other, "note", "okapi okapi okapi quartz", "hid", true);
      visible.newEdge("Cites", hidden, "note", "okapi okapi okapi okapi quartz", "hid", false);
    });
  }

  private MutableVertex doc(final String name, final String body, final boolean secret) {
    return database.newVertex("Doc").set("name", name).set("body", body).set("secret", secret).save();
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

  private void restrict() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL, DENY_SECRET).type("Cites", ALL, DENY_HID).bind();
  }

  private List<String> names(final String cypher) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        names.add(r.getProperty("name"));
      }
    }
    return names;
  }

  private List<String> nodes(final String options) {
    return names("CALL db.index.fulltext.queryNodes('Doc[body]', 'zebra'" + options + ") YIELD node RETURN node.name AS name");
  }

  private List<String> relationships(final String options) {
    return names("CALL db.index.fulltext.queryRelationships('Cites[note]', 'okapi'" + options
        + ") YIELD relationship RETURN relationship.note AS name");
  }

  @Test
  void queryNodesAnswersOnlyTheRecordsTheUserMayRead() {
    assertThat(nodes("")).containsExactlyInAnyOrder("visible", "hidden");

    restrict();
    assertThat(nodes("")).containsExactly("visible");
  }

  @Test
  void aLimitedQueryNodesIsFilledByReadableRowsWhateverOutranksThem() {
    // unrestricted: the hidden record is the best hit, so a cut before the rules would leave a restricted user with nothing
    assertThat(nodes(", {limit: 1}")).containsExactly("hidden");

    restrict();
    assertThat(nodes(", {limit: 1}")).containsExactly("visible");
    assertThat(nodes(", {skip: 0, limit: 5}")).containsExactly("visible");
  }

  @Test
  void aFilterOrAWhereAfterQueryNodesNeverReachesTheHiddenRecord() {
    restrict();
    assertThat(names("CALL db.index.fulltext.queryNodes('Doc[body]', 'zebra') YIELD node WHERE node.secret = true "
        + "RETURN node.name AS name")).isEmpty();
    assertThat(names("CALL db.index.fulltext.queryNodes('Doc[body]', 'zebra', {where: {secret: true}}) YIELD node "
        + "RETURN node.name AS name")).isEmpty();
    assertThat(names("CALL db.index.fulltext.queryNodes('Doc[body]', 'zebra', {where: {name: 'hidden'}}) YIELD node "
        + "RETURN node.name AS name")).isEmpty();
  }

  @Test
  void queryRelationshipsOmitsAnEdgeTheUserMayNotReadAndAnEdgeToAHiddenVertex() {
    assertThat(relationships("")).hasSize(3);

    restrict();
    // the edge hidden by its own rule and the edge whose far end is hidden are gone, the readable one stays
    assertThat(relationships("")).containsExactly("okapi quartz");
    assertThat(relationships(", {limit: 1}")).containsExactly("okapi quartz");
  }

  @Test
  void aMaskedIndexedPropertyRefusesBothProcedures() {
    PolicyTestUser.forDatabase(database).type("Doc", ALL, DENY_BODY).type("Cites", ALL,
        "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"note\"]}").bind();
    assertThatThrownBy(() -> nodes("")).satisfies(FineGrainedCypherSearchTest::isRefused);
    assertThatThrownBy(() -> relationships("")).satisfies(FineGrainedCypherSearchTest::isRefused);
  }

  @Test
  void anUnrestrictedUserKeepsEveryRowAfterARestrictedOneRan() {
    restrict();
    assertThat(nodes("")).containsExactly("visible");
    PolicyTestUser.unbind(database);
    assertThat(nodes("")).containsExactlyInAnyOrder("visible", "hidden");
    assertThat(relationships("")).hasSize(3);
  }

  private static void isRefused(final Throwable e) {
    boolean refused = false;
    for (Throwable t = e; t != null; t = t.getCause())
      refused |= t instanceof SecurityException;
    assertThat(refused).as("a SecurityException in %s", e).isTrue();
  }
}
