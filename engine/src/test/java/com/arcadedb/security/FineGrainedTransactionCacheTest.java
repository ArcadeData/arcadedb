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
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A record the open transaction wrote is served from the transaction's cache, and the read path does not evaluate the rules for it
 * again. That is right for what the user wrote, and it must hold for nothing else: a record the engine rewrote on the user's behalf
 * with the rules lifted (the neighbours a delete cascade disconnects) must stay as hidden as it was, through every way of reading
 * it, and the user's own writes must come back masked exactly as a stored record does.
 * <p>
 * Graph: {@code a -E-> b}, {@code a -E-> s}, {@code s -E-> b}, {@code d -E-> s}, {@code h -E-> g}, with {@code s} and {@code h}
 * hidden by {@code secret = true}. {@code a}, {@code d} and {@code s -E-> b} give the cascade vertices whose neighbour is hidden.
 */
class FineGrainedTransactionCacheTest {
  private static final String   PATH        = "target/databases/FineGrainedTransactionCacheTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET = FineGrainedRecordAccessTest.DENY_SECRET;
  private static final String   DENY_NOTE   = "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"note\"]}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             ridA, ridB, ridS, ridD, ridH, ridG;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final var post = database.getSchema().createVertexType("Post");
    post.createProperty("name", Type.STRING);
    post.createProperty("secret", Type.BOOLEAN);
    post.createProperty("note", Type.STRING);
    database.getSchema().createEdgeType("E");

    database.transaction(() -> {
      final MutableVertex a = post("a", false);
      final MutableVertex b = post("b", false);
      final MutableVertex s = post("s", true);
      final MutableVertex d = post("d", false);
      final MutableVertex h = post("h", true);
      final MutableVertex g = post("g", false);
      a.newEdge("E", b);
      a.newEdge("E", s);
      s.newEdge("E", b);
      d.newEdge("E", s);
      h.newEdge("E", g);
      ridA = a.getIdentity();
      ridB = b.getIdentity();
      ridS = s.getIdentity();
      ridD = d.getIdentity();
      ridH = h.getIdentity();
      ridG = g.getIdentity();
    });
  }

  private MutableVertex post(final String name, final boolean secret) {
    return database.newVertex("Post").set("name", name).set("secret", secret).set("note", "note of " + name).save();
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
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).bind();
  }

  private List<String> names(final String language, final String query) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query(language, query)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        names.add(r.getProperty("name"));
      }
    }
    return names;
  }

  /** Every way a hidden record could be read back inside the transaction that disconnected it. */
  private void assertNoWayToReadTheHiddenRecord(final RID hidden, final String hiddenName) {
    assertThatThrownBy(() -> database.lookupByRID(hidden, true)).isInstanceOf(RecordNotFoundException.class);
    assertThatThrownBy(() -> database.lookupByRID(hidden, false)).isInstanceOf(RecordNotFoundException.class);
    assertThat(database.existsRecord(hidden)).isFalse();
    assertThat(names("sql", "SELECT name FROM " + hidden)).isEmpty();
    assertThat(names("sql", "SELECT name FROM Post")).doesNotContain(hiddenName);
    assertThat(names("sql", "SELECT name FROM Post WHERE name = '" + hiddenName + "'")).isEmpty();
    assertThat(names("opencypher", "MATCH (n:Post) RETURN n.name AS name")).doesNotContain(hiddenName);
    assertThat(names("opencypher", "MATCH (n:Post {name: '" + hiddenName + "'}) RETURN n.name AS name")).isEmpty();
    final List<String> iterated = new ArrayList<>();
    database.iterateType("Post", true).forEachRemaining(r -> iterated.add(r.asDocument().getString("name")));
    assertThat(iterated).doesNotContain(hiddenName);
    final List<String> scanned = new ArrayList<>();
    database.scanType("Post", true, r -> {
      scanned.add(r.getString("name"));
      return true;
    });
    assertThat(scanned).doesNotContain(hiddenName);
  }

  @Test
  void aVertexTheDeleteCascadeRewroteIsReadByNoRoute() {
    restrict();
    database.begin();
    try {
      // a's relationships include the one to s: the cascade rewrites s's lists with the read rules suspended
      database.lookupByRID(ridA, true).asVertex().delete();
      assertNoWayToReadTheHiddenRecord(ridS, "s");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aSecondCascadeOverTheSameHiddenVertexKeepsItHidden() {
    restrict();
    database.begin();
    try {
      database.lookupByRID(ridA, true).asVertex().delete();
      database.lookupByRID(ridD, true).asVertex().delete();
      assertNoWayToReadTheHiddenRecord(ridS, "s");
    } finally {
      database.rollback();
    }
  }

  @Test
  void theCommittedStateStillHidesTheCascadeNeighbourAndTheUnrestrictedUserSeesItRewritten() {
    restrict();
    database.begin();
    database.lookupByRID(ridA, true).asVertex().delete();
    database.commit();

    database.begin();
    try {
      assertNoWayToReadTheHiddenRecord(ridS, "s");
    } finally {
      database.rollback();
    }
    PolicyTestUser.unbind(database);
    final Vertex s = database.lookupByRID(ridS, true).asVertex();
    assertThat(s.getString("name")).isEqualTo("s");
    // the disconnect went through: s no longer points at a, and the relationship the user could not see is intact
    assertThat(s.countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(1);
    assertThat(s.countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
  }

  @Test
  void aHiddenRecordWrittenWithTheRulesLiftedIsStillHiddenToTheUser() {
    restrict();
    database.begin();
    try {
      final boolean previous = SecurityHelper.suspendReadPolicy(database);
      try {
        // what an engine operation that rewrites a record it may not show the user does: the record lands in the cache
        database.lookupByRID(ridS, true).asVertex().modify().set("note", "rewritten").save();
      } finally {
        SecurityHelper.restoreReadPolicy(database, previous);
      }
      assertNoWayToReadTheHiddenRecord(ridS, "s");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aHiddenVertexIsStillHiddenAfterTheTransactionDeletedItsReadableNeighbour() {
    restrict();
    database.begin();
    try {
      database.lookupByRID(ridG, true).asVertex().delete();
      assertNoWayToReadTheHiddenRecord(ridH, "h");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aRecordTheUserWroteComesBackMaskedAsAStoredOneDoes() {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET, DENY_NOTE).bind();
    database.begin();
    try {
      final MutableVertex b = database.lookupByRID(ridB, true).asVertex().modify();
      b.set("name", "b2").save();
      // read back through the cache: the property the user cannot read is as hidden as in a stored record
      final Document again = database.lookupByRID(ridB, true).asDocument();
      assertThat(again.getString("name")).isEqualTo("b2");
      assertThat(again.has("note")).isFalse();
      assertThat(again.toJSON().has("note")).isFalse();
      assertThat(names("sql", "SELECT note AS name FROM " + ridB)).containsExactly((String) null);
      // a second write in the same transaction neither reveals nor clears the hidden value
      database.lookupByRID(ridB, true).asDocument().modify().set("name", "b3").save();
    } finally {
      database.rollback();
    }
  }

  @Test
  void aWriteThatMakesARecordHiddenStaysTheWritersOwnUntilCommitThenHides() {
    restrict();
    database.begin();
    final RID rid = database.lookupByRID(ridB, true).asVertex().modify().set("secret", true).save().getIdentity();
    // the writer knows what it wrote: the record is still its own inside the transaction
    assertThat(database.lookupByRID(rid, true).asDocument().getString("name")).isEqualTo("b");
    database.commit();

    // once committed the rule applies to the stored value, as to any other read
    assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
    assertThat(database.existsRecord(rid)).isFalse();
    assertThat(names("sql", "SELECT name FROM Post")).doesNotContain("b");
  }

  @Test
  void aRecordTheUserCreatedAsHiddenIsHiddenOnceCommitted() {
    restrict();
    database.begin();
    final RID rid = database.newVertex("Post").set("name", "n", "secret", true).save().getIdentity();
    assertThat(database.lookupByRID(rid, true).asDocument().getString("name")).isEqualTo("n");
    database.commit();

    assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
    assertThat(names("sql", "SELECT name FROM Post")).doesNotContain("n");
    PolicyTestUser.unbind(database);
    assertThat(names("sql", "SELECT name FROM Post")).contains("n");
  }

  @Test
  void anUnrestrictedUserReadsEveryRecordItsOwnTransactionRewrote() {
    database.begin();
    try {
      database.lookupByRID(ridA, true).asVertex().delete();
      assertThat(database.lookupByRID(ridS, true).asVertex().getString("name")).isEqualTo("s");
      assertThat(database.existsRecord(ridS)).isTrue();
      assertThat(names("sql", "SELECT name FROM " + ridS)).containsExactly("s");
    } finally {
      database.rollback();
    }
  }
}
