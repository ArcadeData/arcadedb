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
package com.arcadedb.server.ws;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The change stream delivers a subscriber what the record and property read rules of its group let it read, as every other read does:
 * the change of a record a rule hides is never sent, the properties a rule hides are not in what is, and a relationship with an end in
 * a type under a record rule is withheld (the far record is not loaded on the thread that publishes). A subscriber under no rule is
 * sent every change as before.
 */
class WebSocketChangeStreamRecordRulesTest extends BaseGraphServerTest {
  private static final String GROUP    = "streamRecordRules";
  private static final String USER     = "streamRecordRulesUser";
  private static final String PASSWORD = "streamRecordRulesPwd1";
  private static final String RULED    = "StreamRuledVertex";
  private static final String PLAIN    = "StreamPlainVertex";
  private static final String LINK     = "StreamRuledLink";
  private static final String PLAIN_LINK = "StreamPlainLink";
  private static final String MARKER   = "StreamMarkerDoc";
  private static final String DENY_GROUP    = "streamDenySsnRecords";
  private static final String DENY_USER     = "streamDenySsnRecordsUser";
  private static final String DENY_PASSWORD = "streamDenySsnRecordsPwd1";
  private static final int    QUEUE    = 200;
  private static final int    WAIT_MS  = 5_000;

  private Database database;

  @BeforeEach
  void createTypesGroupAndUser() {
    database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createVertexType(RULED);
    database.getSchema().createVertexType(PLAIN);
    database.getSchema().createEdgeType(LINK);
    database.getSchema().createEdgeType(PLAIN_LINK);
    database.getSchema().createDocumentType(MARKER);

    final JSONObject ruled = new JSONObject().put("access", allAccess()).put("privileges", new JSONArray()
        .put(new JSONObject().put("effect", "deny").put("action", "readRecord")
            .put("where", new JSONObject().put("property", "secret").put("operator", "=").put("value", true)))
        .put(new JSONObject().put("effect", "deny").put("action", "readProperty").put("properties", new JSONArray().put("ssn"))));
    final JSONObject types = new JSONObject().put("*", new JSONObject().put("access", allAccess())).put(RULED, ruled);
    new ServerControlPlane(getServer(0)).saveGroup(getDatabaseName(), GROUP,
        new JSONObject().put("access", new JSONArray()).put("types", types));

    final ServerSecurity security = getServer(0).getSecurity();
    if (security.existsUser(USER))
      security.dropUser(USER);
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));

    // a subscriber that may not read a record with a populated ssn, whatever a writer may read of it
    final JSONObject denySsnRecords = new JSONObject().put("access", allAccess()).put("privileges", new JSONArray()
        .put(new JSONObject().put("effect", "deny").put("action", "readRecord")
            .put("where", new JSONObject().put("property", "ssn").put("operator", "isNotNull"))));
    new ServerControlPlane(getServer(0)).saveGroup(getDatabaseName(), DENY_GROUP, new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", new JSONObject().put("access", allAccess())).put(RULED, denySsnRecords)));
    if (security.existsUser(DENY_USER))
      security.dropUser(DENY_USER);
    security.createUser(new JSONObject().put("name", DENY_USER).put("password", security.encodePassword(DENY_PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(DENY_GROUP))));
  }

  @AfterEach
  void dropTypesGroupAndUser() {
    final ServerSecurity security = getServer(0).getSecurity();
    DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(null);
    if (security.existsUser(USER))
      security.dropUser(USER);
    if (security.existsUser(DENY_USER))
      security.dropUser(DENY_USER);
    new ServerControlPlane(getServer(0)).deleteGroup(getDatabaseName(), GROUP);
    new ServerControlPlane(getServer(0)).deleteGroup(getDatabaseName(), DENY_GROUP);
    for (final String type : new String[] { LINK, PLAIN_LINK, RULED, PLAIN, MARKER })
      database.command("sql", "DROP TYPE " + type + " IF EXISTS UNSAFE");
  }

  @Test
  void aSubscriberIsSentNoChangeOfARecordARuleHidesAndNoHiddenProperty() throws Exception {
    try (final WebSocketClientHelper restricted = client(USER, PASSWORD);
        final WebSocketClientHelper full = client("root", DEFAULT_PASSWORD_FOR_TESTS)) {
      assertOk(restricted.send(subscribe()));
      assertOk(full.send(subscribe()));

      database.begin();
      final MutableVertex secret = database.newVertex(RULED).set("name", "hidden").set("secret", true).set("ssn", "3");
      secret.save();
      database.commit();
      database.begin();
      secret.set("name", "hidden2").save();
      database.commit();
      database.begin();
      secret.delete();
      database.commit();
      database.transaction(() -> database.newVertex(RULED).set("name", "shown").set("secret", false).set("ssn", "1").save());
      database.transaction(() -> database.newDocument(MARKER).set("name", "last").save());

      final List<JSONObject> seenByRestricted = changesUntilMarker(restricted);
      assertThat(seenByRestricted).hasSize(2);
      final JSONObject shown = seenByRestricted.getFirst().getJSONObject("record");
      assertThat(shown.getString("name")).isEqualTo("shown");
      assertThat(shown.has("ssn")).as("the hidden property is not in %s", shown).isFalse();
      assertThat(shown.getString("@type")).isEqualTo(RULED);
      assertThat(shown.has("@rid")).isTrue();

      // a principal under no rule is sent every change, with every property: the filter is per subscriber
      final List<JSONObject> seenByFull = changesUntilMarker(full);
      assertThat(seenByFull).hasSize(5);
      assertThat(seenByFull.getLast().getJSONObject("record").getString("@type")).isEqualTo(MARKER);
      assertThat(seenByFull.get(3).getJSONObject("record").getString("ssn")).isEqualTo("1");
    }
  }

  @Test
  void aSubscriberIsSentNoRelationshipWithAnEndInATypeUnderARecordRule() throws Exception {
    try (final WebSocketClientHelper restricted = client(USER, PASSWORD);
        final WebSocketClientHelper full = client("root", DEFAULT_PASSWORD_FOR_TESTS)) {
      assertOk(restricted.send(subscribe()));
      assertOk(full.send(subscribe()));

      database.transaction(() -> {
        final MutableVertex ruled = database.newVertex(RULED).set("name", "r").set("secret", false).save();
        final MutableVertex plain = database.newVertex(PLAIN).set("name", "p").save();
        final MutableVertex otherPlain = database.newVertex(PLAIN).set("name", "q").save();
        ruled.newEdge(LINK, plain).set("weight", 1).save();
        plain.newEdge(PLAIN_LINK, otherPlain).save();
      });
      database.transaction(() -> database.newDocument(MARKER).set("name", "last").save());

      final List<String> typesRestricted = typesUntilMarker(restricted);
      assertThat(typesRestricted).contains(RULED, PLAIN, PLAIN_LINK).doesNotContain(LINK);
      assertThat(typesUntilMarker(full)).contains(LINK);
    }
  }

  @Test
  void eachSubscriberIsJudgedOnTheStoredRecordNotOnWhatTheWriterMayRead() throws Exception {
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      rids[0] = database.newVertex(RULED).set("name", "populated").set("secret", false).set("ssn", "1").save().getIdentity();
      rids[1] = database.newVertex(RULED).set("name", "empty").set("secret", false).set("ssn", null).save().getIdentity();
    });

    try (final WebSocketClientHelper full = client("root", DEFAULT_PASSWORD_FOR_TESTS);
        final WebSocketClientHelper writer = client(USER, PASSWORD);
        final WebSocketClientHelper denier = client(DENY_USER, DENY_PASSWORD)) {
      assertOk(full.send(subscribe()));
      assertOk(writer.send(subscribe()));
      assertOk(denier.send(subscribe()));

      // the writer may not read ssn: its own instance of the record does not hold it, the stored record does
      final ServerSecurityUser writerUser = getServer(0).getSecurity().getUser(USER);
      DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(writerUser.getDatabaseUser(database));
      try {
        database.transaction(() -> {
          for (final RID rid : rids) {
            final Vertex loaded = database.lookupByRID(rid, true).asVertex();
            assertThat(loaded.has("ssn")).isFalse();
            loaded.modify().set("name", loaded.getString("name") + "-renamed").save();
          }
        });
        database.transaction(() -> database.lookupByRID(rids[0], true).asVertex().delete());
      } finally {
        DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(null);
      }
      database.transaction(() -> database.newDocument(MARKER).set("name", "last").save());

      final List<JSONObject> seenByFull = changesUntilMarker(full);
      assertThat(seenByFull).hasSize(4);
      assertThat(seenByFull.get(0).getJSONObject("record").getString("name")).isEqualTo("populated-renamed");
      assertThat(seenByFull.get(0).getJSONObject("record").getString("ssn")).isEqualTo("1");
      assertThat(seenByFull.get(1).getJSONObject("record").getString("name")).isEqualTo("empty-renamed");
      assertThat(seenByFull.get(2).getString("changeType")).isEqualTo("delete");
      assertThat(seenByFull.get(2).getJSONObject("record").getString("ssn")).isEqualTo("1");

      final List<JSONObject> seenByWriter = changesUntilMarker(writer);
      assertThat(seenByWriter).hasSize(4);
      assertThat(seenByWriter.get(0).getJSONObject("record").getString("name")).isEqualTo("populated-renamed");
      for (final JSONObject change : seenByWriter)
        assertThat(change.getJSONObject("record").has("ssn")).as("the hidden property is not in %s", change).isFalse();

      // the record whose ssn is populated is never sent to the subscriber denied it, its update nor its delete; the one with a
      // genuinely null ssn is
      final List<JSONObject> seenByDenier = changesUntilMarker(denier);
      assertThat(seenByDenier).hasSize(2);
      assertThat(seenByDenier.get(0).getJSONObject("record").getString("name")).isEqualTo("empty-renamed");
      assertThat(seenByDenier.get(1).getJSONObject("record").getString("@type")).isEqualTo(MARKER);
    }
  }

  @Test
  void twoSavesOfTheSameInstanceAreSentAsTheyWereSaved() throws Exception {
    try (final WebSocketClientHelper full = client("root", DEFAULT_PASSWORD_FOR_TESTS)) {
      assertOk(full.send(subscribe()));

      database.begin();
      final MutableVertex vertex = database.newVertex(RULED).set("name", "first").set("secret", false).save();
      database.commit();
      database.transaction(() -> {
        vertex.set("name", "second").save();
        vertex.set("name", "third").save();
      });
      database.transaction(() -> database.newDocument(MARKER).set("name", "last").save());

      final List<String> names = new ArrayList<>();
      for (final JSONObject change : changesUntilMarker(full))
        names.add(change.getJSONObject("record").getString("name"));
      assertThat(names).containsExactly("first", "second", "third", "last");
    }
  }

  private static JSONArray allAccess() {
    return new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord");
  }

  private List<JSONObject> changesUntilMarker(final WebSocketClientHelper client) {
    final List<JSONObject> changes = new ArrayList<>();
    String message;
    while ((message = client.popMessage(WAIT_MS)) != null) {
      final JSONObject change = new JSONObject(message);
      changes.add(change);
      if (MARKER.equals(change.getJSONObject("record").getString("@type", "")))
        break;
    }
    return changes;
  }

  private List<String> typesUntilMarker(final WebSocketClientHelper client) {
    final List<String> types = new ArrayList<>();
    for (final JSONObject change : changesUntilMarker(client))
      types.add(change.getJSONObject("record").getString("@type", ""));
    return types;
  }

  private WebSocketClientHelper client(final String user, final String password) throws Exception {
    return new WebSocketClientHelper(getServerWsUrl("/ws"), user, password, QUEUE);
  }

  private String subscribe() {
    return new JSONObject().put("action", "subscribe").put("database", getDatabaseName()).toString();
  }

  private static void assertOk(final String answer) {
    assertThat(new JSONObject(answer).getString("result", "")).isEqualTo("ok");
  }
}
