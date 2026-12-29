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
package com.arcadedb.server.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A traversal through a database link reads the target database with the grants the caller holds there (issue #15819).
 */
class CrossDatabaseLinkSecurityIT extends BaseGraphServerTest {
  private static final String TARGET   = "linktarget";
  private static final String THIRD = "linksecuritythird";
  private static final String GROUP    = "linkReader";
  private static final String PASSWORD = "linkpassword1";

  @Test
  void theTargetIsReadWithTheCallerGrantsThere() throws Exception {
    final Database source = getServerDatabase(0, getDatabaseName());
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    try {
      target.getSchema().createVertexType("Bike");
      target.getSchema().createVertexType("SecretBike");
      final RID[] records = new RID[2];
      target.transaction(() -> {
        records[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity();
        records[1] = target.newVertex("SecretBike").set("name", "prototype").save().getIdentity();
      });

      source.getSchema().createVertexType("PublicOrder");
      source.getSchema().createVertexType("SecretOrder");
      source.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
      DatabaseLinks.createUnidirectional(source, TARGET);
      source.transaction(() -> {
        final MutableVertex open = source.newVertex("PublicOrder").save();
        open.newEdge("Contains", DatabaseLinks.newRID(source, TARGET, records[0]));
        final MutableVertex secret = source.newVertex("SecretOrder").save();
        secret.newEdge("Contains", DatabaseLinks.newRID(source, TARGET, records[1]));
      });

      security.saveGroup(TARGET, GROUP, new JSONObject().put("access", new JSONArray()).put("types", new JSONObject()
          .put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))
          .put("SecretBike", new JSONObject().put("access", new JSONArray()))));

      createUser("linkboth", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin"))
          .put(TARGET, new JSONArray().put(GROUP)));
      createUser("linksource", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")));

      final String allowed = "SELECT out('Contains').name AS names FROM PublicOrder";
      final String restricted = "SELECT out('Contains').name AS names FROM SecretOrder";

      assertThat(query("linkboth", PASSWORD, allowed)).startsWith("200").contains("bike");
      assertThat(query("linkboth", PASSWORD, restricted)).startsWith("403").doesNotContain("prototype");

      // NO ACCESS TO THE TARGET AT ALL: REFUSED WITHOUT TELLING WHAT IS IN IT
      assertThat(query("linksource", PASSWORD, allowed)).startsWith("403").contains(TARGET).doesNotContain("Bike");

      // THE LAST CALLER LEAVES NOTHING ON THE TARGET FOR THE NEXT ONE
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, restricted)).startsWith("200").contains("prototype");
      assertThat(query("linkboth", PASSWORD, restricted)).startsWith("403");
    } finally {
      for (final String user : new String[] { "linkboth", "linksource" })
        if (security.existsUser(user))
          security.dropUser(user);
      if (target.isOpen())
        ((ServerDatabase) target).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
    }
  }

  /**
   * An edge of a bidirectional type writes in both databases: the caller needs the grant to update the linked vertex, and deleting a vertex
   * needs the one to delete the linked edges that end in it.
   */
  @Test
  void theTwoSidesOfAnEdgeAskForTheCallerGrants() throws Exception {
    final Database source = getServerDatabase(0, getDatabaseName());
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    try {
      target.getSchema().createVertexType("Bike");
      target.getSchema().createEdgeType("SoldBy");
      source.getSchema().createVertexType("LinkedOrder");
      source.getSchema().createVertexType("LinkedShop");
      source.getSchema().createEdgeType("Holds");
      DatabaseLinks.create(source, TARGET);

      final RID[] records = new RID[2];
      target.transaction(() -> records[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity());
      source.transaction(() -> {
        source.newVertex("LinkedOrder").set("name", "order").save();
        records[1] = source.newVertex("LinkedShop").set("name", "shop").save().getIdentity();
      });
      target.transaction(() -> target.lookupByRID(records[0], true).asVertex().modify()
          .newEdge("SoldBy", DatabaseLinks.newRID(target, getDatabaseName(), records[1])));

      final String create = "CREATE EDGE Holds FROM (SELECT FROM LinkedOrder) TO " + DatabaseLinks.newRID(source, TARGET, records[0]);
      final String delete = "DELETE FROM LinkedShop";
      final String holders = "SELECT count(*) AS c FROM Holds";
      final String shops = "SELECT count(*) AS c FROM LinkedShop";

      saveTargetGroup(security, "readRecord");
      createUser("linkboth", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")).put(TARGET, new JSONArray().put(GROUP)));
      createUser("linksource", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")));

      for (final String user : new String[] { "linkboth", "linksource" }) {
        assertThat(query(user, PASSWORD, create)).as(user).startsWith("403");
        assertThat(query(user, PASSWORD, delete)).as(user).startsWith("403");
      }
      // NOTHING OF THE REFUSED STATEMENTS IS LEFT ON EITHER SIDE
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, holders)).contains("\"c\":0");
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, shops)).contains("\"c\":1");
      target.transaction(() -> {
        assertThat(target.lookupByRID(records[0], true).asVertex().countEdges(Vertex.DIRECTION.IN)).isZero();
        assertThat(target.countType("SoldBy", true)).isEqualTo(1);
      });

      // EACH GRANT OPENS ITS OWN STATEMENT ONLY
      saveTargetGroup(security, "readRecord", "updateRecord");
      assertThat(query("linkboth", PASSWORD, create)).startsWith("200");
      assertThat(query("linkboth", PASSWORD, delete)).startsWith("403");
      saveTargetGroup(security, "readRecord", "deleteRecord");
      assertThat(query("linkboth", PASSWORD, create)).startsWith("403");
      // THE SOURCE'S ADMINISTRATOR REPAIRS NOTHING IN A DATABASE WHERE IT IS NOT ONE
      target.transaction(() -> {
        final MutableVertex held = target.lookupByRID(records[0], true).asVertex().modify();
        held.setInEdgesHeadChunk(null);
        held.save();
      });
      assertThat(query("linkboth", PASSWORD, "CHECK DATABASE FIX")).startsWith("200").contains("\"brokenLinkedEdges\":1")
          .contains("\"repairedLinkedEdges\":0");
      assertThat(query("linksource", PASSWORD, "CHECK DATABASE FIX")).startsWith("200").contains("\"linkedEdgesNotChecked\":2");
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "CHECK DATABASE FIX")).startsWith("200").contains("\"repairedLinkedEdges\":1");
      // A TRIGGER THE DELETE OF THE LINKED EDGE FIRES HAS THE GRANTS OF THE CALLER TOO
      target.command("sql", "CREATE DOCUMENT TYPE Fired").close();
      target.command("sql", "CREATE TRIGGER onSoldBy AFTER DELETE ON TYPE SoldBy EXECUTE SQL 'INSERT INTO Fired SET a = 1'").close();
      security.refreshAllDatabasePermissions();
      assertThat(query("linkboth", PASSWORD, delete)).doesNotStartWith("200");
      assertThat(target.countType("Fired", true)).isZero();
      assertThat(target.countType("SoldBy", true)).isEqualTo(1);
      target.command("sql", "DROP TRIGGER onSoldBy").close();
      assertThat(query("linkboth", PASSWORD, delete)).startsWith("200");
      target.transaction(() -> {
        assertThat(target.lookupByRID(records[0], true).asVertex().countEdges(Vertex.DIRECTION.IN)).isEqualTo(1);
        assertThat(target.countType("SoldBy", true)).isZero();
      });
    } finally {
      for (final String user : new String[] { "linkboth", "linksource" })
        if (security.existsUser(user))
          security.dropUser(user);
      if (target.isOpen())
        ((ServerDatabase) target).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
    }
  }

  /** The body of a SQL trigger and the refresh of a view follow a link with the grants their creator has in the target, whoever starts them. */
  @Test
  void whatRunsAsItsCreatorFollowsALink() throws Exception {
    final Database source = getServerDatabase(0, getDatabaseName());
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    try {
      target.getSchema().createVertexType("Bike");
      source.getSchema().createVertexType("LinkedOrder");
      source.getSchema().createEdgeType("Holds");
      source.getSchema().createDocumentType("Fires");
      source.getSchema().createDocumentType("Seen");
      DatabaseLinks.create(source, TARGET);
      final RID[] bike = new RID[1];
      target.transaction(() -> bike[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity());
      source.transaction(() -> source.newVertex("LinkedOrder").save().newEdge("Holds", DatabaseLinks.newRID(source, TARGET, bike[0])));
      saveTargetGroup(security, "readRecord");
      createUser("linkboth", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")).put(TARGET, new JSONArray().put(GROUP)));
      createUser("linksource", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")));

      final String names = "SELECT out('Holds').name AS names FROM LinkedOrder";
      final String trigger = "CREATE TRIGGER follows AFTER CREATE ON TYPE Fires EXECUTE SQL 'INSERT INTO Seen FROM " + names.replace("'", "\"") + "'";
      final String fire = "INSERT INTO Fires SET a = 1";
      final String seen = "SELECT names FROM Seen";

      assertThat(query("linkboth", PASSWORD, trigger)).startsWith("200");
      assertThat(query("linksource", PASSWORD, fire)).as("the creator may read the target").startsWith("200");
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, seen)).contains("bike");

      // A TRIGGER OF THE TARGET WITH NO CREATOR, FIRED BY WHAT THE BODY READS, HAS THE GRANTS OF WHO FIRED THE FIRST ONE
      target.command("sql", "CREATE DOCUMENT TYPE OnlyForReaders").close();
      target.transaction(() -> target.newDocument("OnlyForReaders").set("a", 1).save());
      target.command("sql", "CREATE TRIGGER onBike AFTER READ ON TYPE Bike EXECUTE SQL 'SELECT FROM OnlyForReaders'").close();
      security.refreshAllDatabasePermissions();
      assertThat(query("linksource", PASSWORD, fire)).as("no access to the target").startsWith("403").contains("linksource");
      assertThat(query("linkboth", PASSWORD, fire)).as("access to the target").startsWith("200");
      target.command("sql", "DROP TRIGGER onBike").close();
      saveTargetGroup(security);
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, fire)).as("the creator may not any more").startsWith("403");
      saveTargetGroup(security, "readRecord");
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "DROP TRIGGER follows")).startsWith("200");

      assertThat(query("linksource", PASSWORD, trigger)).startsWith("200");
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, fire)).as("a creator with no access to the target").startsWith("403");
      assertThat(source.countType("Fires", true)).isEqualTo(2);
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "DROP TRIGGER follows")).startsWith("200");

      assertThat(query("linkboth", PASSWORD, "CREATE MATERIALIZED VIEW HeldBikes AS " + names)).startsWith("200");
      assertThat(query("linksource", PASSWORD, "REFRESH MATERIALIZED VIEW HeldBikes")).startsWith("200");
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "SELECT names FROM HeldBikes")).contains("bike");
    } finally {
      for (final String user : new String[] { "linkboth", "linksource" })
        if (security.existsUser(user))
          security.dropUser(user);
      if (target.isOpen())
        ((ServerDatabase) target).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
    }
  }

  private static void saveTargetGroup(final ServerSecurity security, final String... access) {
    final JSONArray grants = new JSONArray();
    for (final String grant : access)
      grants.put(grant);
    security.saveGroup(TARGET, GROUP,
        new JSONObject().put("access", new JSONArray()).put("types", new JSONObject().put("*", new JSONObject().put("access", grants))));
    security.refreshAllDatabasePermissions();
  }

  /** A plan that asks for the grant on a bucket without reading the record asks the database the bucket is in. */
  @Test
  void aBucketOfTheTargetIsCheckedThere() throws Exception {
    final Database source = getServerDatabase(0, getDatabaseName());
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    final String sourceGroup = "linkSourceReader";
    try {
      target.getSchema().createVertexType("Bike");
      target.getSchema().createEdgeType("SoldBy");
      source.getSchema().createVertexType("LinkedOrder");
      source.getSchema().createVertexType("LinkedSecret");
      source.getSchema().createEdgeType("LinkedSecretEdge");
      final var holds = source.getSchema().createEdgeType("Holds");
      holds.createProperty("code", Type.INTEGER);
      holds.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "code");
      DatabaseLinks.create(source, TARGET);

      final RID[] records = new RID[2];
      target.transaction(() -> records[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity());
      source.transaction(() -> {
        final MutableVertex order = source.newVertex("LinkedOrder").set("name", "order").save();
        records[1] = order.getIdentity();
        for (int i = 0; i < 200; i++)
          order.newEdge("Holds", DatabaseLinks.newRID(source, TARGET, records[0]), "code", i);
      });
      target.transaction(() -> target.lookupByRID(records[0], true).asVertex().modify()
          .newEdge("SoldBy", DatabaseLinks.newRID(target, getDatabaseName(), records[1])));

      security.saveGroup(getDatabaseName(), sourceGroup, new JSONObject().put("access", new JSONArray()).put("types", new JSONObject()
          .put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))
          .put("LinkedSecret", new JSONObject().put("access", new JSONArray()))
          .put("LinkedSecretEdge", new JSONObject().put("access", new JSONArray()))));
      saveTargetGroup(security, "readRecord");
      createUser("linkboth", new JSONObject().put(getDatabaseName(), new JSONArray().put(sourceGroup)).put(TARGET, new JSONArray().put(GROUP)));

      final String byIndex = "MATCH (o)-[h:Holds {code: 7}]->(p) RETURN p.name AS name";
      final String byPredicate = "MATCH (o:LinkedOrder) WHERE (:Bike)<-[]-(o) RETURN o.name AS name";
      assertThat(query("linkboth", PASSWORD, "cypher", byIndex)).startsWith("200").contains("bike");
      assertThat(query("linkboth", PASSWORD, "cypher", byPredicate)).startsWith("200").contains("order");

      saveTargetGroup(security);
      assertThat(query("linkboth", PASSWORD, "cypher", byIndex)).startsWith("403").doesNotContain("bike");
      assertThat(query("linkboth", PASSWORD, "cypher", byPredicate)).startsWith("403");
    } finally {
      if (security.existsUser("linkboth"))
        security.dropUser("linkboth");
      if (target.isOpen())
        ((ServerDatabase) target).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
    }
  }

  /** Creating a link asks for the schema grant, does not tell which databases exist, and a link to one the caller may not access is not listed. */
  @Test
  void linksAreManagedWithTheCallerGrants() throws Exception {
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    final Database third = getServer(0).createDatabase(THIRD, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    try {
      security.saveGroup(getDatabaseName(), GROUP, new JSONObject().put("access", new JSONArray()).put("types", new JSONObject()
          .put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))));
      createUser("linkboth", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP)).put(TARGET, new JSONArray().put("admin")));
      createUser("linksource", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")).put(THIRD, new JSONArray().put("admin")));

      // no schema grant: the same refusal whether the database exists or not
      for (final String name : new String[] { TARGET, "nope" })
        assertThat(query("linkboth", PASSWORD, "CREATE DATABASE LINK TO " + name)).startsWith("403");

      // the schema grant, and no access to the target
      final String hidden = query("linksource", PASSWORD, "CREATE DATABASE LINK TO " + TARGET);
      final String missing = query("linksource", PASSWORD, "CREATE DATABASE LINK TO nope");
      assertThat(withoutRequestId(hidden)).startsWith("4").isEqualTo(withoutRequestId(missing).replace("nope", TARGET));

      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "CREATE DATABASE LINK TO " + TARGET)).startsWith("200");
      // a link the caller may not see is not told by the refusal of a second one either
      assertThat(withoutRequestId(query("linksource", PASSWORD, "CREATE DATABASE LINK TO " + TARGET))).isEqualTo(
          withoutRequestId(missing).replace("nope", TARGET));
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "CREATE DATABASE LINK TO " + TARGET)).startsWith("4").contains("already has a link");
      final String list = "SELECT id, database FROM schema:databaseLinks";
      assertThat(query("linkboth", PASSWORD, list)).startsWith("200").contains(TARGET);
      assertThat(query("linksource", PASSWORD, list)).startsWith("200").doesNotContain(TARGET);
      assertThat(withoutRequestId(query("linksource", PASSWORD, "CREATE DATABASE LINK IF NOT EXISTS TO " + TARGET))).as(
          "nor by the answer for the one that exists").isEqualTo(withoutRequestId(missing).replace("nope", TARGET));
      // the link back asks for the schema grant of the other database, and without it nothing is created in either
      createUser("linkreader", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")).put(THIRD, new JSONArray().put(GROUP)));
      assertThat(query("linkreader", PASSWORD, "CREATE DATABASE LINK TO " + THIRD)).startsWith("403").contains("UNIDIRECTIONAL");
      assertThat(DatabaseLinks.list(getServerDatabase(0, getDatabaseName()))).hasSize(1);
      assertThat(DatabaseLinks.list(third)).isEmpty();
      assertThat(query("linkreader", PASSWORD, "CREATE DATABASE LINK TO " + THIRD + " UNIDIRECTIONAL")).startsWith("200");
      assertThat(DatabaseLinks.list(third)).isEmpty();
      // and with it both are
      assertThat(query("linksource", PASSWORD, "CREATE DATABASE LINK IF NOT EXISTS TO " + THIRD)).startsWith("200");
      assertThat(DatabaseLinks.list(third)).hasSize(1);
      assertThat(query("linkboth", PASSWORD, "DROP DATABASE LINK TO " + TARGET)).startsWith("403");

      // the notes the engine completes the commits with are written by the engine only, whatever the grants
      final RID[] note = new RID[1];
      final Database source = getServerDatabase(0, getDatabaseName());
      source.command("sql", "CREATE DOCUMENT TYPE `DatabaseLinkPending` IF NOT EXISTS").close();
      source.transaction(() -> note[0] = source.newDocument("DatabaseLinkPending").set("database", "none", "time", 0L, "changes", "").save()
          .getIdentity());
      for (final String user : new String[] { "linksource", "root" })
        for (final String write : new String[] { "INSERT INTO `DatabaseLinkPending` SET database = 'x'", "DELETE FROM `DatabaseLinkPending`",
            "UPDATE `DatabaseLinkPending` SET changes = 'x'", "UPDATE " + note[0] + " SET changes = 'x'", "DELETE FROM " + note[0] })
          assertThat(query(user, user.equals("root") ? DEFAULT_PASSWORD_FOR_TESTS : PASSWORD, write)).as(user + ": " + write).startsWith("403");
      assertThat(source.countType("DatabaseLinkPending", true)).isEqualTo(1);
      // nor whether the link exists, or where it points
      for (final String name : new String[] { TARGET, "nope" })
        assertThat(query("linkboth", PASSWORD, "CREATE DATABASE LINK IF NOT EXISTS TO " + name)).startsWith("403").doesNotContain("already has");
    } finally {
      for (final String user : new String[] { "linkboth", "linksource", "linkreader" })
        if (security.existsUser(user))
          security.dropUser(user);
      for (final Database database : new Database[] { target, third })
        if (database.isOpen())
          ((ServerDatabase) database).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
      getServer(0).removeDatabase(THIRD);
    }
  }

  /** What a query answers from the type of a linked record, without loading it, asks for the grants the load would. */
  @Test
  void theTypeOfALinkedRecordIsReadWithTheCallerGrantsThere() throws Exception {
    final Database source = getServerDatabase(0, getDatabaseName());
    final Database target = getServer(0).createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
    final ServerSecurity security = getServer(0).getSecurity();
    try {
      target.getSchema().createVertexType("Bike");
      target.getSchema().createVertexType("SecretBike");
      target.getSchema().createEdgeType("SoldBy");
      source.getSchema().createVertexType("LinkedOrder");
      source.getSchema().createVertexType("LinkedShop");
      source.getSchema().createEdgeType("Holds");
      source.getSchema().createEdgeType("LocalHolds");
      source.getSchema().createVertexType("LinkedOwner");
      source.getSchema().createEdgeType("Owns");
      // A NAME THE TWO DATABASES HAVE
      target.getSchema().createEdgeType("Shares");
      source.getSchema().createEdgeType("Shares");
      DatabaseLinks.create(source, TARGET);

      final RID[] records = new RID[4];
      target.transaction(() -> {
        records[0] = target.newVertex("Bike").set("name", "bike").save().getIdentity();
        records[1] = target.newVertex("SecretBike").set("name", "prototype").save().getIdentity();
      });
      source.transaction(() -> {
        final MutableVertex order = source.newVertex("LinkedOrder").set("name", "order").save();
        records[2] = order.getIdentity();
        order.newEdge("Holds", DatabaseLinks.newRID(source, TARGET, records[0]));
        order.newEdge("Holds", DatabaseLinks.newRID(source, TARGET, records[1]));
        order.newEdge("LocalHolds", source.newVertex("LinkedShop").save());
        // HOLDS NO SecretBike
        final MutableVertex plain = source.newVertex("LinkedOrder").set("name", "plain").save();
        plain.newEdge("Holds", DatabaseLinks.newRID(source, TARGET, records[0]));
        for (final MutableVertex owned : new MutableVertex[] { order, plain }) {
          final MutableVertex owner = source.newVertex("LinkedOwner").set("name", owned.getString("name")).save();
          owner.newEdge("Owns", owned);
          owner.newEdge("Holds", owned);
          owner.newEdge("Shares", owned);
        }
      });
      target.transaction(() -> {
        final MutableVertex prototype = target.lookupByRID(records[1], true).asVertex().modify();
        final RID order = DatabaseLinks.newRID(target, getDatabaseName(), records[2]);
        records[3] = prototype.newEdge("SoldBy", order).getIdentity();
        prototype.newEdge("Shares", order);
      });

      final JSONObject read = new JSONObject().put("access", new JSONArray().put("readRecord"));
      final JSONObject none = new JSONObject().put("access", new JSONArray());
      security.saveGroup(TARGET, GROUP, new JSONObject().put("access", new JSONArray())
          .put("types", new JSONObject().put("*", read).put("SecretBike", none).put("SoldBy", none).put("Shares", none)));
      security.refreshAllDatabasePermissions();
      createUser("linkboth", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")).put(TARGET, new JSONArray().put(GROUP)));
      createUser("linksource", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin")));

      final String secret = DatabaseLinks.newRID(source, TARGET, records[1]).toString();
      final String sold = DatabaseLinks.newRID(source, TARGET, records[3]).toString();
      final String[] patterns = {
          "MATCH (o:LinkedOrder {name: '%s'}) RETURN COUNT { (o)-[:Holds]->(:%s) } AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) WHERE EXISTS { (o)-[:Holds]->(:%s) } RETURN count(o) AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) WHERE (o)-[:Holds]->(:%s) RETURN count(o) AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) RETURN size([(o)-[:Holds]->(:%s) | o]) AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) RETURN size([(o)-[:Holds]->(b:%s) WHERE b.name <> '' | b.name]) AS c",
          "MATCH (o:LinkedOrder {name: '%s'})-[:Holds]->(b:%s) RETURN count(b) AS c",
          "MATCH (o:LinkedOrder {name: '%s'})-[:Holds]->(b:%s) WITH b RETURN count(b.name) AS c",
          "MATCH (o:LinkedOrder {name: '%s'})-[h:Holds]->(b:%s) WITH h, b RETURN count(h) AS c",
          "MATCH (o:LinkedOrder {name: '%s'})-[:Holds]->(b:%s) RETURN count(DISTINCT b) AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) MATCH (b:%s)<-[h:Holds]-(o) WITH h, b RETURN count(b) AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) OPTIONAL MATCH (o)-[:Holds]->(b:%s) RETURN count(b) AS c",
          "MATCH (o:LinkedOrder {name: '%1$s'})-[h:Holds]->(:%2$s) WITH o, h MATCH (o)-[h]->(b:%2$s) RETURN count(b) AS c",
          "MATCH (o:LinkedOrder {name: '%s'}) CALL { WITH o MATCH (o)-[:Holds]->(b:%s) RETURN b } RETURN count(b) AS c",
          // THE DISTINCT ENDS OF A CHAIN, BY VERTICES AND BY EDGES
          "MATCH (o:LinkedOwner {name: '%s'})-[:Owns]->()-[:Holds]->(b:%s) RETURN count(DISTINCT b) AS c",
          "MATCH (o:LinkedOwner {name: '%s'})-[:Holds]->()-[:Holds]->(b:%s) RETURN count(DISTINCT b) AS c" };
      for (final String pattern : patterns) {
        for (final String order : new String[] { "order", "plain" }) {
          final String denied = pattern.formatted(order, "SecretBike");
          for (final String user : new String[] { "linkboth", "linksource" })
            assertThat(query(user, PASSWORD, "cypher", denied)).as(user + ": " + denied).startsWith("403");
          // THE LABEL THE CALLER MAY READ IS ANSWERED, NEXT TO A RECORD IT MAY NOT
          final String allowed = pattern.formatted(order, "Bike");
          assertThat(query("linkboth", PASSWORD, "cypher", allowed)).as(allowed).startsWith("200").contains("\"c\":1");
          assertThat(query("linksource", PASSWORD, "cypher", allowed)).as(allowed).startsWith("403");
        }
        assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "cypher", pattern.formatted("order", "SecretBike"))).startsWith("200")
            .contains("\"c\":1");
        assertThat(query("linkboth", PASSWORD, "cypher", pattern.formatted("order", "SecretBike"))).as("with the plan of root")
            .startsWith("403");
      }
      for (final String user : new String[] { "linkboth", "linksource" })
        assertThat(query(user, PASSWORD, "cypher", "MATCH (o:LinkedOrder) WHERE (o)<-[:SoldBy]-(:SecretBike) RETURN o.name AS name")).as(
            user).doesNotContain("\"order\"");

      // A TYPE ONLY THE LINKED DATABASE HAS IS REFUSED BY ITS NAME, WHATEVER THE GRAPH HOLDS
      for (final String order : new String[] { "order", "plain" }) {
        final String anchor = "MATCH (o:LinkedOrder {name: '" + order + "'}) ";
        final int incoming = order.equals("order") ? 1 : 0;
        for (final String pattern : new String[] { "RETURN COUNT { (o)<-[:SoldBy]-() } AS c", "RETURN COUNT { (o)-[:SoldBy]-() } AS c",
            "WHERE EXISTS { (o)<-[:SoldBy]-() } RETURN count(o) AS c", "WHERE (o)<-[:SoldBy]-() RETURN count(o) AS c",
            "RETURN size([(o)<-[:SoldBy]-() | o]) AS c", "MATCH (o)<-[:SoldBy]-() RETURN count(*) AS c" }) {
          assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, "cypher", anchor + pattern)).as(anchor + pattern).startsWith("200")
              .contains("\"c\":" + incoming);
          assertThat(query("linkboth", PASSWORD, "cypher", anchor + pattern)).as(anchor + pattern).startsWith("403");
          // THE EDGES OF A DATABASE THE CALLER MAY NOT ACCESS ARE NOT THERE
          assertThat(query("linksource", PASSWORD, "cypher", anchor + pattern)).as(anchor + pattern).startsWith("200").contains("\"c\":0");
        }
        for (final String pattern : new String[] { "WHERE NOT EXISTS { (o)<-[:SoldBy]-() } RETURN count(o) AS c",
            "WHERE NOT EXISTS { (o)-[:Holds]->(:SecretBike) } RETURN count(o) AS c",
            "WHERE NOT (o)-[:Holds]->(:SecretBike) RETURN count(o) AS c", "MATCH (o)-[:Holds]->(b:!SecretBike) RETURN count(b) AS c",
            "MATCH (o)-[:Holds]->(b:Bike&!SecretBike) RETURN count(b) AS c", "UNWIND ['" + DatabaseLinks.newRID(source, TARGET, records[0])
            + "'] AS rid MATCH (n:SecretBike) WHERE id(n) = rid RETURN count(n) AS c" })
          assertThat(query("linkboth", PASSWORD, "cypher", anchor + pattern)).as(anchor + pattern).startsWith("403");

        // A NAME THE TWO DATABASES HAVE IS REFUSED ONLY WHEN THE RECORDS OF THE LINKED ONE ARE MET
        for (final String pattern : new String[] { "RETURN COUNT { (o)<-[:Shares]-() } AS c",
            "WHERE EXISTS { (o)<-[:Shares]-() } RETURN count(o) AS c" }) {
          assertThat(query("linkboth", PASSWORD, "cypher", anchor + pattern)).as(anchor + pattern).startsWith(incoming == 1 ? "403" : "200");
          assertThat(query("linksource", PASSWORD, "cypher", anchor + pattern)).as(anchor + pattern).startsWith("200").contains("\"c\":1");
        }
        assertThat(query("linkboth", PASSWORD, "cypher",
            "MATCH (o:LinkedOwner {name: '" + order + "'}) RETURN COUNT { (o)-[:Shares]->() } AS c")).startsWith("200").contains("\"c\":1");
      }

      // A WALK OF ANY LENGTH LOADS WHAT IT GOES THROUGH, AND ASKS FOR THE LABEL OF ITS END EVEN WHEN NOTHING CARRIES IT
      for (final String order : new String[] { "order", "plain" })
        assertThat(query("linkboth", PASSWORD, "cypher",
            "MATCH (o:LinkedOrder {name: '" + order + "'})-[:Holds*1..2]->(b:SecretBike) RETURN count(b) AS c")).as(order).startsWith("403");

      // A LINKED ID NEEDS ACCESS TO ITS DATABASE, WHATEVER THE LABEL
      for (final String label : new String[] { "SecretBike", "Bike", "NoSuchType" })
        assertThat(query("linksource", PASSWORD, "cypher", "MATCH (n:" + label + ") WHERE id(n) = '" + secret + "' RETURN n")).as(label)
            .startsWith("403").doesNotContain("Bike");
      for (final String type : new String[] { "SoldBy", "NoSuchType" })
        assertThat(query("linksource", PASSWORD, "cypher", "MATCH ()-[r:" + type + "]->() WHERE id(r) = '" + sold + "' RETURN r")).as(type)
            .doesNotContain("SoldBy").doesNotContain(sold);
      // A LABEL THAT CANNOT BE READ IS REFUSED WHATEVER RECORD THE ID NAMES
      for (final int record : new int[] { 0, 1 })
        assertThat(query("linkboth", PASSWORD, "cypher",
            "MATCH (n:SecretBike) WHERE id(n) = '" + DatabaseLinks.newRID(source, TARGET, records[record]) + "' RETURN n")).startsWith("403");
      assertThat(query("linkboth", PASSWORD, "cypher", "MATCH (n:Bike) WHERE id(n) = '" + DatabaseLinks.newRID(source, TARGET, records[0])
          + "' RETURN n")).startsWith("200").contains("bike");
      // WHAT IS ALL IN THIS DATABASE NEEDS NO GRANT IN THE OTHER
      assertThat(query("linksource", PASSWORD, "cypher",
          "MATCH (o:LinkedOrder {name: 'order'}) RETURN COUNT { (o)-[:LocalHolds]->(:LinkedShop) } AS c")).startsWith("200").contains("\"c\":1");

      // A LINK IS LISTED TO WHO MAY ACCESS ITS DATABASE, OPEN OR CLOSED
      final String list = "SELECT id, database FROM schema:databaseLinks";
      ((ServerDatabase) target).getEmbedded().close();
      assertThat(query("linksource", PASSWORD, list)).startsWith("200").doesNotContain(TARGET);
      assertThat(query("linkboth", PASSWORD, list)).startsWith("200").contains(TARGET);
      assertThat(query("root", DEFAULT_PASSWORD_FOR_TESTS, list)).startsWith("200").contains(TARGET);
    } finally {
      for (final String user : new String[] { "linkboth", "linksource" })
        if (security.existsUser(user))
          security.dropUser(user);
      final Database reopened = getServer(0).getDatabaseForOperator(TARGET);
      ((ServerDatabase) reopened).getEmbedded().drop();
      getServer(0).removeDatabase(TARGET);
    }
  }

  private static String withoutRequestId(final String answer) {
    return answer.replaceAll("\"requestId\":\"[^\"]*\"", "");
  }

  private void createUser(final String name, final JSONObject databases) {
    final ServerSecurity security = getServer(0).getSecurity();
    if (security.existsUser(name))
      security.dropUser(name);
    security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword(PASSWORD)).put("databases", databases));
  }

  private String query(final String user, final String password, final String sql) throws IOException {
    return query(user, password, "sql", sql);
  }

  private String query(final String user, final String password, final String language, final String command) throws IOException {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(
        getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setRequestProperty("X-ArcadeDB-Linked-RIDs", "true");
    connection.setDoOutput(true);
    connection.getOutputStream()
        .write(new JSONObject().put("language", language).put("command", command).toString().getBytes(StandardCharsets.UTF_8));
    try {
      final int status = connection.getResponseCode();
      final var stream = status < 400 ? connection.getInputStream() : connection.getErrorStream();
      return status + " " + (stream == null ? "" : new String(stream.readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      connection.disconnect();
    }
  }
}
