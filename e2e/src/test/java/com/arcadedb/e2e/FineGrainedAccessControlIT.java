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
package com.arcadedb.e2e;

import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.remote.grpc.RemoteGrpcDatabase;
import com.arcadedb.remote.grpc.RemoteGrpcServer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.exceptions.Neo4jException;
import org.neo4j.driver.types.Node;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static com.arcadedb.e2e.FineGrainedAcl.ALL_PEOPLE;
import static com.arcadedb.e2e.FineGrainedAcl.VISIBLE_PEOPLE;
import static com.arcadedb.e2e.FineGrainedAcl.names;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Fine-grained access control through every client the image ships: HTTP (SQL, openCypher, Gremlin), the Java remote API, the
 * PostgreSQL, Bolt, gRPC, Redis and MongoDB wire protocols. Each protocol binds the authenticated user to the database on its own
 * code path, so each is a separate way for a rule to be skipped; the same restricted member must see the same rows and the same
 * properties through all of them, and have the same writes refused.
 * <p>
 * The data set and the group are {@link FineGrainedAcl#createPeople} and {@link FineGrainedAcl#analystTypes}: the member sees
 * {@code alice} and {@code bob}, never {@code ssn}, {@code salary} only for {@code alice}, one {@code Knows} edge and only the title
 * of the {@code Note}. {@link #rootSeesEverything} checks the fixture itself, so a rule that hid too much would not pass for one
 * that hid the right rows.
 */
class FineGrainedAccessControlIT extends ArcadeContainerTemplate {
  private static final String DATABASE = "fgac";
  private static final String GROUP    = "fgacAnalyst";
  private static final String USER     = "fgac-analyst";
  private static final String PASSWORD = "fgacAnalystPassword1";
  private static final String AUTH     = FineGrainedAcl.basic(USER, PASSWORD);

  private static FineGrainedAcl acl;
  private static String         aliceRid;
  private static String         carolRid;

  @BeforeAll
  static void createRestrictedMember() {
    acl = new FineGrainedAcl(ARCADE.getHost(), ARCADE.getMappedPort(2480));
    acl.createDatabase(DATABASE);
    acl.createPeople(DATABASE);
    acl.saveGroup(DATABASE, GROUP, FineGrainedAcl.analystTypes());
    acl.createUser(USER, PASSWORD, DATABASE, GROUP);
    aliceRid = acl.ridOf(DATABASE, "alice");
    carolRid = acl.ridOf(DATABASE, "carol");
  }

  @AfterAll
  static void dropRestrictedMember() {
    if (acl == null)
      return;
    acl.dropUser(USER);
    acl.deleteGroup(DATABASE, GROUP);
    acl.dropDatabase(DATABASE);
  }

  @Test
  void rootSeesEverything() {
    final JSONArray people = acl.rootQuery(DATABASE, "SELECT FROM Person ORDER BY name");
    assertThat(names(people)).containsExactlyElementsOf(ALL_PEOPLE);
    for (int i = 0; i < people.length(); i++)
      assertThat(people.getJSONObject(i).has("ssn")).isTrue();
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Knows")).isEqualTo(3);
    assertThat(acl.rootQuery(DATABASE, "SELECT FROM Note").getJSONObject(0).getString("body")).isEqualTo("reorganisation");
  }

  // HTTP ------------------------------------------------------------------------------------------------------------------------

  @Test
  void httpSqlReturnsOnlyTheVisibleRowsAndProperties() {
    final JSONArray people = userSql("SELECT FROM Person ORDER BY name");
    assertThat(names(people)).containsExactlyElementsOf(VISIBLE_PEOPLE);
    for (int i = 0; i < people.length(); i++)
      assertThat(people.getJSONObject(i).has("ssn")).as("ssn in %s", people.getJSONObject(i)).isFalse();
    assertThat(people.getJSONObject(0).getInt("salary")).isEqualTo(100);
    assertThat(people.getJSONObject(1).has("salary")).as("bob's salary is denied where level = INTERNAL").isFalse();

    assertThat(userSql("SELECT count(*) AS c FROM Person").getJSONObject(0).getLong("c")).isEqualTo(2);
    assertThat(names(userSql("SELECT FROM Person WHERE name IN ['carol', 'erin']"))).isEmpty();
    assertThat(userSql("SELECT FROM " + carolRid).length()).isZero();
  }

  @Test
  void httpSqlFiltersOnTheMaskedValueNotTheStoredOne() {
    // salary is not indexed: the filter scans and sees what the member sees
    assertThat(names(userSql("SELECT FROM Person WHERE salary = 100"))).containsExactly("alice");
    assertThat(names(userSql("SELECT FROM Person WHERE salary = 200"))).as("bob's salary is masked").isEmpty();
    assertThat(names(userSql("SELECT FROM Person WHERE salary IS NULL"))).containsExactly("bob");
  }

  @Test
  void httpSqlRefusesAnIndexOverAHiddenProperty() {
    // Person[ssn] answers from the stored keys, so the member may not use it, whatever the key
    for (final String ssn : new String[] { "111", "333", "nobody" }) {
      final FineGrainedAcl.Response response = acl.query(DATABASE, "sql", "SELECT FROM Person WHERE ssn = '" + ssn + "'", AUTH);
      assertThat(response.status()).as(response.body()).isEqualTo(403);
    }
  }

  @Test
  void httpSqlTraversalsSkipEdgesToHiddenVertices() {
    assertThat(names(userSql("SELECT expand(out('Knows')) FROM Person WHERE name = 'alice'"))).containsExactly("bob");
    assertThat(names(userSql("SELECT expand(both('Knows')) FROM Person WHERE name = 'bob'"))).containsExactly("alice");
    assertThat(userSql("SELECT count(*) AS c FROM Knows").getJSONObject(0).getLong("c")).isEqualTo(1);
    assertThat(userSql("SELECT out('Knows').size() AS n FROM Person WHERE name = 'alice'").getJSONObject(0).getInt("n")).isEqualTo(1);
  }

  @Test
  void httpSqlShowsOnlyTheWhitelistedPropertiesOfANote() {
    final JSONArray notes = userSql("SELECT FROM Note");
    assertThat(notes.length()).isEqualTo(1);
    final JSONObject note = notes.getJSONObject(0);
    assertThat(note.getString("title")).isEqualTo("q3 plan");
    assertThat(note.has("body")).isFalse();
    assertThat(note.has("author")).isFalse();
  }

  @Test
  void httpOpenCypherReturnsOnlyTheVisibleRowsAndProperties() {
    final JSONArray people = userRows("opencypher",
        "MATCH (p:Person) RETURN p.name AS name, p.ssn AS ssn, p.salary AS salary ORDER BY name");
    assertThat(names(people)).containsExactlyElementsOf(VISIBLE_PEOPLE);
    assertThat(people.getJSONObject(0).isNull("ssn")).isTrue();
    assertThat(people.getJSONObject(1).isNull("ssn")).isTrue();
    assertThat(people.getJSONObject(0).getInt("salary")).isEqualTo(100);
    assertThat(people.getJSONObject(1).isNull("salary")).isTrue();

    assertThat(userRows("opencypher", "MATCH (p:Person) RETURN count(p) AS c").getJSONObject(0).getLong("c")).isEqualTo(2);
    assertThat(userRows("opencypher", "MATCH ()-[r:Knows]->() RETURN count(r) AS c").getJSONObject(0).getLong("c")).isEqualTo(1);
    assertThat(names(userRows("opencypher", "MATCH (:Person {name: 'alice'})-[:Knows]->(b) RETURN b.name AS name")))
        .containsExactly("bob");
    assertThat(userRows("opencypher", "MATCH (p:Person) WHERE p.name IN ['carol', 'erin'] RETURN p").length()).isZero();
    assertThat(userRows("opencypher", "MATCH (a:Person {name: 'alice'})-[*1..3]-(b) RETURN DISTINCT b.name AS name").length())
        .as("a variable-length path does not walk through a hidden vertex").isEqualTo(1);
  }

  @Test
  void httpGremlinReturnsOnlyTheVisibleRowsAndProperties() {
    assumeGremlin();
    assertThat(scalars(userRows("gremlin", "g.V().hasLabel('Person').values('name').order()"))).containsExactly("alice", "bob");
    assertThat(scalars(userRows("gremlin", "g.V().hasLabel('Person').values('ssn')"))).isEmpty();
    assertThat(scalars(userRows("gremlin", "g.E().hasLabel('Knows').count()"))).containsExactly(1);
    assertThat(scalars(userRows("gremlin", "g.V().has('Person', 'name', 'alice').out('Knows').values('name')")))
        .containsExactly("bob");
  }

  @Test
  void httpRefusesWritingADeniedOrHiddenProperty() {
    assertRefused(acl.command(DATABASE, "sql", "UPDATE Person SET level = 'TOP' WHERE name = 'alice'", AUTH));
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "level")).isEqualTo("PUBLIC");

    assertRefused(acl.command(DATABASE, "sql", "UPDATE Person SET ssn = '999' WHERE name = 'alice'", AUTH));
    assertRefused(acl.command(DATABASE, "sql", "UPDATE Person REMOVE ssn WHERE name = 'alice'", AUTH));
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");

    // creating a record is refused the same way: a property under deny updateProperty, or one the member could not read on the
    // new record, whatever its value (a colliding ssn and a free one alike). A refused insert leaves nothing behind
    assertRefused(acl.command(DATABASE, "sql", "INSERT INTO Person SET name = 'zed', secret = false, level = 'PUBLIC'", AUTH));
    // control: the index over ssn is UNIQUE, and root's own insert of the key '111' is stopped by it. The member's refusals below are
    // another one (a privilege, not a duplicate), and the same for the key that is taken and the key that is free
    final FineGrainedAcl.Response duplicate = acl.command(DATABASE, "sql",
        "INSERT INTO Person SET name = 'zed', secret = false, ssn = '111'", FineGrainedAcl.ROOT_AUTH);
    assertThat(duplicate.status()).as(duplicate.body()).isNotEqualTo(200);
    assertThat(duplicate.body()).containsIgnoringCase("duplicat");
    for (final String ssn : new String[] { "111", "000" })
      for (final String statement : new String[] { "INSERT INTO Person SET name = 'zed', secret = false, ssn = '" + ssn + "'",
          "INSERT INTO Person SET name = 'zed', secret = false, ssn = '" + ssn + "' ON DUPLICATE KEY SKIP" }) {
        final FineGrainedAcl.Response refused = acl.command(DATABASE, "sql", statement, AUTH);
        assertRefused(refused);
        assertThat(refused.body()).as(statement).contains("ssn").doesNotContainIgnoringCase("duplicat").doesNotContain("@skipped");
      }
    // salary is hidden where level = INTERNAL, and on a record without level the condition is unknown, which hides
    assertRefused(acl.command(DATABASE, "sql", "INSERT INTO Person SET name = 'zed', secret = false, salary = 1", AUTH));
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Person WHERE name = 'zed'")).isZero();
  }

  @Test
  void httpUpdateKeepsTheHiddenPropertiesItCannotSee() {
    try {
      assertThat(acl.command(DATABASE, "sql", "UPDATE Person SET nickname = 'al' WHERE name = 'alice'", AUTH).result()
          .getJSONObject(0).getLong("count")).isEqualTo(1);
      assertThat(acl.rootPersonProperty(DATABASE, "alice", "nickname")).isEqualTo("al");
      assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");

      // bob's salary is masked for the member, and survives the member's save of bob
      assertThat(acl.command(DATABASE, "sql", "UPDATE Person SET nickname = 'b' WHERE name = 'bob'", AUTH).result()
          .getJSONObject(0).getLong("count")).isEqualTo(1);
      assertThat(acl.rootPersonProperty(DATABASE, "bob", "salary")).isEqualTo(200);
      assertThat(acl.rootPersonProperty(DATABASE, "bob", "ssn")).isEqualTo("222");
    } finally {
      acl.rootCommand(DATABASE, "sql", "UPDATE Person REMOVE nickname WHERE name IN ['alice', 'bob']");
    }
  }

  @Test
  void httpWritesToAHiddenRecordFindNothing() {
    assertThat(acl.command(DATABASE, "sql", "UPDATE Person SET nickname = 'c' WHERE name = 'carol'", AUTH).result()
        .getJSONObject(0).getLong("count")).isZero();
    assertThat(acl.command(DATABASE, "sql", "DELETE FROM Person WHERE name IN ['carol', 'erin']", AUTH).result()
        .getJSONObject(0).getLong("count")).isZero();
    assertThat(acl.rootPersonProperty(DATABASE, "carol", "nickname")).isNull();
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Person")).isEqualTo(4);
  }

  @Test
  void httpRefusesADeniedRecordAction() {
    assertRefused(acl.command(DATABASE, "sql", "DELETE FROM Note", AUTH));
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Note")).isEqualTo(1);
  }

  @Test
  void httpCreatedRecordsFollowTheSameRules() {
    try {
      acl.command(DATABASE, "sql", "INSERT INTO Person SET name = 'zoe', secret = false, nickname = 'z'", AUTH).result();
      final JSONArray people = userSql("SELECT FROM Person ORDER BY name");
      assertThat(names(people)).containsExactly("alice", "bob", "zoe");
      assertThat(people.getJSONObject(2).getString("nickname")).isEqualTo("z");

      // a record the member writes with secret = true is hidden from the member as soon as it is committed
      acl.command(DATABASE, "sql", "INSERT INTO Person SET name = 'yan', secret = true", AUTH).result();
      assertThat(names(userSql("SELECT FROM Person WHERE name = 'yan'"))).isEmpty();
      assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Person WHERE name = 'yan'")).isEqualTo(1);
    } finally {
      acl.rootCommand(DATABASE, "sql", "DELETE FROM Person WHERE name IN ['zoe', 'yan']");
    }
  }

  // Java remote API (HTTP) --------------------------------------------------------------------------------------------------------

  @Test
  void remoteDatabaseLooksUpAHiddenRecordAsMissing() {
    try (final RemoteDatabase database = new RemoteDatabase(host, httpPort, DATABASE, USER, PASSWORD)) {
      database.setTimeout(60_000);
      assertThat(resultNames(database.query("sql", "SELECT name FROM Person ORDER BY name"))).containsExactlyElementsOf(VISIBLE_PEOPLE);
      assertThat(database.countType("Person", true)).isEqualTo(2);

      final Document alice = database.lookupByRID(new RID(aliceRid)).asDocument();
      assertThat(alice.getString("name")).isEqualTo("alice");
      assertThat(alice.has("ssn")).isFalse();

      assertThatThrownBy(() -> database.lookupByRID(new RID(carolRid))).isInstanceOf(RecordNotFoundException.class);
      assertThat(database.existsRecord(new RID(carolRid))).isFalse();
      assertThat(database.existsRecord(new RID(aliceRid))).isTrue();

      assertThatThrownBy(() -> database.command("sql", "UPDATE Person SET ssn = '0' WHERE name = 'alice'"))
          .isInstanceOf(SecurityException.class).hasMessageContaining("ssn");
    }
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");
  }

  // PostgreSQL ----------------------------------------------------------------------------------------------------------------------

  @Test
  void postgresReturnsOnlyTheVisibleRowsAndProperties() throws Exception {
    try (final Connection connection = postgres(); final Statement statement = connection.createStatement()) {
      final List<String> names = new ArrayList<>();
      try (final java.sql.ResultSet rs = statement.executeQuery("SELECT name, ssn, salary FROM Person ORDER BY name")) {
        while (rs.next()) {
          names.add(rs.getString("name"));
          assertThat(rs.getObject("ssn")).as("ssn of %s", rs.getString("name")).isNull();
          if ("alice".equals(rs.getString("name")))
            assertThat(rs.getInt("salary")).isEqualTo(100);
          else
            assertThat(rs.getObject("salary")).isNull();
        }
      }
      assertThat(names).containsExactlyElementsOf(VISIBLE_PEOPLE);

      try (final java.sql.ResultSet rs = statement.executeQuery("SELECT count(*) AS c FROM Person")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getLong("c")).isEqualTo(2);
      }
      try (final java.sql.ResultSet rs = statement.executeQuery("SELECT FROM Person WHERE name = 'carol'")) {
        assertThat(rs.next()).isFalse();
      }
    }
  }

  @Test
  void postgresRefusesWritingAHiddenProperty() throws Exception {
    try (final Connection connection = postgres(); final Statement statement = connection.createStatement()) {
      assertThatThrownBy(() -> statement.execute("UPDATE Person SET ssn = '0' WHERE name = 'bob'")).isInstanceOf(SQLException.class)
          .hasMessageContaining("ssn");
    }
    assertThat(acl.rootPersonProperty(DATABASE, "bob", "ssn")).isEqualTo("222");
  }

  // Bolt ----------------------------------------------------------------------------------------------------------------------------

  @Test
  void boltReturnsOnlyTheVisibleNodesAndProperties() {
    try (final Driver driver = bolt(); final Session session = driver.session(SessionConfig.forDatabase(DATABASE))) {
      final List<Record> records = session.run("MATCH (p:Person) RETURN p ORDER BY p.name").list();
      final List<String> names = new ArrayList<>();
      for (final Record record : records) {
        final Node node = record.get("p").asNode();
        names.add(node.get("name").asString());
        assertThat(node.containsKey("ssn")).as("ssn in %s", node.asMap()).isFalse();
      }
      assertThat(names).containsExactlyElementsOf(VISIBLE_PEOPLE);
      assertThat(records.get(0).get("p").asNode().get("salary").asInt()).isEqualTo(100);
      assertThat(records.get(1).get("p").asNode().containsKey("salary")).isFalse();

      assertThat(session.run("MATCH (:Person {name: 'alice'})-[:Knows]->(b) RETURN b.name AS name").list(r -> r.get("name").asString()))
          .containsExactly("bob");
      assertThat(session.run("MATCH ()-[r:Knows]->() RETURN count(r) AS c").single().get("c").asLong()).isEqualTo(1);
    }
  }

  @Test
  void boltRefusesWritingAHiddenPropertyAndCannotDeleteAHiddenNode() {
    try (final Driver driver = bolt(); final Session session = driver.session(SessionConfig.forDatabase(DATABASE))) {
      assertThatThrownBy(() -> session.run("MATCH (p:Person {name: 'alice'}) SET p.ssn = '0'").consume())
          .isInstanceOf(Neo4jException.class).hasMessageContaining("ssn");
      session.run("MATCH (p:Person {name: 'carol'}) DETACH DELETE p").consume();
    }
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Person WHERE name = 'carol'")).isEqualTo(1);
    assertThat(acl.rootCount(DATABASE, "SELECT count(*) AS c FROM Knows")).isEqualTo(3);
  }

  // gRPC ----------------------------------------------------------------------------------------------------------------------------

  @Test
  void grpcReturnsOnlyTheVisibleRowsAndRefusesHiddenWrites() {
    // the database is closed first, then the server that owns the channel and its event loop
    try (final RemoteGrpcServer server = new RemoteGrpcServer(host, grpcPort, USER, PASSWORD, true, List.of());
        final RemoteGrpcDatabase database = new RemoteGrpcDatabase(server, host, grpcPort, httpPort, DATABASE, USER, PASSWORD)) {
      database.setTimeout(60_000);
      assertThat(resultNames(database.query("sql", "SELECT name, ssn FROM Person ORDER BY name"))).containsExactlyElementsOf(VISIBLE_PEOPLE);
      try (final ResultSet rs = database.query("sql", "SELECT ssn FROM Person")) {
        while (rs.hasNext())
          assertThat(rs.next().<Object>getProperty("ssn")).isNull();
      }
      assertThat(resultNames(database.queryStream("opencypher", "MATCH (p:Person) RETURN p.name AS name ORDER BY name")))
          .containsExactlyElementsOf(VISIBLE_PEOPLE);
      assertThat(database.countType("Person", true)).isEqualTo(2);
      assertThatThrownBy(() -> database.lookupByRID(new RID(carolRid))).isInstanceOf(RecordNotFoundException.class);

      assertThatThrownBy(() -> database.command("sql", "UPDATE Person SET ssn = '0' WHERE name = 'alice'"))
          .isInstanceOf(RuntimeException.class).hasMessageContaining("ssn");
    }
    assertThat(acl.rootPersonProperty(DATABASE, "alice", "ssn")).isEqualTo("111");
  }

  // Redis ---------------------------------------------------------------------------------------------------------------------------

  @Test
  void redisAnswersAHiddenRecordAsAMissingKey() {
    try (final Jedis jedis = new Jedis(host, redisPort)) {
      jedis.auth(USER, PASSWORD);

      final JSONObject alice = new JSONObject(jedis.hget(DATABASE + ".Person[name]", "alice"));
      assertThat(alice.getString("name")).isEqualTo("alice");
      assertThat(alice.has("ssn")).isFalse();

      for (final String hidden : new String[] { "carol", "erin" }) {
        assertThat(jedis.hget(DATABASE + ".Person[name]", hidden)).as(hidden).isNull();
        assertThat(jedis.hexists(DATABASE + ".Person[name]", hidden)).as(hidden).isFalse();
      }
      assertThat(jedis.hget(DATABASE, carolRid)).isNull();
      assertThat(jedis.hget(DATABASE, aliceRid)).isNotNull();

      assertThatThrownBy(() -> jedis.hget(DATABASE + ".Person[ssn]", "111")).isInstanceOf(JedisDataException.class);
    }
  }

  // MongoDB -------------------------------------------------------------------------------------------------------------------------

  @Test
  void mongoFindsOnlyTheVisibleDocumentsAndProperties() {
    try (final MongoClient client = new MongoClient(new ServerAddress(host, mongoPort),
        MongoCredential.createPlainCredential(USER, DATABASE, PASSWORD.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(10_000).build())) {
      final MongoCollection<org.bson.Document> people = client.getDatabase(DATABASE).getCollection("Person");
      final List<String> names = new ArrayList<>();
      for (final org.bson.Document person : people.find()) {
        names.add(person.getString("name"));
        assertThat(person.containsKey("ssn")).as("ssn in %s", person).isFalse();
      }
      assertThat(names).containsExactlyInAnyOrderElementsOf(VISIBLE_PEOPLE);
      assertThat(people.find(new org.bson.Document("name", "carol")).first()).isNull();
    }
  }

  // helpers -------------------------------------------------------------------------------------------------------------------------

  private JSONArray userSql(final String sql) {
    return userRows("sql", sql);
  }

  private JSONArray userRows(final String language, final String query) {
    return acl.query(DATABASE, language, query, AUTH).result();
  }

  private static void assertRefused(final FineGrainedAcl.Response response) {
    assertThat(response.status()).as(response.body()).isEqualTo(403);
  }

  /** The single value of each row, for languages (Gremlin) whose rows are bare values. */
  private static List<Object> scalars(final JSONArray rows) {
    final List<Object> values = new ArrayList<>(rows.length());
    for (int i = 0; i < rows.length(); i++) {
      final Object row = rows.get(i);
      if (row instanceof JSONObject object && object.length() == 1)
        values.add(object.get(object.keySet().iterator().next()));
      else
        values.add(row);
    }
    return values;
  }

  private static List<String> resultNames(final ResultSet resultSet) {
    final List<String> names = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        names.add(row.getProperty("name"));
      }
    }
    return names;
  }

  private Connection postgres() throws SQLException {
    final Properties properties = new Properties();
    properties.setProperty("user", USER);
    properties.setProperty("password", PASSWORD);
    properties.setProperty("ssl", "false");
    return DriverManager.getConnection("jdbc:postgresql://" + host + ":" + pgsqlPort + "/" + DATABASE, properties);
  }

  private Driver bolt() {
    return GraphDatabase.driver("bolt://" + host + ":" + boltPort, AuthTokens.basic(USER, PASSWORD),
        Config.builder().withoutEncryption().build());
  }
}
