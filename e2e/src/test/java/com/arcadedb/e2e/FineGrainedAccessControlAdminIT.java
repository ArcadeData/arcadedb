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
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import redis.clients.jedis.Jedis;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Supplier;

import static com.arcadedb.e2e.FineGrainedAcl.ALL_PEOPLE;
import static com.arcadedb.e2e.FineGrainedAcl.ROOT_AUTH;
import static com.arcadedb.e2e.FineGrainedAcl.VISIBLE_PEOPLE;
import static com.arcadedb.e2e.FineGrainedAcl.denyRecordsWhere;
import static com.arcadedb.e2e.FineGrainedAcl.typeEntry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The administration of fine-grained rules on a running server: a group edited through {@code POST /api/v1/server/groups} applies
 * to the connections a member already holds on every protocol, a malformed edit is refused and leaves the rules in force, and an
 * API token carries rules of its own.
 * <p>
 * The connections of the first test are opened before the edits on purpose: the Bolt session, the PostgreSQL and Redis connections
 * and the MongoDB channel each authenticated once, and a cached copy of the member's permissions would keep answering the old rules.
 */
class FineGrainedAccessControlAdminIT extends ArcadeContainerTemplate {
  private static final String DATABASE = "fgacadmin";
  private static final String GROUP    = "fgacAdminAnalyst";
  private static final String USER     = "fgac-admin-analyst";
  private static final String PASSWORD = "fgacAdminPassword1";
  private static final String TOKEN    = "fgac-e2e-token";

  private static FineGrainedAcl acl;

  @BeforeAll
  static void createRestrictedMember() {
    acl = new FineGrainedAcl(ARCADE.getHost(), ARCADE.getMappedPort(2480));
    acl.createDatabase(DATABASE);
    acl.createPeople(DATABASE);
    acl.saveGroup(DATABASE, GROUP, FineGrainedAcl.analystTypes());
    acl.createUser(USER, PASSWORD, DATABASE, GROUP);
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
  void anEditedGroupAppliesToTheConnectionsAMemberAlreadyHolds() throws Exception {
    final Properties pgProperties = new Properties();
    pgProperties.setProperty("user", USER);
    pgProperties.setProperty("password", PASSWORD);
    pgProperties.setProperty("ssl", "false");

    final RemoteGrpcServer grpcServer = new RemoteGrpcServer(host, grpcPort, USER, PASSWORD, true, List.of());
    final RemoteGrpcDatabase grpc = new RemoteGrpcDatabase(grpcServer, host, grpcPort, httpPort, DATABASE, USER, PASSWORD);
    try (final RemoteDatabase remote = new RemoteDatabase(host, httpPort, DATABASE, USER, PASSWORD);
        final Connection postgres = DriverManager.getConnection("jdbc:postgresql://" + host + ":" + pgsqlPort + "/" + DATABASE,
            pgProperties);
        final Driver driver = GraphDatabase.driver("bolt://" + host + ":" + boltPort, AuthTokens.basic(USER, PASSWORD),
            Config.builder().withoutEncryption().build());
        final Session bolt = driver.session(SessionConfig.forDatabase(DATABASE));
        final Jedis redis = new Jedis(host, redisPort);
        final MongoClient mongo = new MongoClient(new ServerAddress(host, mongoPort),
            MongoCredential.createPlainCredential(USER, DATABASE, PASSWORD.toCharArray()),
            MongoClientOptions.builder().serverSelectionTimeout(10_000).build())) {
      remote.setTimeout(60_000);
      grpc.setTimeout(60_000);
      redis.auth(USER, PASSWORD);

      final Map<String, Supplier<List<String>>> views = new LinkedHashMap<>();
      views.put("http", () -> names(acl.query(DATABASE, "sql", "SELECT name FROM Person ORDER BY name",
          FineGrainedAcl.basic(USER, PASSWORD)).result()));
      views.put("remote", () -> names(remote.query("sql", "SELECT name FROM Person ORDER BY name")));
      views.put("grpc", () -> names(grpc.query("sql", "SELECT name FROM Person ORDER BY name")));
      views.put("postgres", () -> {
        final List<String> names = new ArrayList<>();
        try (final Statement statement = postgres.createStatement();
            final java.sql.ResultSet rs = statement.executeQuery("SELECT name FROM Person ORDER BY name")) {
          while (rs.next())
            names.add(rs.getString(1));
        } catch (final SQLException e) {
          throw new IllegalStateException(e);
        }
        return names;
      });
      views.put("bolt", () -> bolt.run("MATCH (p:Person) RETURN p.name AS name ORDER BY name").list(r -> r.get("name").asString()));
      views.put("redis", () -> {
        final List<String> names = new ArrayList<>();
        for (final String name : ALL_PEOPLE)
          if (redis.hget(DATABASE + ".Person[name]", name) != null)
            names.add(name);
        return names;
      });
      views.put("mongo", () -> {
        final List<String> names = new ArrayList<>();
        for (final Document person : mongo.getDatabase(DATABASE).getCollection("Person").find())
          names.add(person.getString("name"));
        names.sort(null);
        return names;
      });

      assertEveryView(views, VISIBLE_PEOPLE);

      // narrowed: bob is INTERNAL
      final JSONObject narrowed = FineGrainedAcl.analystTypes();
      narrowed.getJSONObject("Person").getJSONArray("privileges").put(denyRecordsWhere("level", "=", "INTERNAL"));
      acl.saveGroup(DATABASE, GROUP, narrowed);
      assertEveryView(views, List.of("alice"));

      // widened: no rule left on Person
      acl.saveGroup(DATABASE, GROUP, FineGrainedAcl.analystTypes().put("Person", typeEntry()));
      assertEveryView(views, ALL_PEOPLE);
      try (final Statement statement = postgres.createStatement();
          final java.sql.ResultSet rs = statement.executeQuery("SELECT ssn FROM Person WHERE name = 'alice'")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString(1)).as("ssn is readable once its rule is gone").isEqualTo("111");
      }

      acl.saveGroup(DATABASE, GROUP, FineGrainedAcl.analystTypes());
      assertEveryView(views, VISIBLE_PEOPLE);
    } finally {
      // the database first, then the server that owns the channel and its event loop
      grpc.close();
      grpcServer.close();
      acl.saveGroup(DATABASE, GROUP, FineGrainedAcl.analystTypes());
    }
  }

  @Test
  void aMalformedEditIsRefusedAndTheRulesInForceStay() {
    final JSONObject malformed = FineGrainedAcl.analystTypes();
    // grant is allowed for the two read actions only
    malformed.getJSONObject("Person").getJSONArray("privileges")
        .put(new JSONObject().put("effect", "grant").put("action", "deleteRecord"));
    final FineGrainedAcl.Response refused = acl.send("POST", "/api/v1/server/groups", ROOT_AUTH,
        FineGrainedAcl.group(DATABASE, GROUP, malformed).toString());
    assertThat(refused.status()).as(refused.body()).isEqualTo(400);

    assertThat(acl.storedTypes(DATABASE, GROUP).getJSONObject("Person").getJSONArray("privileges").length())
        .isEqualTo(FineGrainedAcl.analystTypes().getJSONObject("Person").getJSONArray("privileges").length());
    assertThat(names(acl.query(DATABASE, "sql", "SELECT name FROM Person ORDER BY name", FineGrainedAcl.basic(USER, PASSWORD))
        .result())).containsExactlyElementsOf(VISIBLE_PEOPLE);
  }

  @Test
  void theStoredGroupRoundTripsItsPrivileges() {
    final JSONObject stored = acl.storedTypes(DATABASE, GROUP);
    final JSONObject expected = FineGrainedAcl.analystTypes();
    for (final String type : expected.keySet())
      assertThat(stored.getJSONObject(type).toString()).as(type).isEqualTo(expected.getJSONObject(type).toString());
  }

  @Test
  void anApiTokenCarriesItsOwnRules() {
    final JSONObject permissions = new JSONObject().put("types", new JSONObject().put("Person",
        new JSONObject().put("access", new JSONArray().put("readRecord")).put("privileges", new JSONArray()
            .put(denyRecordsWhere("level", "=", "INTERNAL"))
            .put(FineGrainedAcl.denyProperties("readProperty", "salary")))));
    final FineGrainedAcl.Response created = acl.send("POST", "/api/v1/server/api-tokens", ROOT_AUTH,
        new JSONObject().put("name", TOKEN).put("database", DATABASE).put("expiresAt", 0).put("permissions", permissions).toString());
    assertThat(created.status()).as(created.body()).isEqualTo(201);
    final String token = new JSONObject(created.body()).getJSONObject("result").getString("token");
    try {
      final JSONArray people = acl.query(DATABASE, "sql", "SELECT FROM Person ORDER BY name", "Bearer " + token).result();
      // the token's rules, not the analyst group's: carol and erin are visible, bob is not, ssn is, salary is not
      assertThat(names(people)).containsExactly("alice", "carol", "erin");
      for (int i = 0; i < people.length(); i++) {
        assertThat(people.getJSONObject(i).has("salary")).isFalse();
        assertThat(people.getJSONObject(i).has("ssn")).isTrue();
      }
      // readRecord only: a write is refused
      final FineGrainedAcl.Response write = acl.command(DATABASE, "sql", "UPDATE Person SET nickname = 'x' WHERE name = 'alice'",
          "Bearer " + token);
      assertThat(write.status()).as(write.body()).isEqualTo(403);

      // a malformed token is refused at creation
      final JSONObject badPermissions = new JSONObject().put("types", new JSONObject().put("Person",
          new JSONObject().put("access", new JSONArray().put("readRecord"))
              .put("privileges", new JSONArray().put(new JSONObject().put("effect", "deny").put("action", "explode")))));
      final FineGrainedAcl.Response refused = acl.send("POST", "/api/v1/server/api-tokens", ROOT_AUTH,
          new JSONObject().put("name", TOKEN + "-bad").put("database", DATABASE).put("expiresAt", 0).put("permissions", badPermissions)
              .toString());
      assertThat(refused.status()).as(refused.body()).isEqualTo(400);
    } finally {
      acl.send("DELETE", "/api/v1/server/api-tokens?token=" + token, ROOT_AUTH, null);
    }
  }

  private static void assertEveryView(final Map<String, Supplier<List<String>>> views, final List<String> expected) {
    for (final Map.Entry<String, Supplier<List<String>>> view : views.entrySet())
      assertThat(view.getValue().get()).as(view.getKey()).containsExactlyElementsOf(expected);
  }

  private static List<String> names(final ResultSet resultSet) {
    final List<String> names = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext())
        names.add(resultSet.next().getProperty("name"));
    }
    return names;
  }

  private static List<String> names(final JSONArray rows) {
    return FineGrainedAcl.names(rows);
  }
}
