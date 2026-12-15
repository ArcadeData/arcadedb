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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The fine-grained access control fixture the e2e classes share: the HTTP calls an administrator makes (database, group, user),
 * the privilege builders of the {@code types.<T>.privileges} format, and one data set whose visible part is known in advance.
 * <p>
 * {@link #createPeople} builds four {@code Person} vertices, three {@code Knows} edges and one {@code Note}; {@link #analystTypes}
 * is the group that restricts them. Under it a member sees exactly {@code alice} and {@code bob}, never {@code ssn}, {@code salary}
 * only for {@code alice}, the one edge between them, and only the {@code title} of the note:
 * <table>
 *   <caption>Person under {@link #analystTypes}</caption>
 *   <tr><th>name</th><th>secret</th><th>level</th><th>visible</th><th>why</th></tr>
 *   <tr><td>alice</td><td>false</td><td>PUBLIC</td><td>yes, with salary</td><td></td></tr>
 *   <tr><td>bob</td><td>false</td><td>INTERNAL</td><td>yes, without salary</td><td>salary denied where level = INTERNAL</td></tr>
 *   <tr><td>carol</td><td>true</td><td>PUBLIC</td><td>no</td><td>denied where secret = true</td></tr>
 *   <tr><td>erin</td><td>missing</td><td>PUBLIC</td><td>no</td><td>the condition is unknown, and an unknown deny applies</td></tr>
 * </table>
 */
final class FineGrainedAcl {
  static final String ROOT_PASSWORD = "playwithdata";
  static final String ROOT_AUTH     = basic("root", ROOT_PASSWORD);

  static final List<String> VISIBLE_PEOPLE = List.of("alice", "bob");
  static final List<String> ALL_PEOPLE     = List.of("alice", "bob", "carol", "erin");

  private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

  private final String baseUrl;

  record Response(int status, String body) {
    JSONArray result() {
      assertThat(status).as(body).isEqualTo(200);
      return new JSONObject(body).getJSONArray("result");
    }
  }

  FineGrainedAcl(final String host, final int httpPort) {
    this.baseUrl = "http://" + host + ":" + httpPort;
  }

  static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }

  Response send(final String method, final String path, final String auth, final String body) {
    final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(60))
        .header("Authorization", auth);
    if (body != null)
      request.header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(body));
    else
      request.method(method, HttpRequest.BodyPublishers.noBody());
    try {
      final HttpResponse<String> response = CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
      return new Response(response.statusCode(), response.body());
    } catch (final IOException e) {
      throw new IllegalStateException(method + " " + path + " failed", e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(method + " " + path + " interrupted", e);
    }
  }

  /** {@code POST /api/v1/command/<database>}: the statement runs in its own transaction. */
  Response command(final String database, final String language, final String command, final String auth) {
    return send("POST", "/api/v1/command/" + database, auth,
        new JSONObject().put("language", language).put("command", command).toString());
  }

  /** {@code POST /api/v1/query/<database>}: read only. */
  Response query(final String database, final String language, final String query, final String auth) {
    return send("POST", "/api/v1/query/" + database, auth, new JSONObject().put("language", language).put("command", query).toString());
  }

  JSONArray rootQuery(final String database, final String sql) {
    return query(database, "sql", sql, ROOT_AUTH).result();
  }

  void rootCommand(final String database, final String language, final String command) {
    command(database, language, command, ROOT_AUTH).result();
  }

  void createDatabase(final String database) {
    final Response response = send("POST", "/api/v1/server", ROOT_AUTH,
        new JSONObject().put("command", "create database " + database).toString());
    assertThat(response.status()).as(response.body()).isEqualTo(200);
  }

  void dropDatabase(final String database) {
    send("POST", "/api/v1/server", ROOT_AUTH, new JSONObject().put("command", "drop database " + database).toString());
  }

  void saveGroup(final String database, final String name, final JSONObject types) {
    final Response response = send("POST", "/api/v1/server/groups", ROOT_AUTH, group(database, name, types).toString());
    assertThat(response.status()).as(response.body()).isEqualTo(200);
  }

  void deleteGroup(final String database, final String name) {
    send("DELETE", "/api/v1/server/groups?database=" + encode(database) + "&name=" + encode(name), ROOT_AUTH, null);
  }

  /** The {@code types.<T>} entries of a stored group, as {@code GET /api/v1/server/groups} answers them. */
  JSONObject storedTypes(final String database, final String name) {
    final Response response = send("GET", "/api/v1/server/groups", ROOT_AUTH, null);
    assertThat(response.status()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body()).getJSONObject("result").getJSONObject("databases").getJSONObject(database)
        .getJSONObject("groups").getJSONObject(name).getJSONObject("types");
  }

  void createUser(final String user, final String password, final String database, final String group) {
    final JSONObject payload = new JSONObject().put("name", user).put("password", password)
        .put("databases", new JSONObject().put(database, new JSONArray().put(group)));
    final Response response = send("POST", "/api/v1/server/users", ROOT_AUTH, payload.toString());
    assertThat(response.status()).as(response.body()).isEqualTo(201);
  }

  void dropUser(final String user) {
    send("DELETE", "/api/v1/server/users?name=" + encode(user), ROOT_AUTH, null);
  }

  /** The schema and data described in the class comment, written by root. */
  void createPeople(final String database) {
    rootCommand(database, "sqlscript", """
        CREATE VERTEX TYPE Person;
        CREATE PROPERTY Person.name STRING;
        CREATE PROPERTY Person.secret BOOLEAN;
        CREATE PROPERTY Person.level STRING;
        CREATE PROPERTY Person.ssn STRING;
        CREATE PROPERTY Person.salary INTEGER;
        CREATE INDEX ON Person (name) UNIQUE;
        CREATE INDEX ON Person (ssn) NOTUNIQUE;
        CREATE EDGE TYPE Knows;
        CREATE DOCUMENT TYPE Note;
        CREATE VERTEX Person SET name = 'alice', secret = false, level = 'PUBLIC', ssn = '111', salary = 100;
        CREATE VERTEX Person SET name = 'bob', secret = false, level = 'INTERNAL', ssn = '222', salary = 200;
        CREATE VERTEX Person SET name = 'carol', secret = true, level = 'PUBLIC', ssn = '333', salary = 300;
        CREATE VERTEX Person SET name = 'erin', level = 'PUBLIC', ssn = '555', salary = 500;
        CREATE EDGE Knows FROM (SELECT FROM Person WHERE name = 'alice') TO (SELECT FROM Person WHERE name = 'bob');
        CREATE EDGE Knows FROM (SELECT FROM Person WHERE name = 'alice') TO (SELECT FROM Person WHERE name = 'carol');
        CREATE EDGE Knows FROM (SELECT FROM Person WHERE name = 'bob') TO (SELECT FROM Person WHERE name = 'erin');
        INSERT INTO Note SET title = 'q3 plan', body = 'reorganisation', author = 'alice';
        """);
  }

  /** The {@code types} of the group the class comment describes. */
  static JSONObject analystTypes() {
    return new JSONObject()
        .put("Person", typeEntry(denyRecordsWhere("secret", "=", true), denyProperties("readProperty", "ssn"),
            denyProperties("readProperty", "salary").put("where", where("level", "=", "INTERNAL")),
            denyProperties("updateProperty", "level")))
        .put("Knows", typeEntry())
        .put("Note", typeEntry(grantProperties("title"), deny("deleteRecord")));
  }

  /** The RID of the person called {@code name}, read by root. */
  String ridOf(final String database, final String name) {
    final JSONArray rows = rootQuery(database, "SELECT @rid AS rid FROM Person WHERE name = '" + name + "'");
    assertThat(rows.length()).as("person %s", name).isEqualTo(1);
    return rows.getJSONObject(0).getString("rid");
  }

  /** A property of the person called {@code name} as root reads it, null when the person does not exist. */
  Object rootPersonProperty(final String database, final String name, final String property) {
    final JSONArray rows = rootQuery(database, "SELECT " + property + " AS v FROM Person WHERE name = '" + name + "'");
    return rows.isEmpty() ? null : rows.getJSONObject(0).opt("v");
  }

  long rootCount(final String database, final String sql) {
    return rootQuery(database, sql).getJSONObject(0).getLong("c");
  }

  static JSONObject typeEntry(final JSONObject... privileges) {
    final JSONObject entry = new JSONObject().put("access",
        new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord"));
    if (privileges.length > 0) {
      final JSONArray array = new JSONArray();
      for (final JSONObject privilege : privileges)
        array.put(privilege);
      entry.put("privileges", array);
    }
    return entry;
  }

  static JSONObject deny(final String action) {
    return new JSONObject().put("effect", "deny").put("action", action);
  }

  static JSONObject denyRecordsWhere(final String property, final String operator, final Object value) {
    return deny("readRecord").put("where", where(property, operator, value));
  }

  static JSONObject denyProperties(final String action, final String... properties) {
    return deny(action).put("properties", new JSONArray(List.of(properties)));
  }

  static JSONObject grantProperties(final String... properties) {
    return new JSONObject().put("effect", "grant").put("action", "readProperty").put("properties", new JSONArray(List.of(properties)));
  }

  static JSONObject where(final String property, final String operator, final Object value) {
    return new JSONObject().put("property", property).put("operator", operator).put("value", value);
  }

  static JSONObject group(final String database, final String name, final JSONObject types) {
    return new JSONObject().put("database", database).put("name", name).put("resultSetLimit", -1).put("readTimeout", -1)
        .put("access", new JSONArray()).put("types", types);
  }

  /** The {@code name} of each row, in order. */
  static List<String> names(final JSONArray rows) {
    final List<String> names = new ArrayList<>(rows.length());
    for (int i = 0; i < rows.length(); i++)
      names.add(rows.getJSONObject(i).getString("name"));
    return names;
  }

  private static String encode(final String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }
}
