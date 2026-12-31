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
package com.arcadedb.redis;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The keys the Redis surfaces keep in the global variables of a database are written under the same rule as {@code SET GLOBAL}:
 * createRecord or updateRecord on at least one type. Reading them asks nothing more than access to the database, and the keys a
 * connection keeps for itself, with no database selected, belong to it alone.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class RedisGlobalVariableWriteRulesTest extends BaseRedisServerTest {
  private static final String PASSWORD = "limitedPassword1";

  @Override
  protected void populateDatabase() {
    getDatabase(0).command("sql", "CREATE DOCUMENT TYPE Doc");
  }

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Redis Protocol:com.arcadedb.redis.RedisProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void theWireProtocolRefusesWritesToAUserWithNoWriteGrant() {
    for (final String group : new String[] { "readonly", "noGrants" }) {
      seed();
      createUser(group, group);
      try (final Jedis jedis = new Jedis("localhost", getServerRedisPort())) {
        jedis.auth(group, PASSWORD);
        final String prefix = getDatabaseName() + ".";
        final List<String> accepted = new ArrayList<>();
        refused(accepted, "SET", () -> jedis.set(prefix + "k", "changed"));
        refused(accepted, "SET NX", () -> jedis.setnx(prefix + "fresh", "v"));
        refused(accepted, "GETSET", () -> jedis.getSet(prefix + "k", "changed"));
        refused(accepted, "INCR", () -> jedis.incr(prefix + "counter"));
        refused(accepted, "INCRBYFLOAT", () -> jedis.incrByFloat(prefix + "counter", 1.5));
        refused(accepted, "DECRBY", () -> jedis.decrBy(prefix + "counter", 3));
        refused(accepted, "GETDEL", () -> jedis.getDel(prefix + "k"));
        refused(accepted, "HSET", () -> jedis.sendCommand(redis.clients.jedis.Protocol.Command.HSET, getDatabaseName(),
            "{\"id\":\"k\",\"x\":1}"));
        refused(accepted, "HDEL", () -> jedis.hdel(getDatabaseName(), "k"));
        assertThat(accepted).as("group " + group).isEmpty();
      }
      assertUnchanged();
      dropUser(group);
    }
  }

  @Test
  void readsAndTheKeysOfTheConnectionStayOpen() {
    seed();
    createUser("reader", "readonly");
    try (final Jedis jedis = new Jedis("localhost", getServerRedisPort())) {
      jedis.auth("reader", PASSWORD);
      assertThat(jedis.get(getDatabaseName() + ".k")).isEqualTo("original");
      assertThat(jedis.exists(getDatabaseName() + ".k")).isTrue();
      assertThat(jedis.set("local", "mine")).isEqualTo("OK");
      assertThat(jedis.incr("localCounter")).isEqualTo(1L);
    } finally {
      dropUser("reader");
    }
  }

  @Test
  void theQueryLanguageRefusesWritesToAUserWithNoWriteGrant() throws Exception {
    seed();
    createUser("reader", "readonly");
    try {
      final List<String> accepted = new ArrayList<>();
      for (final String command : new String[] { "SET k changed", "SET fresh v", "INCR counter", "DECRBY counter 2",
          "INCRBYFLOAT counter 1.5", "GETDEL k", "MULTI\nSET k changed\nEXEC", "MULTI\nINCR counter\nEXEC" }) {
        final int status = post("reader", "redis", command);
        if (status != 403)
          accepted.add(command + " -> " + status);
      }
      final int sql = post("reader", "sql", "SET GLOBAL k = 'changed'");
      if (sql != 403)
        accepted.add("SET GLOBAL -> " + sql);

      assertThat(accepted).isEmpty();
      assertThat(post("reader", "redis", "GET k")).isEqualTo(200);
      assertUnchanged();
    } finally {
      dropUser("reader");
    }
  }

  @Test
  void aUserWithAWriteGrantWritesOnEverySurface() throws Exception {
    seed();
    createUser("writer", "crud");
    try (final Jedis jedis = new Jedis("localhost", getServerRedisPort())) {
      jedis.auth("writer", PASSWORD);
      final String prefix = getDatabaseName() + ".";
      assertThat(jedis.set(prefix + "k", "wire")).isEqualTo("OK");
      assertThat(jedis.incr(prefix + "counter")).isEqualTo(2L);
      assertThat(jedis.getDel(prefix + "k")).isEqualTo("wire");
      assertThat(post("writer", "redis", "SET k http")).isEqualTo(200);
      assertThat(post("writer", "redis", "MULTI\nINCR counter\nEXEC")).isEqualTo(200);
      assertThat(post("writer", "sql", "SET GLOBAL sqlKey = 'sql'")).isEqualTo(200);
      assertThat(jedis.get(prefix + "k")).isEqualTo("http");
    } finally {
      dropUser("writer");
    }
  }

  @Test
  void aWriteThatDoesNotFitTheShareOfTheHeapIsRefusedWhenItRuns() throws Exception {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    // one string under many names: each name is charged for it, the heap holds it once
    final String large = "a".repeat(1024 * 1024);
    boolean refused = false;
    for (long i = 0; !refused && i <= Runtime.getRuntime().maxMemory() / large.length(); i++)
      try {
        database.setGlobalVariable("v" + i, large);
      } catch (final RuntimeException e) {
        refused = true;
      }
    assertThat(refused).isTrue();

    final String value = "b".repeat(1024 * 1024);
    // the command endpoint runs in a transaction: the refusal has to be the answer of the command, not of the commit
    assertThat(post("root", "redis", "SET oneMore " + value)).isNotEqualTo(200);
    assertThat(database.getGlobalVariable("oneMore")).isNull();
    try (final Jedis jedis = new Jedis("localhost", getServerRedisPort())) {
      jedis.auth("root", DEFAULT_PASSWORD_FOR_TESTS);
      final List<String> accepted = new ArrayList<>();
      refused(accepted, "SET", () -> jedis.set(getDatabaseName() + ".oneMore", value));
      refused(accepted, "HSET", () -> jedis.sendCommand(redis.clients.jedis.Protocol.Command.HSET, getDatabaseName(),
          "{\"id\":\"first\"}", "{\"id\":\"second\",\"v\":\"" + value + "\"}"));
      assertThat(accepted).isEmpty();
    }
    assertThat(database.getGlobalVariable("first")).isNull();
  }

  @Test
  void anIdRepeatedInOneCommandTakesRoomOnce() {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    // Filled up, then one taken off: there is room for one more value, not for two
    final String value = "b".repeat(1024 * 1024);
    boolean refused = false;
    for (long i = 0; !refused && i <= Runtime.getRuntime().maxMemory() / value.length(); i++)
      try {
        database.setGlobalVariable("v" + i, value);
      } catch (final HeapLimitExceededException e) {
        refused = true;
      }
    assertThat(refused).isTrue();
    database.setGlobalVariable("v0", null);

    final String element = "{\"id\":\"same\",\"v\":\"" + value.substring(200) + "\"}";
    try (final Jedis jedis = new Jedis("localhost", getServerRedisPort())) {
      jedis.auth("root", DEFAULT_PASSWORD_FOR_TESTS);
      assertThat(jedis.sendCommand(redis.clients.jedis.Protocol.Command.HSET, getDatabaseName(), element, element)).isEqualTo(2L);
    }
    assertThat(new JSONObject((String) database.getGlobalVariable("same")).getString("v")).hasSize(value.length() - 200);
  }

  private void seed() {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    database.setGlobalVariable("k", "original");
    database.setGlobalVariable("counter", 1L);
    database.setGlobalVariable("fresh", null);
  }

  private void assertUnchanged() {
    final DatabaseInternal database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    assertThat(database.getGlobalVariable("k")).isEqualTo("original");
    assertThat(database.getGlobalVariable("counter")).isEqualTo(1L);
    assertThat(database.getGlobalVariable("fresh")).isNull();
  }

  private static void refused(final List<String> accepted, final String name, final Runnable command) {
    try {
      command.run();
      accepted.add(name);
    } catch (final JedisDataException e) {
      // expected
    }
  }

  private void createUser(final String name, final String group) {
    final ServerSecurity security = getServer(0).getSecurity();
    security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(group))));
  }

  private void dropUser(final String name) {
    getServer(0).getSecurity().dropUser(name);
  }

  private int post(final String user, final String language, final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName()))
        .toURL().openConnection();
    connection.setRequestMethod("POST");
    final String password = "root".equals(user) ? DEFAULT_PASSWORD_FOR_TESTS : PASSWORD;
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    connection.getOutputStream().write(
        new JSONObject().put("language", language).put("command", command).toString().getBytes(StandardCharsets.UTF_8));
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }
}
