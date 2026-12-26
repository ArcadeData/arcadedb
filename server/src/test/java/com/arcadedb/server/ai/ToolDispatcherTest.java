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
package com.arcadedb.server.ai;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that {@link ToolDispatcher} executes the gateway's tool requests
 * locally against a real ArcadeDB server, returning JSON in the shape the LLM
 * expects (matching the contract that the AI gateway previously fetched over HTTP).
 */
class ToolDispatcherTest extends BaseGraphServerTest {

  private ServerSecurityUser rootUser() {
    return getServer(0).getSecurity().authenticate("root", DEFAULT_PASSWORD_FOR_TESTS, null);
  }

  @Test
  void aRowThatDoesNotFitTheHeapBudgetIsRefused() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.getSchema().createDocumentType("Large");
    database.transaction(() -> database.newDocument("Large").set("payload", "x".repeat(3 * 1024 * 1024)).save());

    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / (1024 * 1024) + 4);
    try {
      final JSONObject refused = new JSONObject(dispatcher.execute("query_database", new JSONObject().put("language", "sql")
          .put("command", "SELECT payload FROM Large")));
      assertThat(refused.getString("error")).contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

      final JSONObject answered = new JSONObject(dispatcher.execute("query_database", new JSONObject().put("language", "cypher")
          .put("command", "RETURN [[1, 2], [3]] AS v")));
      assertThat(answered.getJSONArray("result").getJSONObject(0).getJSONArray("v").length()).isEqualTo(2);
      assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    }
  }

  @Test
  void getSchemaReturnsTypesArray() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final String json = dispatcher.execute("get_schema", new JSONObject().put("database", getDatabaseName()));
    final JSONObject result = new JSONObject(json);

    assertThat(result.getString("database", null)).isEqualTo(getDatabaseName());
    final JSONArray types = result.getJSONArray("types");
    assertThat(types.length()).isGreaterThan(0);
  }

  @Test
  void getTypeReturnsEverythingAboutOneType() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final JSONObject result = new JSONObject(dispatcher.execute("get_type", new JSONObject().put("name", VERTEX1_TYPE_NAME)));

    assertThat(result.has("error")).isFalse();
    assertThat(result.getString("name")).isEqualTo(VERTEX1_TYPE_NAME);
    assertThat(result.getString("category")).isEqualTo("vertex");
    assertThat(result.getJSONArray("buckets").length()).isGreaterThan(0);
    assertThat(result.getJSONArray("buckets").getJSONObject(0).getString("name")).isNotEmpty();
    assertThat(result.getLong("rows")).isGreaterThan(0L);
    assertThat(result.has("properties")).isTrue();
  }

  @Test
  void getTypeRefusesAnUnknownTypeAndAMissingName() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final JSONObject unknown = new JSONObject(dispatcher.execute("get_type", new JSONObject().put("name", "NoSuchType")));
    assertThat(unknown.getString("error")).contains("does not exist");
    final JSONObject near = new JSONObject(dispatcher.execute("get_type", new JSONObject().put("name", VERTEX1_TYPE_NAME.toLowerCase())));
    assertThat(near.getString("error")).contains("Did you mean").contains(VERTEX1_TYPE_NAME);
    assertThat(new JSONObject(dispatcher.execute("get_type", new JSONObject())).getString("error")).contains("'name'");
    assertThat(new JSONObject(dispatcher.execute("get_type", new JSONObject().put("name", VERTEX1_TYPE_NAME).put("database", "nope")))
        .getString("error")).contains("does not exist");
  }

  @Test
  void theSchemaSummaryListsTheTypesOfTheDatabaseAndIsReusedBriefly() {
    final ServerSecurityUser root = rootUser();
    AiSchemaDigest.clearCache();

    final String first = AiSchemaDigest.forUser(getServer(0), root, getDatabaseName());
    assertThat(first).startsWith("Database " + getDatabaseName() + ": ").contains("vertex " + VERTEX1_TYPE_NAME + " ~");
    assertThat(first.length()).isLessThanOrEqualTo(AiSchemaDigest.MAX_CHARS);

    // A type created now is not in the summary until the cache expires (nothing invalidates it, by design) ...
    getServer(0).getDatabaseForOperator(getDatabaseName()).getSchema().createDocumentType("AddedLater");
    assertThat(AiSchemaDigest.forUser(getServer(0), root, getDatabaseName())).isEqualTo(first).doesNotContain("AddedLater");
    // ... and is, once it does
    final long saved = AiSchemaDigest.cacheTtlMs;
    AiSchemaDigest.cacheTtlMs = 0L;
    try {
      assertThat(AiSchemaDigest.forUser(getServer(0), root, getDatabaseName())).contains("doc AddedLater ~0 rows");
    } finally {
      AiSchemaDigest.cacheTtlMs = saved;
      AiSchemaDigest.clearCache();
    }
  }

  @Test
  void theSchemaSummaryRefusesAnUnknownDatabase() {
    final ServerSecurityUser root = rootUser();

    org.assertj.core.api.Assertions.assertThatThrownBy(() -> AiSchemaDigest.forUser(getServer(0), root, "NoSuchDatabase"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not exist");
  }

  @Test
  void queryDatabaseReturnsRecords() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final String json = dispatcher.execute("query_database", new JSONObject()
        .put("language", "sql")
        .put("command", "SELECT FROM " + VERTEX1_TYPE_NAME));
    final JSONObject result = new JSONObject(json);

    assertThat(result.has("error")).isFalse();
    assertThat(result.getString("user", null)).isEqualTo("root");
    assertThat(result.getJSONArray("result").length()).isGreaterThan(0);
  }

  @Test
  void queryDatabaseRejectsWritesAsError() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final String json = dispatcher.execute("query_database", new JSONObject()
        .put("language", "sql")
        .put("command", "INSERT INTO " + VERTEX1_TYPE_NAME + " SET id = 99"));
    final JSONObject result = new JSONObject(json);

    // INSERT is not idempotent so database.query() must reject it. The dispatcher
    // wraps that as an error so the LLM can recover by returning a code block.
    assertThat(result.has("error")).isTrue();
  }

  @Test
  void queryDatabaseMissingCommandReturnsError() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final String json = dispatcher.execute("query_database", new JSONObject().put("language", "sql"));
    final JSONObject result = new JSONObject(json);

    assertThat(result.has("error")).isTrue();
    assertThat(result.getString("error", "")).contains("command");
  }

  @Test
  void unknownToolReturnsError() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final String json = dispatcher.execute("delete_universe", new JSONObject());
    final JSONObject result = new JSONObject(json);

    assertThat(result.getString("error", "")).contains("Unknown tool");
  }

  @Test
  void serverInfoReportsVersionAndDatabases() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final String json = dispatcher.execute("get_server_info", new JSONObject());
    final JSONObject result = new JSONObject(json);

    assertThat(result.has("error")).isFalse();
    assertThat(result.getString("version", null)).isNotBlank();
    assertThat(result.getJSONArray("databases").length()).isGreaterThan(0);
  }

  /**
   * Issue #8721: a tool that throws instead of returning {@code {"error":...}} must still give the relay a result to hand back
   * to the model, or the gateway's model loop waits on that tool call until its own timeout.
   */
  @Test
  void executeSafelyTurnsAThrownExceptionIntoAnErrorResult() {
    final JSONObject result = new JSONObject(throwing(new IllegalStateException("tool exploded"))
        .executeSafely("get_schema", new JSONObject()));

    assertThat(result.getString("error", "")).contains("get_schema").contains("tool exploded");
  }

  /** {@link ToolDispatcher#execute} catches every Exception already: an Error is what reaches the relay. */
  @Test
  void executeSafelyTurnsAThrownErrorIntoAnErrorResult() {
    final JSONObject result = new JSONObject(throwing(new StackOverflowError()).executeSafely("query_database", new JSONObject()));

    assertThat(result.getString("error", "")).contains("query_database").contains("StackOverflowError");
  }

  @Test
  void executeSafelyDoesNotSwallowOutOfMemory() {
    final ToolDispatcher dispatcher = throwing(new OutOfMemoryError("test"));

    assertThatThrownBy(() -> dispatcher.executeSafely("get_schema", new JSONObject())).isInstanceOf(OutOfMemoryError.class);
    assertThatThrownBy(() -> throwing(new InternalError("test")).executeSafely("get_schema", new JSONObject()))
        .isInstanceOf(InternalError.class);
  }

  @Test
  void executeSafelyAnswersANullResultWithAnErrorResult() {
    final ToolDispatcher dispatcher = new ToolDispatcher(null, null, "db") {
      @Override
      public String execute(final String toolName, final JSONObject args) {
        return null;
      }
    };

    assertThat(new JSONObject(dispatcher.executeSafely("get_schema", new JSONObject())).getString("error", "")).contains("no result");
  }

  @Test
  void executeSafelyAnswersUnusableArgumentsWithAnErrorResultWithoutRunningTheTool() {
    final ToolDispatcher dispatcher = throwing(new AssertionError("must not run"));

    assertThat(new JSONObject(dispatcher.executeSafely("get_schema", null)).getString("error", "")).contains("not a JSON object");
  }

  @Test
  void executeSafelyReturnsTheResultOfATool() {
    final ToolDispatcher dispatcher = new ToolDispatcher(getServer(0), rootUser(), getDatabaseName());

    final JSONObject result = new JSONObject(dispatcher.executeSafely("get_server_info", new JSONObject()));

    assertThat(result.has("error")).isFalse();
    assertThat(result.getString("version", null)).isNotBlank();
  }

  @Test
  void argumentsAcceptAnObjectOrAStringHoldingOne() {
    final JSONObject args = new JSONObject().put("database", "db");

    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", args)).getString("database")).isEqualTo("db");
    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", args.toString())).getString("database")).isEqualTo("db");
    assertThat(ToolDispatcher.arguments(new JSONObject()).isEmpty()).isTrue();
    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", "  ")).isEmpty()).isTrue();
  }

  @Test
  void argumentsThatAreNotAJsonObjectAreNull() {
    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", new JSONArray().put(1)))).isNull();
    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", "not json at all"))).isNull();
    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", "[1,2]"))).isNull();
    assertThat(ToolDispatcher.arguments(new JSONObject().put("arguments", 42))).isNull();
  }

  private static ToolDispatcher throwing(final Throwable failure) {
    return new ToolDispatcher(null, null, "db") {
      @Override
      public String execute(final String toolName, final JSONObject args) {
        if (failure instanceof RuntimeException e)
          throw e;
        throw (Error) failure;
      }
    };
  }
}
