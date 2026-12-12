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
package com.arcadedb.server.http.handler;

import com.arcadedb.database.Database;
import com.arcadedb.database.Record;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.schema.trigger.TriggerExecutionException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14980: a caller mistake raised inside a trigger body answered HTTP 500 "Internal error", while the same statement run
 * directly answers 400, and so did the JavaScript {@code throw new Error(...)} the trigger documentation recommends to refuse a
 * write. A failure of the body answers what the failure is, and a real server fault inside a trigger still answers 500.
 */
class Issue14980TriggerErrorStatusTest extends BaseGraphServerTest {

  /** A trigger whose Java code is broken: the server's fault, not the caller's. */
  public static class BrokenJavaTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      throw new NullPointerException("broken trigger code");
    }
  }

  @BeforeEach
  void createTypes() {
    final Database database = getServerDatabase(0, getDatabaseName());
    if (!database.getSchema().existsType("Issue14980D"))
      database.command("sql", "CREATE DOCUMENT TYPE Issue14980D");
    if (!database.getSchema().existsType("Issue14980U")) {
      database.command("sql", "CREATE DOCUMENT TYPE Issue14980U");
      database.command("sql", "CREATE PROPERTY Issue14980U.k INTEGER");
    }
  }

  @AfterEach
  void dropTriggers() {
    final Database database = getServerDatabase(0, getDatabaseName());
    for (final String trigger : new String[] { "issue14980", "issue14980u" })
      if (database.getSchema().existsTrigger(trigger))
        database.command("sql", "DROP TRIGGER " + trigger);
  }

  @Test
  void anSqlBodyOnAMissingTypeIs400LikeTheStatementRunDirectly() throws Exception {
    assertThat(command("SELECT FROM Issue14980NoSuchType", 400).getString("exception", "")).isEqualTo(
        SchemaException.class.getName());

    trigger("SQL 'SELECT FROM Issue14980NoSuchType'");
    final JSONObject answer = command("INSERT INTO Issue14980D SET a = 1", 400);
    assertThat(answer.getString("exception", "")).isEqualTo(SchemaException.class.getName());
    assertThat(getServerDatabase(0, getDatabaseName()).countType("Issue14980D", false)).isZero();
  }

  @Test
  void anSqlBodyWithAValueThatDoesNotConvertIs400() throws Exception {
    command("INSERT INTO Issue14980U SET k = 'notint'", 400);

    trigger("SQL 'INSERT INTO Issue14980U SET k = \"notint\"'");
    final JSONObject answer = command("INSERT INTO Issue14980D SET a = 1", 400);
    assertThat(answer.getString("exception", "")).isEqualTo(IllegalArgumentException.class.getName());
  }

  @Test
  void aJavaScriptThrowRefusingTheWriteIs400WithItsMessage() throws Exception {
    trigger("JAVASCRIPT 'if (record.get(\"age\") < 18) throw new Error(\"User must be at least 18 years old\")'");
    final JSONObject answer = command("INSERT INTO Issue14980D SET age = 10", 400);
    assertThat(answer.getString("exception", "")).isEqualTo(ValidationException.class.getName());
    assertThat(answer.getString("detail", "")).contains("User must be at least 18 years old");
    assertThat(getServerDatabase(0, getDatabaseName()).countType("Issue14980D", false)).isZero();

    command("INSERT INTO Issue14980D SET age = 20", 200);
  }

  @Test
  void aStatementAJavaScriptBodyRunsOnAMissingTypeIs400() throws Exception {
    trigger("JAVASCRIPT 'database.command(\"sql\", \"SELECT FROM Issue14980NoSuchType\")'");
    final JSONObject answer = command("INSERT INTO Issue14980D SET a = 1", 400);
    assertThat(answer.getString("exception", "")).isEqualTo(SchemaException.class.getName());
  }

  @Test
  void aRefusalOfANestedTriggerIs400() throws Exception {
    command("CREATE TRIGGER issue14980u BEFORE CREATE ON TYPE Issue14980U EXECUTE JAVASCRIPT 'throw new Error(\"nested refusal\")'",
        200);
    trigger("SQL 'INSERT INTO Issue14980U SET k = 1'");
    final JSONObject answer = command("INSERT INTO Issue14980D SET a = 1", 400);
    assertThat(answer.getString("detail", "")).contains("nested refusal");
  }

  /** The refusal sits under the outer trigger, the statement of its body, and the inner trigger: every one is looked through. */
  @Test
  void aRefusalOfATriggerNestedTwoLevelsDownIs400() throws Exception {
    command("CREATE DOCUMENT TYPE Issue14980M", 200);
    try {
      command("CREATE TRIGGER issue14980u BEFORE CREATE ON TYPE Issue14980U EXECUTE JAVASCRIPT 'throw new Error(\"deep refusal\")'",
          200);
      command("CREATE TRIGGER issue14980m BEFORE CREATE ON TYPE Issue14980M EXECUTE SQL 'INSERT INTO Issue14980U SET k = 1'", 200);
      trigger("JAVASCRIPT 'database.command(\"sql\", \"INSERT INTO Issue14980M SET a = 1\")'");
      final JSONObject answer = command("INSERT INTO Issue14980D SET a = 1", 400);
      assertThat(answer.getString("exception", "")).isEqualTo(ValidationException.class.getName());
      assertThat(answer.getString("detail", "")).contains("deep refusal");
    } finally {
      command("DROP TRIGGER IF EXISTS issue14980m", 200);
      command("DROP TYPE Issue14980M IF EXISTS", 200);
    }
  }

  @Test
  void aServerFaultInsideATriggerIsStill500() throws Exception {
    trigger("JAVA '" + BrokenJavaTrigger.class.getName() + "'");
    final JSONObject answer = command("INSERT INTO Issue14980D SET a = 1", 500);
    assertThat(answer.getString("exception", "")).isEqualTo(TriggerExecutionException.class.getName());
  }

  private void trigger(final String body) throws Exception {
    command("CREATE TRIGGER issue14980 BEFORE CREATE ON TYPE Issue14980D EXECUTE " + body, 200);
  }

  private JSONObject command(final String sql, final int status) throws Exception {
    final JSONObject payload = new JSONObject().put("language", "sql").put("command", sql);
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    formatPayload(connection, payload);
    connection.connect();
    try {
      final int code = connection.getResponseCode();
      final String body;
      try (final InputStream in = code >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
        body = FileUtils.readStreamAsString(in, "UTF-8");
      }
      assertThat(code).as(sql + " -> " + body).isEqualTo(status);
      return new JSONObject(body);
    } finally {
      connection.disconnect();
    }
  }
}
