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

import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14112: a Redis refusal that is the CALLER's mistake answered the HTTP surface with a
 * 500 "Internal error", where the RESP wire of the same server answers the Redis error reply.
 * <p>
 * The {@code redis} query language raises {@link RedisException} for the refusals the caller causes ("value is not an
 * integer or out of range", "value is not a valid float", "increment or decrement would overflow"). The HTTP error
 * ladder has no arm for that exception, so the request fell through to its last resort: a 500, logged SEVERE with a
 * stack trace, for a typo in the caller's command. The wire answers the same command with
 * {@code -ERR value is not an integer or out of range}, and the other query languages of the same endpoints answer
 * their own caller mistakes with a 400.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class Issue14112RedisHttpClientErrorTest extends BaseRedisServerTest {

  @Test
  void aNonNumericIncrementOverHttpAnswersAClientError() throws Exception {
    // the key the counter commands read: a number, so the refusal is about the ARGUMENT and not about the key
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112counter 10").close();

    final HttpAnswer answer = httpCommand("INCRBY issue14112counter abc");

    assertThat(answer.status).as("the refusal of a caller mistake must not be a server fault").isEqualTo(400);
    assertThat(answer.body).contains("value is not an integer or out of range");
    // the text of the Redis error reply, the same one the wire sends
    assertThat(answer.body).doesNotContain("Internal error");

    // the same answer the other refusals of this language give (a wrong argument count, a command that does not exist)
    final JSONObject json = new JSONObject(answer.body);
    assertThat(json.getString("error")).isEqualTo("Cannot execute command");
    assertThat(json.getString("exception")).isEqualTo(CommandParsingException.class.getName());
  }

  @Test
  void aNonNumericDecrementOverHttpAnswersAClientError() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112decrement 10").close();

    final HttpAnswer answer = httpCommand("DECRBY issue14112decrement abc");

    assertThat(answer.status).isEqualTo(400);
    assertThat(answer.body).contains("value is not an integer or out of range");
  }

  @Test
  void anIncrementOfAValueThatIsNotANumberOverHttpAnswersAClientError() throws Exception {
    // here the argument is fine and the KEY holds text: the other half of the refusals the issue lists
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112text abc").close();

    final HttpAnswer answer = httpCommand("INCR issue14112text");

    assertThat(answer.status).isEqualTo(400);
    assertThat(answer.body).contains("value is not an integer or out of range");
  }

  @Test
  void anOverflowingIncrementOverHttpAnswersAClientError() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112overflow " + Long.MAX_VALUE).close();

    final HttpAnswer answer = httpCommand("INCRBY issue14112overflow 1");

    assertThat(answer.status).isEqualTo(400);
    assertThat(answer.body).contains("increment or decrement would overflow");
    assertThat(database.command("redis", "GET issue14112overflow").next().<Object>getProperty("value"))
        .isEqualTo(String.valueOf(Long.MAX_VALUE));
  }

  @Test
  void aRefusalInsideATransactionBlockOverHttpAnswersAClientError() throws Exception {
    // the batch takes another path through the engine (MULTI ... EXEC runs in one transaction): the same refusal, the same answer
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112block 10").close();

    final HttpAnswer answer = httpCommand("MULTI\nINCRBY issue14112block abc\nEXEC");

    assertThat(answer.status).isEqualTo(400);
    assertThat(answer.body).contains("value is not an integer or out of range");
    assertThat(database.command("redis", "GET issue14112block").next().<Object>getProperty("value")).isEqualTo("10");
  }

  @Test
  void aFractionalIncrementOverHttpAnswersAClientError() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112fraction 10").close();

    final HttpAnswer answer = httpCommand("INCRBY issue14112fraction 1.5");

    assertThat(answer.status).isEqualTo(400);
    assertThat(answer.body).contains("value is not an integer or out of range");
  }

  @Test
  void aNonNumericFloatIncrementOverHttpAnswersAClientError() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112float 10").close();

    final HttpAnswer answer = httpCommand("INCRBYFLOAT issue14112float abc");

    assertThat(answer.status).isEqualTo(400);
    assertThat(answer.body).contains("value is not a valid float");
  }

  @Test
  void theRefusedCommandLeavesTheValueUnchanged() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112unchanged 10").close();

    httpCommand("INCRBY issue14112unchanged abc");

    assertThat(database.command("redis", "GET issue14112unchanged").next().<Object>getProperty("value")).isEqualTo("10");
  }

  @Test
  void theEmbeddedEngineAnswersTheSameRefusalWithTheSameText() {
    // the same refusal, reached without HTTP: the text a client reads must be the same one the wire sends
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("redis", "SET issue14112embedded 10").close();

    // and the type is the one this engine answers every refusal of a caller's mistake with, the Redis refusal kept as its cause
    assertThatThrownBy(() -> database.command("redis", "INCRBY issue14112embedded abc"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("value is not an integer or out of range")
        .hasCauseInstanceOf(RedisException.class);
  }

  @Test
  void anIndexUnderDDLOverHttpIsARetryableRefusalNotAClientError() throws Exception {
    // the one refusal of this module that is NOT the caller's mistake: the command is right and the index cannot answer at this
    // moment (RedisIndexKeys.lookup, issue #9811). The wire answers it -TRYAGAIN; a 400 would tell the client never to send it again
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Issue14112Key BUCKETS 2");
    database.command("sql", "CREATE PROPERTY Issue14112Key.k LONG");
    database.command("sql", "CREATE INDEX ON Issue14112Key (k) UNIQUE");
    database.transaction(() -> database.newDocument("Issue14112Key").set("k", 7L).save());

    assertThat(httpCommand("HGET Issue14112Key[k] 7").status).isEqualTo(200);

    // the state a concurrent drop leaves for a moment: the index still valid, its sub-indexes gone
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Issue14112Key[k]");
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    for (final IndexInternal subIndex : subIndexes)
      index.removeIndexOnBucket(subIndex);
    try {
      final HttpAnswer answer = httpCommand("HGET Issue14112Key[k] 7");

      assertThat(answer.status).as("a transient condition of the server is retryable, not a mistake of the caller").isEqualTo(503);
      assertThat(answer.body).contains("Retry the command");
      assertThat(new JSONObject(answer.body).getString("exception")).isEqualTo(NeedRetryException.class.getName());

      // the embedded caller reads the type the transaction wrappers retry on, the Redis refusal kept as its cause
      assertThatThrownBy(() -> database.query("redis", "HGET Issue14112Key[k] 7"))
          .isInstanceOf(NeedRetryException.class)
          .hasMessageContaining("Retry the command")
          .hasCauseInstanceOf(RedisException.class);
    } finally {
      for (final IndexInternal subIndex : subIndexes)
        index.addIndexOnBucket(subIndex);
    }

    final HttpAnswer after = httpCommand("HGET Issue14112Key[k] 7");
    assertThat(after.status).isEqualTo(200);
    assertThat(after.body).contains(":7");
  }

  private HttpAnswer httpCommand(final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(
        "http://127.0.0.1:" + getServer(0).getHttpServer().getPort() + "/api/v1/command/" + getDatabaseName()).openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);

    final JSONObject request = new JSONObject();
    request.put("language", "redis");
    request.put("command", command);
    try (final OutputStream os = connection.getOutputStream()) {
      os.write(request.toString().getBytes(StandardCharsets.UTF_8));
    }

    final int status = connection.getResponseCode();
    final String body = new String(
        (status >= 400 ? connection.getErrorStream() : connection.getInputStream()).readAllBytes(), StandardCharsets.UTF_8);
    connection.disconnect();
    return new HttpAnswer(status, body);
  }

  private record HttpAnswer(int status, String body) {
  }
}
