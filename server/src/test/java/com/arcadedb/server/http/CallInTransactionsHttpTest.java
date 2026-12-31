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
package com.arcadedb.server.http;

import com.arcadedb.database.Database;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.exception.ImplicitTransactionRequiredException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.arcadedb.server.http.HttpSessionManager.ARCADEDB_SESSION_ID;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Cypher CALL { ... } IN TRANSACTIONS sent over HTTP: where its batches may run, and that a retried request does not apply them
 * twice.
 */
class CallInTransactionsHttpTest extends BaseGraphServerTest {
  // Regression: #11588
  // Issue #11588 over HTTP: CALL { ... } IN TRANSACTIONS keeps running in batches in the transaction the command handler
  // opens around a session-less request, an implicit transaction, and is refused inside the transaction a client opened with
  // /begin, whose rollback could not undo the batches.
  @Nested
  class ImplicitAndSessionTransactions {
    private static final String STATEMENT = "UNWIND range(1, 25) AS i CALL { WITH i CREATE (:%s {i: i}) } IN TRANSACTIONS OF 10 ROWS";

    @Test
    void runsInBatchesInTheAutoCommitTransactionOfTheCommandHandler() throws Exception {
      testEachServer(serverIndex -> {
        final String label = "AutoCommit11588_" + serverIndex;
        final HttpURLConnection connection = post(serverIndex, "command", null, cypher(STATEMENT.formatted(label)));
        try {
          final int status = connection.getResponseCode();
          assertThat(status).as(status == 200 ? "" : readError(connection)).isEqualTo(200);
        } finally {
          connection.disconnect();
        }
        assertThat(count(serverIndex, label)).isEqualTo(25);
      });
    }

    /**
     * Issue #13172: a label written before the CALL replaces the node by a record the batch's own transaction could not see while
     * the auto-commit transaction of the command handler held it uncommitted. That transaction is committed before the batch.
     */
    @Test
    void batchSeesTheLabelWrittenBeforeTheCallInTheAutoCommitTransaction() throws Exception {
      testEachServer(serverIndex -> {
        final String label = "Probe13172_" + serverIndex;
        getServerDatabase(serverIndex, "graph").transaction(() -> getServerDatabase(serverIndex, "graph").command("opencypher",
            "CREATE (:" + label + " {id: 1})-[:R13172]->(:" + label + " {id: 2})"));

        final HttpURLConnection connection = post(serverIndex, "command", null, cypher(("MATCH (a:%1$s)-[:R13172]->(b:%1$s) "
            + "FOREACH (n IN [b] | SET n:TmpReview13172) FOREACH (n IN [b] | REMOVE n:TmpReview13172) "
            + "CALL (b) { FOREACH (n IN [b] | SET n:TmpReview13172) FOREACH (n IN [b] | REMOVE n:TmpReview13172) RETURN 1 AS k } "
            + "IN TRANSACTIONS OF 10 ROWS RETURN a.id AS a, b.id AS b, k").formatted(label)));
        try {
          final int status = connection.getResponseCode();
          assertThat(status).as(status == 200 ? "" : readError(connection)).isEqualTo(200);
          final JSONObject row = new JSONObject(readResponse(connection)).getJSONArray("result").getJSONObject(0);
          assertThat(row.getInt("a")).isEqualTo(1);
          assertThat(row.getInt("b")).isEqualTo(2);
          assertThat(row.getInt("k")).isEqualTo(1);
        } finally {
          connection.disconnect();
        }
        assertThat(count(serverIndex, label)).isEqualTo(2);
      });
    }

    @Test
    void refusedInTheTransactionTheClientBegan() throws Exception {
      testEachServer(serverIndex -> {
        final String label = "Session11588_" + serverIndex;
        final String sessionId;
        HttpURLConnection connection = post(serverIndex, "begin", null, null);
        try {
          assertThat(connection.getResponseCode()).isEqualTo(204);
          sessionId = connection.getHeaderField(ARCADEDB_SESSION_ID).trim();
        } finally {
          connection.disconnect();
        }

        connection = post(serverIndex, "command", sessionId, cypher(STATEMENT.formatted(label)));
        try {
          // the client's transaction state is the cause: 409 Conflict, not the 500 of a server fault (issue #12161)
          assertThat(connection.getResponseCode()).isEqualTo(409);
          final String error = readError(connection);
          assertThat(error).contains("can only be executed in an implicit transaction");
          assertThat(error).contains(ImplicitTransactionRequiredException.class.getName());
        } finally {
          connection.disconnect();
        }

        connection = post(serverIndex, "rollback", sessionId, null);
        try {
          assertThat(connection.getResponseCode()).isEqualTo(204);
        } finally {
          connection.disconnect();
        }
        assertThat(count(serverIndex, label)).isZero();
      });
    }

    private static JSONObject cypher(final String command) {
      final JSONObject payload = new JSONObject();
      payload.put("language", "opencypher");
      payload.put("command", command);
      return payload;
    }

    private long count(final int serverIndex, final String label) {
      return getServerDatabase(serverIndex, "graph").query("opencypher", "MATCH (x:" + label + ") RETURN count(x) AS c").next()
          .<Number>getProperty("c").longValue();
    }

    private HttpURLConnection post(final int serverIndex, final String endpoint, final String sessionId, final JSONObject payload)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(
          getServerHttpUrl(serverIndex, "/api/v1/" + endpoint + "/graph")).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      if (sessionId != null)
        connection.setRequestProperty(ARCADEDB_SESSION_ID, sessionId);
      if (payload != null)
        formatPayload(connection, payload);
      connection.connect();
      return connection;
    }
  }

  // Regression: #13223
  // Issue #13223 over HTTP: the command handler runs a session-less request in an auto-commit transaction and replays it on a
  // conflict, up to the payload's {@code retries}. The batches of a {@code CALL { ... } IN TRANSACTIONS} are durable once they
  // commit, so a conflict on the final commit of the request replayed them: every batch was applied twice. The request now fails
  // with the conflict, and the batches it committed stand once.
  @Nested
  class ConflictOnTheFinalCommit {
    @Test
    void aConflictAfterTheBatchesCommittedDoesNotReplayTheRequest() throws Exception {
      testEachServer(serverIndex -> {
        final String batchType = "Batch13223_" + serverIndex;
        final String keyType = "Key13223_" + serverIndex;
        final Database database = getServerDatabase(serverIndex, "graph");
        database.command("sql", "CREATE VERTEX TYPE " + batchType);
        database.command("sql", "CREATE VERTEX TYPE " + keyType);
        database.command("sql", "CREATE PROPERTY " + keyType + ".k INTEGER");
        database.command("sql", "CREATE INDEX ON " + keyType + " (k) UNIQUE");

        // While the first batch runs, another client commits the key the statement creates after the CALL: the request's own
        // commit then fails with a retryable duplicated key, which the handler used to answer by running the whole request again
        final AtomicReference<Throwable> concurrentFailure = new AtomicReference<>();
        final AtomicInteger created = new AtomicInteger();
        final AfterRecordCreateListener concurrentInsert = record -> {
          if (record instanceof Vertex vertex && vertex.getTypeName().equals(batchType) && created.incrementAndGet() == 1) {
            final Thread other = new Thread(() -> {
              try {
                database.transaction(() -> database.newVertex(keyType).set("k", 1).save());
              } catch (final Throwable e) {
                concurrentFailure.set(e);
              }
            });
            other.start();
            try {
              other.join(30_000);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };

        database.getEvents().registerListener(concurrentInsert);
        try {
          final JSONObject payload = new JSONObject();
          payload.put("language", "opencypher");
          payload.put("command", ("UNWIND range(1, 3) AS i CALL (i) { CREATE (:%s {i: i}) } IN TRANSACTIONS OF 1 ROW "
              + "WITH count(*) AS n CREATE (:%s {k: 1})").formatted(batchType, keyType));
          payload.put("retries", 3);

          final HttpURLConnection connection = post(serverIndex, payload);
          try {
            assertThat(connection.getResponseCode()).isNotEqualTo(200);
            assertThat(readError(connection)).contains("DuplicatedKeyException");
          } finally {
            connection.disconnect();
          }
        } finally {
          database.getEvents().unregisterListener(concurrentInsert);
        }

        assertThat(concurrentFailure.get()).isNull();
        // one attempt: a replay would have created the batches again
        assertThat(created.get()).isEqualTo(3);
        assertThat(count(database, batchType)).isEqualTo(3L);
        assertThat(count(database, keyType)).isEqualTo(1L);
      });
    }

    private static long count(final Database database, final String type) {
      return database.query("opencypher", "MATCH (x:" + type + ") RETURN count(x) AS c").next().<Number>getProperty("c").longValue();
    }

    private HttpURLConnection post(final int serverIndex, final JSONObject payload) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/command/graph"))
          .openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, payload);
      connection.connect();
      return connection;
    }
  }
}
