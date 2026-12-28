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

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.async.AsyncResultsetCallback;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.database.async.DatabaseAsyncTask;
import com.arcadedb.database.async.ErrorCallback;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a user hands to the async executor of a database, the operations and their callbacks, runs with the permissions of that user on
 * the worker, and the worker keeps nothing of the user for the work of others.
 */
class AsyncSubmitterServerTest extends BaseGraphServerTest {
  private static final String USER     = "async-submitter";
  private static final String GROUP    = "asyncSubmitters";
  private static final String PASSWORD = "asyncsubmitter17";
  private static final String NOBODY   = "nobody";

  private final Map<String, String> ranAs = new ConcurrentHashMap<>();

  private DatabaseInternal database;
  private ServerSecurity   security;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createTypesAndUser() {
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    database.command("sql", "CREATE DOCUMENT TYPE Doc").close();
    database.command("sql", "CREATE DOCUMENT TYPE Denied").close();
    database.command("sql", "CREATE VERTEX TYPE Node").close();
    database.command("sql", "CREATE VERTEX TYPE DeniedNode").close();
    database.command("sql", "CREATE EDGE TYPE Link").close();
    database.command("sql", "CREATE EDGE TYPE WriteOnlyLink").close();
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP,
        new JSONObject().put("access", new JSONArray()).put("types",
            new JSONObject().put("*", access("createRecord", "readRecord", "updateRecord", "deleteRecord")).put("Denied", access())
                .put("DeniedNode", access("readRecord")).put("WriteOnlyLink", access("createRecord"))));
    security.saveGroups();
    security.updateSchema(database);
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
  }

  @AfterEach
  void dropUser() {
    database.async().onOk(null);
    database.async().onError((ErrorCallback) null);
    bind(false);
    if (security.existsUser(USER))
      security.dropUser(USER);
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).remove(GROUP);
    security.saveGroups();
  }

  @Test
  void theCallbacksOfRecordOperationsRunAsTheSubmitter() {
    final MutableDocument[] doc = new MutableDocument[1];
    final MutableVertex[] nodes = new MutableVertex[8];
    database.transaction(() -> {
      doc[0] = database.newDocument("Doc").set("a", 1);
      doc[0].save();
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("Node").save();
    });

    bind(true);
    database.async().createRecord(database.newDocument("Doc"), r -> note("create"));
    database.async().createRecord(database.newDocument("Doc"), database.getSchema().getType("Doc").getBuckets(false).getFirst().getName(),
        r -> note("createInBucket"));
    database.async().updateRecord(doc[0].set("a", 2), r -> note("update"));
    // every pair of workers, so the edges whose two sides are written by different workers are among them
    for (int i = 0; i < nodes.length; i++) {
      final int edge = i;
      database.async().newEdge(nodes[0], "Link", nodes[i].getIdentity(), false, (e, from, to) -> note("edge" + edge));
    }
    database.async().scanType("Node", true, r -> {
      note("scan");
      return true;
    });
    database.async().waitCompletion();
    database.async().deleteRecord(doc[0], r -> note("delete"));
    database.async().waitCompletion();

    assertThat(ranAs).hasSize(5 + nodes.length).containsKeys("create", "createInBucket", "update", "scan", "delete", "edge7");
    assertThat(ranAs.values()).containsOnly(USER);
  }

  @Test
  void anOperationTheSubmitterMayNotDoIsRefusedOnTheWorker() {
    bind(true);
    database.async().createRecord(database.newDocument("Denied"), r -> note("ok"), e -> note("error"));
    database.async().createRecord(database.newDocument("Doc"), r -> {
      note("created");
      assertThatThrownBy(() -> database.command("sql", "CREATE DOCUMENT TYPE Extra")).isInstanceOf(SecurityException.class);
      note("refused");
    });
    database.async().waitCompletion();
    bind(false);

    assertThat(ranAs).containsOnlyKeys("error", "created", "refused");
    assertThat(ranAs.values()).containsOnly(USER);
    assertThat(database.countType("Denied", true)).isZero();
    assertThat(database.getSchema().existsType("Extra")).isFalse();
  }

  /** The vertex an edge ends at may be written by another worker than the one that stored the edge, after its commit. */
  @Test
  void anEdgeToAVertexTheSubmitterMayNotWriteIsNotCreated() {
    final MutableVertex[] nodes = newNodes("Node");
    final MutableVertex[] denied = newNodes("DeniedNode");

    bind(true);
    for (final MutableVertex to : denied) {
      database.async().newEdge(nodes[0], "Link", to.getIdentity(), false, (e, from, t) -> note("denied"));
      // a batch of its own for each: an edge refused before its commit takes the batch with it
      database.async().waitCompletion();
    }
    bind(false);

    assertThat(ranAs).isEmpty();
    assertThat(database.countType("Link", true)).isZero();
    assertThat(nodes[0].getIdentity().asVertex().countEdges(Vertex.DIRECTION.OUT, "Link")).isZero();
    for (final MutableVertex to : denied)
      assertThat(to.getIdentity().asVertex().countEdges(Vertex.DIRECTION.IN, "Link")).isZero();
  }

  /** Whether the edge is still there is asked by the engine, not by the submitter. */
  @Test
  void anEdgeOfATypeTheSubmitterMayOnlyCreateIsInBothVertices() {
    final MutableVertex[] nodes = newNodes("Node");

    bind(true);
    for (final MutableVertex to : nodes)
      database.async().newEdge(nodes[0], "WriteOnlyLink", to.getIdentity(), false, (e, from, t) -> note("edge" + to.getIdentity()));
    database.async().waitCompletion();
    bind(false);

    assertThat(ranAs).hasSize(nodes.length);
    assertThat(ranAs.values()).containsOnly(USER);
    for (final MutableVertex to : nodes)
      assertThat(to.getIdentity().asVertex().countEdges(Vertex.DIRECTION.IN, "WriteOnlyLink")).isEqualTo(1);
  }

  /** As many as it takes to have them on several workers. */
  private MutableVertex[] newNodes(final String type) {
    final MutableVertex[] nodes = new MutableVertex[8];
    database.transaction(() -> {
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex(type).save();
    });
    return nodes;
  }

  @Test
  void whatACallbackSchedulesRunsAsTheSubmitterToo() {
    bind(true);
    database.async().createRecord(database.newDocument("Doc"),
        r -> database.async().createRecord(database.newDocument("Doc"), r2 -> note("cascade")));
    database.async().waitCompletion();
    assertThat(ranAs).containsExactlyEntriesOf(Map.of("cascade", USER));
  }

  @Test
  void theWorkerKeepsNothingOfTheSubmitter() {
    database.async().setParallelLevel(1);
    bind(true);
    database.async().createRecord(database.newDocument("Doc"), r -> note("user"));
    bind(false);
    database.async().createRecord(database.newDocument("Denied"), r -> note("nobody"));
    database.async().waitCompletion();
    assertThat(ranAs).containsOnly(Map.entry("user", USER), Map.entry("nobody", NOBODY));
  }

  @Test
  void theCallbacksOfTheExecutorRunAsWhoRegisteredThem() {
    bind(true);
    database.async().onOk(() -> note("ok"));
    database.async().onError(e -> note("error"));
    bind(false);
    database.async().createRecord(database.newDocument("Doc"), null);
    database.async().transaction(() -> {
      throw new IllegalStateException("expected");
    }, 0);
    database.async().waitCompletion();
    assertThat(ranAs).containsOnly(Map.entry("ok", USER), Map.entry("error", USER));

    ranAs.clear();
    database.async().onOk(() -> note("ok"));
    bind(true);
    database.async().createRecord(database.newDocument("Doc"), null);
    database.async().waitCompletion();
    assertThat(ranAs).containsOnly(Map.entry("ok", NOBODY));
  }

  @Test
  void theErrorOfASchemaCommandIsReportedAsTheSubmitter() {
    bind(true);
    database.async().command("sql", "CREATE DOCUMENT TYPE Extra", new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
        note("complete");
      }

      @Override
      public void onError(final Exception exception) {
        note("error");
      }
    });
    database.async().waitCompletion();
    assertThat(ranAs).containsOnly(Map.entry("error", USER));
  }

  @Test
  void everyMethodOfATaskOfTheSubmitterRunsAsTheSubmitter() {
    bind(true);
    ((DatabaseAsyncExecutorImpl) database.async()).scheduleTask(0, new DatabaseAsyncTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal db) {
        note("execute");
      }

      @Override
      public boolean requiresActiveTx() {
        note("requiresActiveTx");
        return true;
      }

      @Override
      public boolean writesToSharedBatch() {
        note("writesToSharedBatch");
        return false;
      }

      @Override
      public void completed() {
        note("completed");
      }
    }, true, 0);
    database.async().waitCompletion();
    assertThat(ranAs).containsOnlyKeys("execute", "requiresActiveTx", "writesToSharedBatch", "completed");
    assertThat(ranAs.values()).containsOnly(USER);
  }

  private void note(final String what) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser user = context != null ? context.getCurrentUser() : null;
    ranAs.put(what, user != null ? user.getName() : NOBODY);
  }

  private void bind(final boolean user) {
    final DatabaseContext.DatabaseContextTL existing = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final DatabaseContext.DatabaseContextTL context = existing != null ? existing : DatabaseContext.INSTANCE.init(database);
    context.setCurrentUser(user ? security.getUser(USER).getDatabaseUser(database) : null);
  }

  private static JSONObject access(final String... names) {
    return new JSONObject().put("access", new JSONArray(List.of(names)));
  }
}
