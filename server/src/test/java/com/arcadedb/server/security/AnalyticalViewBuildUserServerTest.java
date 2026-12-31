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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The background build of a Graph Analytical View reads every record of its types, whoever asked for it, and the READ triggers it
 * fires run as the user who did.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class AnalyticalViewBuildUserServerTest extends BaseGraphServerTest {
  private static final String   USER     = "view-builder";
  private static final String   GROUP    = "viewBuilders";
  private static final String   PASSWORD = "viewbuilder17";
  private static final String   VIEW     = "cities";
  private static final String   NOBODY   = "<none>";
  private static final String[] ALL      = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private DatabaseInternal database;
  private ServerSecurity   security;

  /** Records who runs it on the threads of a build. */
  public static class ProbeTrigger implements JavaTrigger {
    static final Set<String> USERS = ConcurrentHashMap.newKeySet();

    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      return true;
    }

    @Override
    public boolean executeBeforeRead(final Database database, final RID rid) {
      if (Thread.currentThread().getName().startsWith("gav-worker-")) {
        final String user = database.getCurrentUserName();
        USERS.add(user != null ? user : NOBODY);
      }
      return true;
    }
  }

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createTypesAndUser() {
    ProbeTrigger.USERS.clear();
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    for (final String type : List.of("City", "Restricted"))
      database.command("sql", "CREATE VERTEX TYPE " + type).close();
    database.command("sql", "CREATE EDGE TYPE Road").close();
    database.command("sql", "CREATE DOCUMENT TYPE Log").close();
    for (final String name : List.of("a", "b", "c"))
      as(null, "CREATE VERTEX City SET name = '" + name + "'");
    as(null, "CREATE VERTEX Restricted SET name = 'r'");

    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP,
        new JSONObject().put("access", new JSONArray().put("updateSchema")).put("types",
            new JSONObject().put("*", access(ALL)).put("Restricted", access()).put("Log", access())));
    security.saveGroups();
    security.updateSchema(database);
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
  }

  @AfterEach
  void dropUser() {
    if (security.existsUser(USER))
      security.dropUser(USER);
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).remove(GROUP);
    security.saveGroups();
  }

  @Test
  void theTriggersRunAsTheUserWhoCreatesTheView() {
    createProbe();
    as(user(), "CREATE GRAPH ANALYTICAL VIEW " + VIEW + " VERTEX TYPES (City)");

    assertThat(view().awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(view().getNodeCount()).isEqualTo(3);
    assertThat(ProbeTrigger.USERS).containsExactly(USER);
  }

  @Test
  void aTriggerWithACreatorRunsAsThatUserWhoeverBuildsTheView() {
    as(security.getUser("root"), "CREATE TRIGGER P BEFORE READ ON TYPE City EXECUTE JAVA '" + ProbeTrigger.class.getName() + "'");
    as(user(), "CREATE GRAPH ANALYTICAL VIEW " + VIEW + " VERTEX TYPES (City)");

    assertThat(view().awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(ProbeTrigger.USERS).containsExactly("root");
  }

  @Test
  void theTriggersOfABuildNoUserAskedForMayOnlyReadRecords() {
    createProbe();
    as(null, "CREATE TRIGGER W BEFORE READ ON TYPE City EXECUTE SQL 'INSERT INTO Log SET name = \"read\"'");
    as(null, "CREATE GRAPH ANALYTICAL VIEW " + VIEW + " VERTEX TYPES (City)");

    awaitStatus("FAILED");
    assertThat(ProbeTrigger.USERS).hasSize(1).doesNotContain(NOBODY);
    assertThat(failure()).contains("not allowed to create");
  }

  @Test
  void aTriggerStillHidesRecordsFromABuildNoUserAskedFor() {
    as(null, "CREATE TRIGGER H BEFORE READ ON TYPE City EXECUTE SQL 'SELECT false FROM Restricted'");
    as(null, "CREATE GRAPH ANALYTICAL VIEW " + VIEW + " VERTEX TYPES (City, Restricted)");

    assertThat(view().awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(view().getNodeCount()).isEqualTo(1);
  }

  @Test
  void aBuildStartedByACommitRunsTheTriggersAsWhoCommitsAndReadsEveryType() {
    createProbe();
    as(null, "CREATE GRAPH ANALYTICAL VIEW " + VIEW + " VERTEX TYPES (City, Restricted) EDGE TYPES (Road) UPDATE MODE SYNCHRONOUS");
    assertThat(view().awaitReady(60, TimeUnit.SECONDS)).isTrue();
    view().setCompactionThreshold(1);
    ProbeTrigger.USERS.clear();

    for (int i = 0; i < 3; i++)
      as(user(), "CREATE EDGE Road FROM (SELECT FROM City WHERE name = 'a') TO (SELECT FROM City WHERE name = 'b')");

    await().atMost(60, TimeUnit.SECONDS).until(() -> !ProbeTrigger.USERS.isEmpty() && view().isReady());
    assertThat(ProbeTrigger.USERS).containsExactly(USER);
    assertThat(view().getNodeCount()).isEqualTo(4);
    assertThat(view().getBuildError()).isNull();
  }

  @Test
  void aCompactionRunsTheTriggersAsWhoCommittedTheChangeThatNeedsIt() {
    createProbe();
    as(null, "CREATE GRAPH ANALYTICAL VIEW " + VIEW + " VERTEX TYPES (City) EDGE TYPES (Road) UPDATE MODE ASYNCHRONOUS");
    final GraphAnalyticalView view = view();
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
    view.setCompactionThreshold(1);
    ProbeTrigger.USERS.clear();

    // The merge of both waits for the view: one task does it, started by the first commit
    synchronized (view) {
      as(security.getUser("root"), "CREATE EDGE Road FROM (SELECT FROM City WHERE name = 'a') TO (SELECT FROM City WHERE name = 'b')");
      as(user(), "CREATE EDGE Road FROM (SELECT FROM City WHERE name = 'b') TO (SELECT FROM City WHERE name = 'c')");
    }

    await().atMost(60, TimeUnit.SECONDS).until(() -> !ProbeTrigger.USERS.isEmpty() && view.isReady());
    assertThat(ProbeTrigger.USERS).containsExactly(USER);
  }

  /** With no creator recorded, as a trigger of an older version: one that has a creator runs as that user, whoever builds the view. */
  private void createProbe() {
    as(null, "CREATE TRIGGER P BEFORE READ ON TYPE City EXECUTE JAVA '" + ProbeTrigger.class.getName() + "'");
  }

  private GraphAnalyticalView view() {
    return GraphAnalyticalViewRegistry.get(database, VIEW);
  }

  private void awaitStatus(final String expected) {
    await().atMost(60, TimeUnit.SECONDS).until(() -> expected.equals(row("status")));
  }

  private String failure() {
    return String.valueOf(row("buildError"));
  }

  private Object row(final String property) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM schema:graphAnalyticalViews WHERE name = '" + VIEW + "'")) {
      return rs.next().getProperty(property);
    }
  }

  private ServerSecurityUser user() {
    return security.getUser(USER);
  }

  private static JSONObject access(final String... names) {
    return new JSONObject().put("access", new JSONArray(List.of(names)));
  }

  /** Runs the command as the user, or with no user bound. */
  private void as(final ServerSecurityUser user, final String command) {
    final DatabaseContext.DatabaseContextTL existing = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final DatabaseContext.DatabaseContextTL context = existing != null ? existing : DatabaseContext.INSTANCE.init(database);
    final SecurityDatabaseUser bound = user != null ? user.getDatabaseUser(database) : null;
    context.setCurrentUser(bound);
    try {
      database.transaction(() -> database.command("sql", command).close());
    } finally {
      context.setCurrentUser(null);
    }
  }
}
