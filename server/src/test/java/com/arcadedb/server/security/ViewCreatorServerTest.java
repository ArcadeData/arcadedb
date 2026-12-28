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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A materialized view and a continuous aggregate keep the name of their creator, and every refresh runs with the permissions that
 * user has at that moment, whatever thread makes it.
 */
class ViewCreatorServerTest extends BaseGraphServerTest {
  private static final String USER     = "view-creator";
  private static final String GROUP    = "viewCreators";
  private static final String PASSWORD = "viewcreator17";
  private static final String SOURCE   = "Reading";

  private DatabaseInternal database;
  private ServerSecurity   security;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createSourceAndUser() {
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    database.command("sql", "CREATE DOCUMENT TYPE " + SOURCE).close();
    insert("a", 1);
    allowSource(true);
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
  void manualViewRefreshesWithThePermissionsOfItsCreator() {
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);
    assertThat(definition("materializedViews", "V").getString("creator")).isEqualTo(USER);

    insert("b", 2);
    database.command("sql", "REFRESH MATERIALIZED VIEW V").close();
    assertThat(count("V")).isEqualTo(2);
    assertThat(currentUser()).isNull();

    allowSource(false);
    insert("c", 3);
    assertThatThrownBy(() -> database.command("sql", "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining(USER);
    assertThat(currentUser()).isNull();
    assertThat(viewStatus("V")).isEqualTo("ERROR");
    assertThat(count("V")).isEqualTo(2);

    allowSource(true);
    database.command("sql", "REFRESH MATERIALIZED VIEW V").close();
    assertThat(viewStatus("V")).isEqualTo("VALID");
    assertThat(count("V")).isEqualTo(3);
  }

  @Test
  void aViewWhoseCreatorWasDroppedIsNotRefreshed() {
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);
    security.dropUser(USER);
    insert("b", 2);
    assertThatThrownBy(() -> database.command("sql", "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining("does not exist any more");
    assertThat(viewStatus("V")).isEqualTo("ERROR");
    assertThat(count("V")).isEqualTo(1);
  }

  @Test
  void periodicViewRefreshesWithThePermissionsOfItsCreator() {
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE + " REFRESH EVERY 1 SECOND");
    insert("b", 2);
    await().atMost(Duration.ofSeconds(30)).until(() -> count("V") == 2);
    allowSource(false);
    insert("c", 3);
    await().atMost(Duration.ofSeconds(30)).until(() -> "ERROR".equals(viewStatus("V")));
    assertThat(count("V")).isEqualTo(2);
  }

  @Test
  void incrementalViewsRefreshWithThePermissionsOfTheirCreatorAfterACommitOfAnotherUser() {
    asCreator("CREATE MATERIALIZED VIEW R AS SELECT name, amount FROM " + SOURCE + " REFRESH INCREMENTAL");
    asCreator("CREATE MATERIALIZED VIEW G AS SELECT name, count(*) AS n FROM " + SOURCE + " GROUP BY name REFRESH INCREMENTAL");
    insert("b", 2);
    assertThat(count("R")).isEqualTo(2);
    assertThat(count("G")).isEqualTo(2);

    allowSource(false);
    insert("c", 3);
    assertThat(count("R")).isEqualTo(2);
    assertThat(count("G")).isEqualTo(2);
    assertThat(viewStatus("G")).isNotEqualTo("VALID");

    allowSource(true);
    database.command("sql", "REFRESH MATERIALIZED VIEW R").close();
    database.command("sql", "REFRESH MATERIALIZED VIEW G").close();
    insert("d", 4);
    assertThat(count("R")).isEqualTo(4);
    assertThat(count("G")).isEqualTo(4);
  }

  @Test
  void incrementalViewsAreNotValidWhenTheirCreatorCannotReadASubTypeAnyMore() {
    database.command("sql", "CREATE DOCUMENT TYPE Special EXTENDS " + SOURCE).close();
    database.transaction(() -> database.newDocument("Special").set("name", "s").set("amount", 9).save());
    asCreator("CREATE MATERIALIZED VIEW R AS SELECT name, amount FROM " + SOURCE + " REFRESH INCREMENTAL");
    asCreator("CREATE MATERIALIZED VIEW G AS SELECT name, count(*) AS n FROM " + SOURCE + " GROUP BY name REFRESH INCREMENTAL");
    assertThat(count("R")).isEqualTo(2);

    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).getJSONObject(GROUP).getJSONObject("types").put("Special", access());
    security.saveGroups();
    security.updateSchema(database);
    insert("b", 2);
    assertThat(viewStatus("R")).isNotEqualTo("VALID");
    assertThat(viewStatus("G")).isNotEqualTo("VALID");
    assertThat(count("R")).isEqualTo(2);
    assertThat(count("G")).isEqualTo(2);
  }

  @Test
  void aFunctionCalledByAViewReadsWithThePermissionsOfTheCreatorOfTheView() {
    database.command("sql", "CREATE DOCUMENT TYPE Own").close();
    allowSource(false);
    asCreator("DEFINE FUNCTION lib.amounts \"SELECT amount FROM " + SOURCE + "\" LANGUAGE sql");
    asCreator("CREATE MATERIALIZED VIEW P AS SELECT `lib.amounts`() AS s FROM Own REFRESH EVERY 1 SECOND");
    asCreator("CREATE MATERIALIZED VIEW I AS SELECT `lib.amounts`() AS s FROM Own REFRESH INCREMENTAL");
    asCreator("CREATE MATERIALIZED VIEW M AS SELECT `lib.amounts`() AS s FROM Own");
    assertThat(viewStatus("P")).isEqualTo("VALID");

    database.command("sql", "INSERT INTO Own SET a = 1").close();
    assertNotRefreshed("P", "I", "M");

    allowSource(true);
    assertRefreshed("P", "I", "M");
  }

  @Test
  void aLinkFollowedByAViewIsReadWithThePermissionsOfTheCreatorOfTheView() {
    database.command("sql", "CREATE DOCUMENT TYPE Own").close();
    allowSource(false);
    asCreator("CREATE MATERIALIZED VIEW P AS SELECT ref.amount AS s FROM Own REFRESH EVERY 1 SECOND");
    asCreator("CREATE MATERIALIZED VIEW I AS SELECT ref.amount AS s FROM Own REFRESH INCREMENTAL");
    asCreator("CREATE MATERIALIZED VIEW M AS SELECT ref.amount AS s FROM Own");
    assertThat(viewStatus("P")).isEqualTo("VALID");

    database.command("sql", "INSERT INTO Own SET ref = (SELECT FROM " + SOURCE + " LIMIT 1)[0].@rid").close();
    assertNotRefreshed("P", "I", "M");

    allowSource(true);
    assertRefreshed("P", "I", "M");
  }

  @Test
  void onlyAUserWhoMayUpdateTheRowsOfAViewCanAskForItsRefresh() {
    database.command("sql", "CREATE TIMESERIES TYPE Sample TIMESTAMP ts TAGS (h STRING) FIELDS (v DOUBLE)").close();
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);
    asCreator("CREATE CONTINUOUS AGGREGATE A AS SELECT ts.timeBucket('1h', ts) AS hr, sum(v) AS total FROM Sample GROUP BY hr");
    final JSONObject permissions = new JSONObject().put("types", new JSONObject().put("*", access("readRecord")));
    final ServerSecurityUser reader = security.authenticateByApiToken(
        security.getApiTokenConfiguration().createToken("reader", getDatabaseName(), 0, permissions).getString("token"));
    insert("b", 2);

    assertThatThrownBy(() -> as(reader, "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining("not allowed to update");
    assertThatThrownBy(() -> as(reader, "REFRESH CONTINUOUS AGGREGATE A")).hasStackTraceContaining("not allowed to update");
    assertThat(count("V")).isEqualTo(1);
    assertThat(viewStatus("V")).isEqualTo("VALID");
    asCreator("REFRESH MATERIALIZED VIEW V");
    assertThat(count("V")).isEqualTo(2);
  }

  @Test
  void continuousAggregateRefreshesWithThePermissionsOfItsCreator() {
    database.command("sql", "CREATE TIMESERIES TYPE Sample TIMESTAMP ts TAGS (h STRING) FIELDS (v DOUBLE)").close();
    database.command("sql", "INSERT INTO Sample SET ts = 1700000000000, h = 'x', v = 1.0").close();
    asCreator("CREATE CONTINUOUS AGGREGATE A AS SELECT ts.timeBucket('1h', ts) AS hr, sum(v) AS total FROM Sample GROUP BY hr");
    assertThat(definition("continuousAggregates", "A").getString("creator")).isEqualTo(USER);
    assertThat(count("A")).isEqualTo(1);

    security.dropUser(USER);
    assertThatThrownBy(() -> database.command("sql", "REFRESH CONTINUOUS AGGREGATE A")).hasStackTraceContaining("does not exist any more");
    assertThat(database.getSchema().getContinuousAggregate("A").getStatus()).isEqualTo("ERROR");
  }

  @Test
  void aViewCreatedThroughAnApiTokenFollowsTheToken() {
    final JSONObject permissions = new JSONObject().put("database", new JSONArray().put("updateSchema"))
        .put("types", new JSONObject().put("*", access("createRecord", "readRecord", "updateRecord", "deleteRecord")));
    final String token = security.getApiTokenConfiguration().createToken("reports", getDatabaseName(), 0, permissions).getString("token");
    as(security.authenticateByApiToken(token), "CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);

    insert("b", 2);
    database.command("sql", "REFRESH MATERIALIZED VIEW V").close();
    assertThat(count("V")).isEqualTo(2);

    security.getApiTokenConfiguration().deleteToken(ApiTokenConfiguration.hashToken(token));
    assertThatThrownBy(() -> database.command("sql", "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining("does not exist any more");
  }

  @Test
  void theCreatorSurvivesAnAlterAndAReload() {
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);
    database.command("sql", "ALTER MATERIALIZED VIEW V REFRESH EVERY 1 HOUR").close();
    assertThat(definition("materializedViews", "V").getString("creator")).isEqualTo(USER);
    ((LocalSchema) database.getSchema().getEmbedded()).restoreSchemaMembersFromJSON(schemaJSON(), LocalSchema.SchemaMemberSource.SCHEMA_FILE);
    assertThat(definition("materializedViews", "V").getString("creator")).isEqualTo(USER);
  }

  @Test
  void whoImportsAViewIsItsCreator() {
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);
    final JSONObject file = schemaJSON();
    file.getJSONObject("materializedViews").getJSONObject("V").put("creator", "root");
    bind(security.getUser(USER));
    try {
      ((LocalSchema) database.getSchema().getEmbedded()).restoreSchemaMembersFromJSON(file, LocalSchema.SchemaMemberSource.IMPORTED_FILE);
    } finally {
      bind(null);
    }
    assertThat(definition("materializedViews", "V").getString("creator")).isEqualTo(USER);
  }

  @Test
  void theResultSetLimitOfTheCreatorDoesNotCutTheRowsOfAView() {
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).getJSONObject(GROUP).put("resultSetLimit", 2L);
    security.saveGroups();
    security.updateSchema(database);
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE);
    for (int i = 0; i < 9; i++)
      insert("n" + i, i);

    bind(security.getUser(USER));
    try {
      assertThat(database.getResultSetLimit()).isEqualTo(2);
      database.command("sql", "REFRESH MATERIALIZED VIEW V").close();
      assertThat(database.getResultSetLimit()).isEqualTo(2);
    } finally {
      bind(null);
    }
    assertThat(count("V")).isEqualTo(10);
  }

  @Test
  void aViewWithNoCreatorIsNotRefreshedAsTheCreatorOfTheViewItReads() {
    asCreator("CREATE MATERIALIZED VIEW Upstream AS SELECT name, amount FROM " + SOURCE + " REFRESH INCREMENTAL");
    database.command("sql", "CREATE MATERIALIZED VIEW Downstream AS SELECT name, amount FROM Upstream REFRESH INCREMENTAL").close();
    insert("b", 2);
    assertThat(count("Downstream")).isEqualTo(2);

    final JSONObject permissions = new JSONObject().put("types",
        new JSONObject().put("*", access()).put(SOURCE, access("createRecord", "readRecord")));
    bind(security.authenticateByApiToken(
        security.getApiTokenConfiguration().createToken("writer", getDatabaseName(), 0, permissions).getString("token")));
    try {
      insert("c", 3);
      assertThat(currentUser().getName()).isEqualTo("apitoken:writer");
    } finally {
      bind(null);
    }
    assertThat(count("Upstream")).isEqualTo(3);
    assertThat(viewStatus("Upstream")).isEqualTo("VALID");
    assertThat(count("Downstream")).isEqualTo(2);
    assertThat(viewStatus("Downstream")).isNotEqualTo("VALID");
  }

  @Test
  void aViewWithNoCreatorKeepsRefreshing() {
    database.command("sql", "CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE).close();
    assertThat(definition("materializedViews", "V").has("creator")).isFalse();
    insert("b", 2);
    database.command("sql", "REFRESH MATERIALIZED VIEW V").close();
    assertThat(count("V")).isEqualTo(2);
  }

  @Test
  void aScheduledRefreshWithNoCreatorOnlyReadsRecordsAndWritesItsOwnRows() {
    database.command("sql", "CREATE DOCUMENT TYPE Journal").close();
    database.command("sql", "CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE + " REFRESH EVERY 1 SECOND").close();
    assertThat(definition("materializedViews", "V").has("creator")).isFalse();
    insert("b", 2);
    await().atMost(Duration.ofSeconds(30)).until(() -> count("V") == 2);

    database.command("sql", "CREATE TRIGGER t BEFORE CREATE ON TYPE V EXECUTE SQL \"INSERT INTO Journal SET a = 1\"").close();
    insert("c", 3);
    await().atMost(Duration.ofSeconds(30)).until(() -> "ERROR".equals(viewStatus("V")));
    assertThat(count("Journal")).isZero();
    assertThat(count("V")).isEqualTo(2);

    database.command("sql", "DROP TRIGGER t").close();
    database.command("sql", "CREATE TRIGGER t BEFORE CREATE ON TYPE V EXECUTE SQL \"ALTER DATABASE DATEFORMAT 'yyyy'\"").close();
    assertThatThrownBy(() -> database.command("sql", "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining("User 'refresh of V' is not allowed to update");
    assertThat(database.getSchema().getDateFormat()).isNotEqualTo("yyyy");
    assertThat(currentUser()).isNull();

    database.command("sql", "DROP TRIGGER t").close();
    await().atMost(Duration.ofSeconds(30)).until(() -> count("V") == 3 && "VALID".equals(viewStatus("V")));
  }

  @Test
  void aTriggerOnAViewWithNoCreatorRunsAsItsOwnCreatorAndTheOnesWithNoneStayLimited() {
    database.command("sql", "CREATE DOCUMENT TYPE Journal").close();
    database.command("sql", "CREATE DOCUMENT TYPE Archive").close();
    database.command("sql", "CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE + " REFRESH EVERY 1 SECOND").close();
    asCreator("CREATE TRIGGER t AFTER CREATE ON TYPE V EXECUTE SQL \"INSERT INTO Journal SET a = 1\"");
    insert("b", 2);
    await().atMost(Duration.ofSeconds(30)).until(() -> count("V") == 2 && count("Journal") > 0 && "VALID".equals(viewStatus("V")));

    // Fired by the body above, which has a creator, inside the refresh, which has none
    database.command("sql", "CREATE TRIGGER nested AFTER CREATE ON TYPE Journal EXECUTE SQL \"INSERT INTO Archive SET a = 1\"").close();
    insert("c", 3);
    await().atMost(Duration.ofSeconds(30)).until(() -> "ERROR".equals(viewStatus("V")));
    assertThatThrownBy(() -> database.command("sql", "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining("User 'refresh of V' is not allowed to create");
    assertThat(count("Archive")).isZero();
    assertThat(count("V")).isEqualTo(2);
    assertThat(currentUser()).isNull();
  }

  @Test
  void aTriggerWithNoCreatorFiredByTheScheduledRefreshOfAViewWithOneStaysLimited() {
    database.command("sql", "CREATE DOCUMENT TYPE Journal").close();
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name, amount FROM " + SOURCE + " REFRESH EVERY 1 SECOND");
    database.command("sql", "CREATE TRIGGER t AFTER CREATE ON TYPE V EXECUTE SQL \"INSERT INTO Journal SET a = 1\"").close();
    insert("b", 2);
    await().atMost(Duration.ofSeconds(30)).until(() -> "ERROR".equals(viewStatus("V")));
    assertThat(count("Journal")).isZero();
    assertThat(count("V")).isEqualTo(1);

    database.command("sql", "DROP TRIGGER t").close();
    asCreator("CREATE TRIGGER t AFTER CREATE ON TYPE V EXECUTE SQL \"INSERT INTO Journal SET a = 1\"");
    await().atMost(Duration.ofSeconds(30)).until(() -> count("V") == 2 && count("Journal") > 0 && "VALID".equals(viewStatus("V")));
  }

  @Test
  void aContinuousAggregateWithNoCreatorKeepsRefreshing() {
    database.command("sql", "CREATE TIMESERIES TYPE Sample TIMESTAMP ts TAGS (h STRING) FIELDS (v DOUBLE)").close();
    database.command("sql", "CREATE CONTINUOUS AGGREGATE A AS SELECT ts.timeBucket('1h', ts) AS hr, sum(v) AS total FROM Sample GROUP BY hr").close();
    assertThat(definition("continuousAggregates", "A").has("creator")).isFalse();
    database.command("sql", "INSERT INTO Sample SET ts = 1700000000000, h = 'x', v = 1.0").close();
    database.command("sql", "REFRESH CONTINUOUS AGGREGATE A").close();
    assertThat(count("A")).isEqualTo(1);
    assertThat(currentUser()).isNull();
  }

  /** The server itself asks for the refresh of {@code manual}, so nothing but the creator can refuse the read. */
  private void assertNotRefreshed(final String periodic, final String incremental, final String manual) {
    assertThatThrownBy(() -> database.command("sql", "REFRESH MATERIALIZED VIEW " + manual)).hasStackTraceContaining("not allowed to read");
    await().atMost(Duration.ofSeconds(30)).until(() -> "ERROR".equals(viewStatus(periodic)));
    assertThat(viewStatus(incremental)).isNotEqualTo("VALID");
    for (final String view : List.of(periodic, incremental, manual))
      assertThat(count(view)).as(view).isZero();
    assertThat(currentUser()).isNull();
  }

  private void assertRefreshed(final String periodic, final String incremental, final String manual) {
    database.command("sql", "REFRESH MATERIALIZED VIEW " + incremental).close();
    database.command("sql", "REFRESH MATERIALIZED VIEW " + manual).close();
    await().atMost(Duration.ofSeconds(30)).until(() -> count(periodic) == 1 && "VALID".equals(viewStatus(periodic)));
    for (final String view : List.of(periodic, incremental, manual))
      try (final ResultSet rs = database.query("sql", "SELECT s FROM " + view)) {
        assertThat(rs.next().<Object>getProperty("s")).as(view).isNotNull();
        assertThat(rs.hasNext()).as(view).isFalse();
      }
  }

  private void allowSource(final boolean allowed) {
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP,
        new JSONObject().put("access", new JSONArray().put("updateSchema")).put("types",
            new JSONObject().put("*", access("createRecord", "readRecord", "updateRecord", "deleteRecord"))
                .put(SOURCE, allowed ? access("readRecord") : access())));
    security.saveGroups();
    security.updateSchema(database);
  }

  private static JSONObject access(final String... names) {
    return new JSONObject().put("access", new JSONArray(List.of(names)));
  }

  private void asCreator(final String command) {
    as(security.getUser(USER), command);
  }

  private void as(final ServerSecurityUser user, final String command) {
    bind(user);
    try {
      database.command("sql", command).close();
    } finally {
      bind(null);
    }
  }

  private void bind(final ServerSecurityUser user) {
    context().setCurrentUser(user != null ? user.getDatabaseUser(database) : null);
  }

  private SecurityDatabaseUser currentUser() {
    return context().getCurrentUser();
  }

  private DatabaseContext.DatabaseContextTL context() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null ? context : DatabaseContext.INSTANCE.init(database);
  }

  private void insert(final String name, final int amount) {
    database.transaction(() -> database.newDocument(SOURCE).set("name", name).set("amount", amount).save());
  }

  private long count(final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS n FROM " + type)) {
      final Result row = rs.next();
      return ((Number) row.getProperty("n")).longValue();
    }
  }

  private String viewStatus(final String view) {
    return database.getSchema().getMaterializedView(view).getStatus();
  }

  private JSONObject schemaJSON() {
    return ((LocalSchema) database.getSchema().getEmbedded()).toJSON();
  }

  private JSONObject definition(final String kind, final String name) {
    return schemaJSON().getJSONObject(kind).getJSONObject(name);
  }
}
