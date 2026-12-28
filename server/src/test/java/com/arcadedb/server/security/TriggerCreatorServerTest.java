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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A SQL trigger keeps the name of its creator, and its body runs with the permissions that user has at that moment, whoever writes or
 * reads the record that fires it.
 */
class TriggerCreatorServerTest extends BaseGraphServerTest {
  private static final String   USER     = "trigger-creator";
  private static final String   GROUP    = "triggerCreators";
  private static final String   PASSWORD = "triggercreator17";
  private static final String[] ALL      = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  private DatabaseInternal database;
  private ServerSecurity   security;

  /** Records what the thread that runs a JAVA trigger is bound to. */
  public static class ProbeTrigger implements JavaTrigger {
    static volatile String user;
    static volatile long   readTimeout;
    static volatile long   resultSetLimit;

    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      user = database.getCurrentUserName();
      readTimeout = ((DatabaseInternal) database).getReadTimeout();
      resultSetLimit = ((DatabaseInternal) database).getResultSetLimit();
      return true;
    }
  }

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createTypesAndUser() {
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    for (final String type : List.of("Source", "Log", "Restricted"))
      database.command("sql", "CREATE DOCUMENT TYPE " + type).close();
    database.transaction(() -> database.newDocument("Restricted").set("name", "r").save());
    allowRestricted(false);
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
  void theBodyRunsWithThePermissionsItsCreatorHasNow() {
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Restricted SET name = $record.name'");
    assertThat(trigger("T").getString("creator")).isEqualTo(USER);

    for (final ServerSecurityUser firing : new ServerSecurityUser[] { null, security.getUser("root") }) {
      assertThatThrownBy(() -> as(firing, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER)
          .hasStackTraceContaining("not allowed to create");
      assertThat(count("Restricted")).isEqualTo(1);
      assertThat(count("Source")).isZero();
    }

    allowRestricted(true);
    as(security.getUser("root"), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Restricted")).isEqualTo(2);

    allowRestricted(false);
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'b'")).hasStackTraceContaining(USER);
    assertThat(count("Restricted")).isEqualTo(2);
  }

  @Test
  void theBodyReadsWithThePermissionsOfItsCreator() {
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log FROM SELECT name FROM Restricted'");
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER);
    assertThat(count("Log")).isZero();
  }

  @Test
  void theBodyReceivesARecordItsCreatorMayRead() {
    for (final String event : List.of("BEFORE CREATE", "AFTER CREATE", "BEFORE UPDATE", "AFTER UPDATE", "BEFORE DELETE", "AFTER DELETE",
        "AFTER READ")) {
      final String write = event.endsWith("UPDATE") ? "UPDATE Restricted SET name = 'u'" :
          event.endsWith("DELETE") ? "DELETE FROM Restricted" :
              event.endsWith("READ") ? "SELECT name FROM Restricted" : "INSERT INTO Restricted SET name = 'c'";
      asCreator("CREATE TRIGGER T " + event + " ON TYPE Restricted EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
      assertThatThrownBy(() -> {
        bind(security.getUser("root"));
        try (final ResultSet rs = database.command("sql", write)) {
          while (rs.hasNext())
            rs.next().getProperty("name");
        } finally {
          bind(null);
        }
      }).as(event).hasStackTraceContaining(USER).hasStackTraceContaining("not allowed to read");
      assertThat(count("Log")).as(event).isZero();
      database.command("sql", "DROP TRIGGER T").close();
      assertThat(count("Restricted")).as(event).isEqualTo(1);
    }

    allowRestricted(true);
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Restricted EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
    as(security.getUser("root"), "INSERT INTO Restricted SET name = 'c'");
    assertThat(count("Log")).isEqualTo(1);
  }

  @Test
  void aReadTriggerRunsAsItsCreator() {
    as(null, "INSERT INTO Source SET name = 'a'");
    asCreator("CREATE TRIGGER B BEFORE READ ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = \"before\"'");
    asCreator("CREATE TRIGGER A AFTER READ ON TYPE Source EXECUTE SQL 'SELECT name FROM Restricted'");
    final ServerSecurityUser writer = writer();
    assertThatThrownBy(() -> readAs(writer, "Source")).hasStackTraceContaining(USER);

    allowRestricted(true);
    readAs(writer, "Source");
    assertThat(count("Log")).isPositive();
    assertThat(currentUser()).isNull();
  }

  @Test
  void whoFiresATriggerNeedsNoPermissionOnWhatItsBodyWrites() {
    database.command("sql", "CREATE VERTEX TYPE Node").close();
    database.command("sql", "CREATE EDGE TYPE Link").close();
    security.updateSchema(database);
    as(null, "INSERT INTO Log SET name = 'total', n = 0");
    as(null, "CREATE VERTEX Node SET name = 'x'");
    as(null, "CREATE VERTEX Node SET name = 'y'");
    asCreator("CREATE TRIGGER I AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
    asCreator("CREATE TRIGGER U AFTER CREATE ON TYPE Source EXECUTE SQL 'UPDATE Log SET n = n + 1 WHERE name = \"total\"'");
    asCreator("CREATE TRIGGER E AFTER CREATE ON TYPE Source EXECUTE SQL "
        + "'CREATE EDGE Link FROM (SELECT FROM Node WHERE name = \"x\") TO (SELECT FROM Node WHERE name = \"y\")'");

    final ServerSecurityUser writer = writer();
    assertThatThrownBy(() -> as(writer, "UPDATE Log SET n = 10")).hasStackTraceContaining("apitoken:writer");
    for (int i = 0; i < 3; i++)
      as(writer, "INSERT INTO Source SET name = 'a'");
    bind(writer);
    try {
      // Two events of one transaction, whose deferred writes reach the commit together
      database.transaction(() -> {
        database.command("sql", "INSERT INTO Source SET name = 'b'").close();
        database.command("sql", "INSERT INTO Source SET name = 'c'").close();
      });
    } finally {
      bind(null);
    }

    assertThat(count("Source")).isEqualTo(5);
    assertThat(count("Log")).isEqualTo(6);
    assertThat(((Number) single("SELECT n FROM Log WHERE name = 'total'", "n")).intValue()).isEqualTo(5);
    assertThat(((Number) single("SELECT out('Link').size() AS n FROM Node WHERE name = 'x'", "n")).intValue()).isEqualTo(5);
    assertThat(((Number) single("SELECT in('Link').size() AS n FROM Node WHERE name = 'y'", "n")).intValue()).isEqualTo(5);
  }

  @Test
  void theCommitWritesWhatTheUserWhoFiresATriggerUpdatedWithTheirOwnPermissions() {
    as(null, "INSERT INTO Log SET name = 'total', n = 0");
    asCreator("CREATE TRIGGER U AFTER CREATE ON TYPE Source EXECUTE SQL 'UPDATE Log SET n = n + 1'");
    final ServerSecurityUser writer = writer();
    bind(writer);
    try {
      assertThatThrownBy(() -> database.transaction(() -> {
        database.command("sql", "INSERT INTO Source SET name = 'a'").close();
        database.command("sql", "UPDATE Log SET n = 100").close();
      })).hasStackTraceContaining("apitoken:writer");
    } finally {
      bind(null);
    }
    assertThat(((Number) single("SELECT n FROM Log", "n")).intValue()).isZero();
  }

  @Test
  void aStatementTakenBackLeavesTheUpdateOfABodyToItsCreator() {
    database.command("sql", "CREATE PROPERTY Log.n INTEGER (max 50)").close();
    as(null, "INSERT INTO Log SET name = 'total', n = 0");
    as(null, "INSERT INTO Log SET name = 'other', n = 20");
    asCreator("CREATE TRIGGER U AFTER CREATE ON TYPE Source EXECUTE SQL 'UPDATE Log SET n = n + 1 WHERE name = \"total\"'");
    final ServerSecurityUser writer = writer();
    try {
      bind(writer);
      database.begin();
      database.command("sql", "INSERT INTO Source SET name = 'a'").close();
      // Another user updates the same record in a statement that fails on the next one
      bind(security.getUser("root"));
      assertThatThrownBy(() -> database.command("sql", "UPDATE Log SET n = n + 40").close()).hasStackTraceContaining("50");
      bind(writer);
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
      bind(null);
    }
    assertThat(((Number) single("SELECT n FROM Log WHERE name = 'total'", "n")).intValue()).isEqualTo(1);
    assertThat(((Number) single("SELECT n FROM Log WHERE name = 'other'", "n")).intValue()).isEqualTo(20);
    assertThat(count("Source")).isEqualTo(1);
  }

  @Test
  void theCommitIndexesWhatABodyWroteBeforeTheIndexWasCreated() throws Exception {
    database.command("sql", "CREATE PROPERTY Log.name STRING").close();
    asCreator("CREATE TRIGGER I AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
    final ServerSecurityUser writer = writer();
    assertThatThrownBy(() -> readAs(writer, "Log")).hasStackTraceContaining("apitoken:writer");
    as(null, "INSERT INTO Log SET name = 'before'");
    as(null, "CREATE TRIGGER R AFTER READ ON TYPE Log EXECUTE SQL 'INSERT INTO Restricted SET name = \"read\"'");
    bind(writer);
    try {
      database.begin();
      database.command("sql", "INSERT INTO Source SET name = 'a'").close();
      final Thread other = new Thread(() -> database.command("sql", "CREATE INDEX ON Log (name) NOTUNIQUE").close());
      other.start();
      other.join();
      bind(null);
      final long before = count("Restricted");
      bind(writer);
      database.commit();
      bind(null);
      // the commit is no reader: it fires no trigger
      assertThat(count("Restricted")).isEqualTo(before);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
      bind(null);
    }
    as(null, "DROP TRIGGER R");
    assertThat(database.getSchema().existsIndex("Log[name]")).isTrue();
    for (final String name : List.of("before", "a"))
      assertThat(database.lookupByKey("Log", "name", name).hasNext()).as(name).isTrue();
  }

  @Test
  void theCommitTakesOutTheEntryOfAnExternalValueABodyReplaced() throws Exception {
    database.command("sql", "CREATE PROPERTY Log.name STRING (EXTERNAL true)").close();
    security.updateSchema(database);
    as(null, "INSERT INTO Log SET name = 'before'");
    asCreator("CREATE TRIGGER U AFTER CREATE ON TYPE Source EXECUTE SQL 'UPDATE Log SET name = $record.name'");
    bind(writer());
    try {
      database.begin();
      database.command("sql", "INSERT INTO Source SET name = 'after'").close();
      final Thread other = new Thread(() -> database.command("sql", "CREATE INDEX ON Log (name) NOTUNIQUE").close());
      other.start();
      other.join();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
      bind(null);
    }
    assertThat(database.getSchema().existsIndex("Log[name]")).isTrue();
    assertThat(database.lookupByKey("Log", "name", "after").hasNext()).isTrue();
    assertThat(database.lookupByKey("Log", "name", "before").hasNext()).isFalse();
  }

  @Test
  void theCommitReadsTheKeyOfARelationshipABodyCreated() {
    database.command("sql", "CREATE VERTEX TYPE Node").close();
    database.command("sql", "CREATE EDGE TYPE Link").close();
    database.command("sql", "CREATE PROPERTY Link.tags LIST").close();
    database.command("sql", "CREATE INDEX ON Link (tags) NOTUNIQUE").close();
    security.updateSchema(database);
    as(null, "CREATE VERTEX Node SET name = 'x'");
    as(null, "CREATE VERTEX Node SET name = 'y'");
    asCreator("CREATE TRIGGER E AFTER CREATE ON TYPE Source EXECUTE SQL "
        + "'CREATE EDGE Link FROM (SELECT FROM Node WHERE name = \"x\") TO (SELECT FROM Node WHERE name = \"y\") SET tags = [\"a\"]'");
    as(writer(), "INSERT INTO Source SET name = 'a'");
    assertThat(((Number) single("SELECT count(@rid) AS n FROM Link", "n")).intValue()).isEqualTo(1);
  }

  @Test
  void whatIsAssignedToARecordAfterTheBodySavedItIsWrittenAsWhoCommits() {
    as(null, "INSERT INTO Log SET name = 'total', n = 0");
    final RID total = (RID) single("SELECT @rid AS r FROM Log", "r");
    asCreator("CREATE TRIGGER U AFTER CREATE ON TYPE Source EXECUTE SQL 'UPDATE Log SET n = n + 1'");
    bind(writer());
    try {
      assertThatThrownBy(() -> database.transaction(() -> {
        database.command("sql", "INSERT INTO Source SET name = 'a'").close();
        // Not saved: the commit writes it with the update of the body
        ((MutableDocument) database.getTransaction().getRecordFromCache(total)).set("n", 100);
      })).hasStackTraceContaining("apitoken:writer");
    } finally {
      bind(null);
    }
    assertThat(((Number) single("SELECT n FROM Log", "n")).intValue()).isZero();
  }

  @Test
  void aBodyCannotUpdateWhatItsCreatorMayNotUpdate() {
    asCreator("CREATE TRIGGER U AFTER CREATE ON TYPE Source EXECUTE SQL 'UPDATE Restricted SET name = \"changed\"'");
    asCreator("CREATE TRIGGER D AFTER UPDATE ON TYPE Source EXECUTE SQL 'DELETE FROM Restricted'");
    assertThatThrownBy(() -> as(null, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER);
    as(null, "DROP TRIGGER U");
    as(null, "INSERT INTO Source SET name = 'a'");
    assertThatThrownBy(() -> as(null, "UPDATE Source SET name = 'b'")).hasStackTraceContaining(USER);
    assertThat(single("SELECT name FROM Restricted", "name")).isEqualTo("r");
  }

  @Test
  void theSchemaChangesOfABodyAreCheckedAgainstItsCreator() {
    as(null, "INSERT INTO Source SET name = 'a'");
    asCreator("CREATE TRIGGER T BEFORE UPDATE ON TYPE Source EXECUTE SQL "
        + "\"CREATE TRIGGER J AFTER CREATE ON TYPE Log EXECUTE JAVASCRIPT 'true'\"");
    assertThatThrownBy(() -> as(security.getUser("root"), "UPDATE Source SET name = 'b'")).hasStackTraceContaining(USER)
        .hasStackTraceContaining("update security");
    assertThat(database.getSchema().existsTrigger("J")).isFalse();

    as(null, "DROP TRIGGER T");
    asCreator("CREATE TRIGGER T BEFORE UPDATE ON TYPE Source EXECUTE SQL "
        + "\"DEFINE FUNCTION lib.one 'return 1' LANGUAGE js\"");
    assertThatThrownBy(() -> as(security.getUser("root"), "UPDATE Source SET name = 'b'")).hasStackTraceContaining(USER)
        .hasStackTraceContaining("update security");
    assertThat(database.getSchema().hasFunctionLibrary("lib")).isFalse();
  }

  @Test
  void aTriggerCreatedByABodyHasTheSameCreator() {
    as(null, "INSERT INTO Source SET name = 'a'");
    asCreator("CREATE TRIGGER T BEFORE UPDATE ON TYPE Source EXECUTE SQL "
        + "\"CREATE TRIGGER IF NOT EXISTS Second AFTER CREATE ON TYPE Log EXECUTE SQL 'INSERT INTO Restricted SET name = 1'\"");
    as(security.getUser("root"), "UPDATE Source SET name = 'b'");
    assertThat(trigger("Second").getString("creator")).isEqualTo(USER);
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Log SET name = 'a'")).hasStackTraceContaining(USER);
  }

  @Test
  void aTriggerWhoseCreatorWasDroppedFailsTheEvent() {
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
    security.dropUser(USER);
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'a'"))
        .hasStackTraceContaining("trigger 'T'").hasStackTraceContaining("creator '" + USER + "' does not exist any more");
    assertThat(count("Source")).isZero();
    assertThat(count("Log")).isZero();

    as(security.getUser("root"), "DROP TRIGGER T");
    as(security.getUser("root"), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Source")).isEqualTo(1);
  }

  @Test
  void aTriggerCreatedThroughAnApiTokenFollowsTheToken() {
    final JSONObject permissions = new JSONObject().put("database", new JSONArray().put("updateSchema"))
        .put("types", new JSONObject().put("*", access(ALL)).put("Restricted", access()));
    final String token = security.getApiTokenConfiguration().createToken("audit", getDatabaseName(), 0, permissions).getString("token");
    as(security.authenticateByApiToken(token), "CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = 1'");
    as(null, "INSERT INTO Source SET name = 'a'");
    as(null, "INSERT INTO Source SET name = 'a'");
    assertThat(count("Log")).isEqualTo(2);

    // Resolved once for the events that follow, and still given the types created since
    final SecurityDatabaseUser resolved = security.getDatabaseUser(database, "apitoken:audit");
    assertThat(security.getDatabaseUser(database, "apitoken:audit")).isSameAs(resolved);
    as(null, "CREATE DOCUMENT TYPE Later");
    final int later = database.getSchema().getType("Later").getBuckets(false).getFirst().getFileId();
    assertThat(security.getDatabaseUser(database, "apitoken:audit")
        .requestAccessOnFile(later, SecurityDatabaseUser.ACCESS.CREATE_RECORD)).isTrue();
    as(null, "ALTER TYPE Later NAME Later2");
    as(null, "DROP TRIGGER T");
    as(security.authenticateByApiToken(token), "CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Later2 SET name = 1'");
    as(null, "INSERT INTO Source SET name = 'a'");
    assertThat(count("Later2")).isEqualTo(1);

    security.getApiTokenConfiguration().deleteToken(ApiTokenConfiguration.hashToken(token));
    assertThatThrownBy(() -> as(null, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining("does not exist any more");

    // A token issued again under the name has the permissions of the new one
    security.getApiTokenConfiguration().createToken("audit", getDatabaseName(), 0,
        new JSONObject().put("types", new JSONObject().put("*", access("readRecord"))));
    assertThatThrownBy(() -> as(null, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining("not allowed to create");
  }

  @Test
  void aTriggerWithNoCreatorRunsAsWhoFiresIt() {
    as(null, "CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Restricted SET name = $record.name'");
    assertThat(trigger("T").has("creator")).isFalse();
    as(null, "INSERT INTO Source SET name = 'a'");
    as(security.getUser("root"), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Restricted")).isEqualTo(3);
    assertThatThrownBy(() -> asCreator("INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER);
  }

  @Test
  void aTriggerWithNoCreatorFiredByTheBodyOfAnotherOneRunsAsWhoeverStartedIt() {
    asCreator("CREATE TRIGGER First AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
    as(null, "CREATE TRIGGER Second AFTER CREATE ON TYPE Log EXECUTE SQL 'INSERT INTO Restricted SET name = $record.name'");
    as(security.getUser("root"), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Restricted")).isEqualTo(2);
    assertThatThrownBy(() -> as(writer(), "INSERT INTO Source SET name = 'b'")).hasStackTraceContaining("apitoken:writer");
    assertThat(count("Restricted")).isEqualTo(2);
  }

  @Test
  void aTriggerFiredByTheBodyOfAnotherOneRunsAsItsOwnCreator() {
    asCreator("CREATE TRIGGER First AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = $record.name'");
    as(security.getUser("root"), "CREATE TRIGGER Second AFTER CREATE ON TYPE Log EXECUTE SQL 'INSERT INTO Restricted SET name = $record.name'");
    as(writer(), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Restricted")).isEqualTo(2);
  }

  @Test
  void aTriggerFiredByTheRefreshOfAView() {
    as(null, "INSERT INTO Source SET name = 'a'");
    asCreator("CREATE MATERIALIZED VIEW V AS SELECT name FROM Source");
    as(null, "CREATE TRIGGER T AFTER READ ON TYPE Source EXECUTE SQL 'INSERT INTO Restricted SET name = 1'");
    final long before = count("Restricted");
    assertThatThrownBy(() -> as(null, "REFRESH MATERIALIZED VIEW V")).hasStackTraceContaining("User 'refresh of V' is not allowed to create");
    assertThat(count("Restricted")).isEqualTo(before);
    as(security.getUser("root"), "REFRESH MATERIALIZED VIEW V");
    final long rows = count("Restricted");
    assertThat(rows).isGreaterThan(before);

    as(null, "DROP TRIGGER T");
    as(security.getUser("root"), "CREATE TRIGGER T AFTER READ ON TYPE Source EXECUTE SQL 'INSERT INTO Restricted SET name = 1'");
    as(null, "REFRESH MATERIALIZED VIEW V");
    assertThat(count("Restricted")).isGreaterThan(rows);
  }

  @Test
  void aJavaTriggerRunsAsItsCreator() {
    as(security.getUser("root"),
        "CREATE TRIGGER J AFTER CREATE ON TYPE Log EXECUTE JAVA '" + ProbeTrigger.class.getName() + "'");
    asCreator("INSERT INTO Log SET name = 'a'");
    assertThat(ProbeTrigger.user).isEqualTo("root");
  }

  @Test
  void theBodyKeepsTheReadTimeoutOfWhoFiresItAndNoRowLimit() {
    // The creator's profile caps rows and time. root, who fires, has no limit; then the other way round
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).getJSONObject(GROUP).put("resultSetLimit", 2L)
        .put("readTimeout", 7_000L);
    security.saveGroups();
    security.updateSchema(database);
    as(security.getUser("root"),
        "CREATE TRIGGER J AFTER CREATE ON TYPE Log EXECUTE JAVA '" + ProbeTrigger.class.getName() + "'");
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = 1'");

    as(security.getUser("root"), "INSERT INTO Source SET name = 'a'");
    assertThat(ProbeTrigger.user).isEqualTo("root");
    assertThat(ProbeTrigger.readTimeout).isNegative();
    assertThat(ProbeTrigger.resultSetLimit).isNegative();

    as(null, "DROP TRIGGER T");
    as(security.getUser("root"), "CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Log SET name = 1'");
    asCreator("INSERT INTO Source SET name = 'a'");
    assertThat(ProbeTrigger.user).isEqualTo("root");
    assertThat(ProbeTrigger.readTimeout).isEqualTo(7_000L);
    assertThat(ProbeTrigger.resultSetLimit).isNegative();
  }

  @Test
  void theCreatorSurvivesAReloadAndARenameOfTheType() {
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Restricted SET name = $record.name'");
    database.command("sql", "ALTER TYPE Source NAME Source2").close();
    assertThat(trigger("T").getString("creator")).isEqualTo(USER);
    schema().restoreSchemaMembersFromJSON(schema().toJSON(), LocalSchema.SchemaMemberSource.SCHEMA_FILE);
    assertThat(trigger("T").getString("creator")).isEqualTo(USER);
    assertThatThrownBy(() -> as(null, "INSERT INTO Source2 SET name = 'a'")).hasStackTraceContaining(USER);
  }

  @Test
  void whoImportsATriggerIsItsCreator() {
    asCreator("CREATE TRIGGER T AFTER CREATE ON TYPE Source EXECUTE SQL 'INSERT INTO Restricted SET name = $record.name'");
    final JSONObject file = schema().toJSON();
    file.getJSONObject("triggers").getJSONObject("T").put("creator", "root");
    bind(security.getUser(USER));
    try {
      schema().restoreSchemaMembersFromJSON(file, LocalSchema.SchemaMemberSource.IMPORTED_FILE);
    } finally {
      bind(null);
    }
    assertThat(trigger("T").getString("creator")).isEqualTo(USER);
    assertThatThrownBy(() -> as(null, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER);
  }

  private void allowRestricted(final boolean allowed) {
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP,
        new JSONObject().put("access", new JSONArray().put("updateSchema")).put("types",
            new JSONObject().put("*", access(ALL)).put("Restricted", allowed ? access(ALL) : access())));
    security.saveGroups();
    security.updateSchema(database);
  }

  /** A user who may only create and read the records of Source. */
  private ServerSecurityUser writer() {
    final JSONObject permissions = new JSONObject().put("types",
        new JSONObject().put("*", access()).put("Source", access("createRecord", "readRecord")));
    return security.authenticateByApiToken(
        security.getApiTokenConfiguration().createToken("writer", getDatabaseName(), 0, permissions).getString("token"));
  }

  private static JSONObject access(final String... names) {
    return new JSONObject().put("access", new JSONArray(List.of(names)));
  }

  private void asCreator(final String command) {
    as(security.getUser(USER), command);
  }

  /** Runs the command as the user, or with no user bound, and checks that the same user is bound at the end, whatever happened. */
  private void as(final ServerSecurityUser user, final String command) {
    bind(user);
    final SecurityDatabaseUser bound = currentUser();
    try {
      database.command("sql", command).close();
    } finally {
      final SecurityDatabaseUser after = currentUser();
      bind(null);
      assertThat(after).isSameAs(bound);
    }
  }

  private void readAs(final ServerSecurityUser user, final String type) {
    bind(user);
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type)) {
      while (rs.hasNext())
        rs.next();
      assertThat(currentUser().getName()).isEqualTo(user.getName());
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

  private long count(final String type) {
    return ((Number) single("SELECT count(@rid) AS n FROM " + type, "n")).longValue();
  }

  private Object single(final String query, final String property) {
    try (final ResultSet rs = database.query("sql", query)) {
      final Result row = rs.next();
      return row.getProperty(property);
    }
  }

  private LocalSchema schema() {
    return (LocalSchema) database.getSchema().getEmbedded();
  }

  private JSONObject trigger(final String name) {
    return schema().toJSON().getJSONObject("triggers").getJSONObject(name);
  }
}
