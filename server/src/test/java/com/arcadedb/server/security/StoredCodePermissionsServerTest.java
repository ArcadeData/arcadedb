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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.http.IdempotencyCache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The body of a JAVASCRIPT or JAVA trigger runs with the permissions of the creator of the trigger, the body of a js function with those
 * of its caller, and neither of them is the administrator of the server while it runs. LOAD CSV from a local file is the statement these
 * tests ask for: it takes the administrator.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class StoredCodePermissionsServerTest extends BaseGraphServerTest {
  private static final String   USER          = "code-creator";
  private static final String   GROUP         = "codeCreators";
  private static final String   PASSWORD      = "codecreator17";
  private static final String   CLUSTER_TOKEN = "test-cluster-secret-token";
  private static final String   REFUSED       = "is not allowed for user";
  private static final String[] ALL           = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

  @TempDir
  Path folder;

  private DatabaseInternal database;
  private ServerSecurity   security;
  private ServerSecurityUser root;
  private String           loadCsv;

  /** Notes whom the body of a JAVA trigger runs as. */
  public static class NotingTrigger implements JavaTrigger {
    static volatile String  user;
    static volatile Boolean administrator;

    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      note(database);
      return true;
    }

    @Override
    public boolean executeBeforeRead(final Database database, final RID rid) {
      note(database);
      return true;
    }

    private static void note(final Database database) {
      final SecurityDatabaseUser current = DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).getCurrentUser();
      user = current.getName();
      administrator = current.isServerAdministrator();
    }
  }

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createTypesAndUser() throws IOException {
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    root = security.getUser("root");
    for (final String type : List.of("Source", "Log", "Restricted"))
      database.command("sql", "CREATE DOCUMENT TYPE " + type).close();
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP,
        new JSONObject().put("access", new JSONArray().put("updateSchema").put("updateSecurity")).put("types",
            new JSONObject().put("*", access(ALL)).put("Restricted", access())));
    security.saveGroups();
    security.updateSchema(database);
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));

    final Path file = folder.resolve("rows.csv");
    Files.writeString(file, "one\ntwo\n");
    loadCsv = "LOAD CSV FROM \"file://" + file.toUri().getPath()
        + "\" AS row RETURN row[0] AS name";
    NotingTrigger.user = null;
    NotingTrigger.administrator = null;
  }

  @AfterEach
  void dropUser() {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_CLUSTER_TOKEN, "");
    bind(null);
    if (security.existsUser(USER))
      security.dropUser(USER);
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).remove(GROUP);
    security.saveGroups();
  }

  @Test
  void aScriptTriggerWritesWithThePermissionsOfItsCreator() {
    as(security.getUser(USER), scriptTrigger("Copy", "AFTER CREATE ON TYPE Source", "database.command(\"sql\", \"INSERT INTO Log SET name = 1\")"));
    // Who fires it needs no permission on what the body writes
    as(writer(), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Log")).isEqualTo(1);

    as(root, "DROP TRIGGER Copy");
    as(security.getUser(USER),
        scriptTrigger("Copy", "AFTER CREATE ON TYPE Source", "database.command(\"sql\", \"INSERT INTO Restricted SET name = 1\")"));
    assertThatThrownBy(() -> as(root, "INSERT INTO Source SET name = 'b'")).hasStackTraceContaining(USER)
        .hasStackTraceContaining("not allowed to create");
    assertThat(count("Restricted")).isZero();
    assertThat(count("Source")).isEqualTo(1);
  }

  @Test
  void aScriptTriggerReceivesARecordItsCreatorMayRead() {
    as(security.getUser(USER), scriptTrigger("T", "BEFORE CREATE ON TYPE Restricted", "true"));
    assertThatThrownBy(() -> as(root, "INSERT INTO Restricted SET name = 'a'")).hasStackTraceContaining(USER)
        .hasStackTraceContaining("not allowed to read");
  }

  @Test
  void whatARecordOfAScriptTriggerQueuesIsWrittenAsItsCreator() {
    as(root, "INSERT INTO Log SET name = 'total', n = 0");
    as(security.getUser(USER),
        scriptTrigger("U", "AFTER CREATE ON TYPE Source", "database.command(\"sql\", \"UPDATE Log SET n = n + 1\")"));
    as(writer(), "INSERT INTO Source SET name = 'a'");
    try (final ResultSet rs = database.query("sql", "SELECT n FROM Log")) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
  }

  @Test
  void aTriggerWhoseCreatorWasDroppedFailsTheEvent() {
    as(security.getUser(USER), scriptTrigger("T", "AFTER CREATE ON TYPE Source", "true"));
    security.dropUser(USER);
    assertThatThrownBy(() -> as(root, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining("trigger 'T'")
        .hasStackTraceContaining("creator '" + USER + "' does not exist any more");
    assertThat(count("Source")).isZero();
  }

  @Test
  void aTriggerWithNoCreatorRunsAsWhoFiresIt() {
    as(null, "CREATE TRIGGER J AFTER CREATE ON TYPE Source EXECUTE JAVA '" + NotingTrigger.class.getName() + "'");
    as(security.getUser(USER), "INSERT INTO Source SET name = 'a'");
    assertThat(NotingTrigger.user).isEqualTo(USER);
    as(root, "INSERT INTO Source SET name = 'a'");
    assertThat(NotingTrigger.user).isEqualTo("root");
    assertThat(NotingTrigger.administrator).isFalse();
  }

  @Test
  void aJavaTriggerIsNotTheServerAdministrator() {
    for (final String event : List.of("AFTER CREATE", "BEFORE READ")) {
      as(root, "CREATE TRIGGER J " + event + " ON TYPE Source EXECUTE JAVA '" + NotingTrigger.class.getName() + "'");
      as(root, "INSERT INTO Source SET name = 'a'");
      query(root, "sql", "SELECT FROM Source");
      assertThat(NotingTrigger.user).as(event).isEqualTo("root");
      assertThat(NotingTrigger.administrator).as(event).isFalse();
      NotingTrigger.administrator = null;
      as(root, "DROP TRIGGER J");
    }
  }

  @Test
  void aScriptTriggerIsNotTheServerAdministrator() {
    // The control: the same statement sent by the administrator
    assertThat(query(root, "opencypher", loadCsv)).isEqualTo(2);

    as(root, "INSERT INTO Source SET name = 'a'");
    final String script = "const rs = database.query(\"opencypher\", `" + loadCsv + "`); while (rs.hasNext()) rs.next(); true";
    for (final String event : List.of("AFTER READ", "BEFORE READ")) {
      as(root, scriptTrigger("T", event + " ON TYPE Source", script));
      assertThatThrownBy(() -> query(root, "sql", "SELECT FROM Source")).as(event).hasStackTraceContaining(REFUSED);
      database.getSchema().dropTrigger("T");
    }
    for (final String event : List.of("BEFORE CREATE", "AFTER CREATE")) {
      as(root, scriptTrigger("T", event + " ON TYPE Source", script));
      assertThatThrownBy(() -> as(root, "INSERT INTO Source SET name = 'b'")).as(event).hasStackTraceContaining(REFUSED);
      as(root, "DROP TRIGGER T");
    }

    // As it was before, once the body has ended
    assertThat(query(root, "opencypher", loadCsv)).isEqualTo(2);
  }

  @Test
  void whatStoredCodeFiresIsNotTheServerAdministratorEither() {
    as(root, "CREATE TRIGGER J AFTER CREATE ON TYPE Log EXECUTE JAVA '" + NotingTrigger.class.getName() + "'");
    as(root, "CREATE TRIGGER Q AFTER CREATE ON TYPE Restricted EXECUTE SQL 'INSERT INTO Log SET name = 1'");
    as(root, scriptTrigger("T", "AFTER CREATE ON TYPE Source", "database.command(\"sql\", \"INSERT INTO Restricted SET name = 1\")"));
    as(writer(), "INSERT INTO Source SET name = 'a'");
    assertThat(NotingTrigger.user).isEqualTo("root");
    assertThat(NotingTrigger.administrator).isFalse();
    assertThat(count("Log")).isEqualTo(1);
  }

  @Test
  void aFunctionRunsWithThePermissionsOfItsCallerAndIsNotTheServerAdministrator() {
    as(root, "DEFINE FUNCTION code.who 'return database.getCurrentUserName()' LANGUAGE js");
    as(root, "DEFINE FUNCTION code.write 'database.command(\"sql\", \"INSERT INTO Restricted SET name = 1\").close(); return 1' LANGUAGE js");
    as(root, "DEFINE FUNCTION code.rows 'const rs = database.query(\"opencypher\", `" + loadCsv
        + "`); let n = 0; while (rs.hasNext()) { rs.next(); n++; } return n' LANGUAGE js");

    assertThat(call(root, "who")).isEqualTo("root");
    assertThat(call(security.getUser(USER), "who")).isEqualTo(USER);
    assertThatThrownBy(() -> call(security.getUser(USER), "write")).hasStackTraceContaining("not allowed to create");
    assertThatThrownBy(() -> call(root, "rows")).hasStackTraceContaining(REFUSED);
  }

  @Test
  void aResultAFunctionReturnsUnreadIsComputedAsTheFunction() {
    as(root, "DEFINE FUNCTION code.result 'return database.query(\"opencypher\", `" + loadCsv + "`)' LANGUAGE js");
    bind(root);
    final SecurityDatabaseUser bound = currentUser();
    final Object result = database.getSchema().getFunction("code", "result").execute();
    assertThatThrownBy(() -> {
      while (((ResultSet) result).hasNext())
        ((ResultSet) result).next();
    }).hasStackTraceContaining(REFUSED);
    assertThat(currentUser()).isSameAs(bound);
  }

  @Test
  void whatAFunctionHandsToAnotherThreadIsNotTheServerAdministrator() {
    as(null, "CREATE TRIGGER J AFTER CREATE ON TYPE Log EXECUTE JAVA '" + NotingTrigger.class.getName() + "'");
    as(root, "DEFINE FUNCTION code.later 'database.async().command(\"sql\", \"INSERT INTO Log SET name = 1\", null); return 1' LANGUAGE js");
    call(root, "later");
    database.async().waitCompletion();
    assertThat(count("Log")).isEqualTo(1);
    assertThat(NotingTrigger.user).isEqualTo("root");
    assertThat(NotingTrigger.administrator).isFalse();
  }

  /** A follower forwards by name what a body runs there: the leader is told that stored code runs it. */
  @Test
  void aCommandForwardedForStoredCodeIsNotTheServerAdministrator() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_CLUSTER_TOKEN, CLUSTER_TOKEN);
    assertThat(forwarded(false).statusCode()).isEqualTo(200);

    final HttpResponse<String> answer = forwarded(true);
    assertThat(answer.statusCode()).isNotEqualTo(200);
    assertThat(answer.body()).contains(REFUSED);
  }

  /** The answer kept for a request of the administrator is not the answer to the same request made for stored code. */
  @Test
  void aForwardForStoredCodeIsNotAnsweredWithWhatAClientWasAnswered() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_CLUSTER_TOKEN, CLUSTER_TOKEN);
    assertThat(forwarded(false, "same-id").statusCode()).isEqualTo(200);
    assertThat(forwarded(true, "same-id").body()).contains(REFUSED);
    assertThat(forwarded(false, "same-id").statusCode()).isEqualTo(200);
  }

  /** A view with no creator that stored code refreshes with nobody there: what the refresh fires is a part of the code. */
  @Test
  void aRefreshStoredCodeMakesIsAPartOfIt() {
    as(null, "INSERT INTO Log SET name = 'a'");
    as(null, "CREATE MATERIALIZED VIEW Inner AS SELECT name FROM Log");
    as(root, "CREATE MATERIALIZED VIEW Outer AS SELECT name FROM Log");
    as(root, "CREATE TRIGGER Q AFTER CREATE ON TYPE Inner EXECUTE SQL 'INSERT INTO Restricted SET name = 1'");
    // The control: the same SQL trigger, fired by a refresh no code makes. A refresh updates the rows it finds: it takes one more record
    // in Log to create one
    final AtomicReference<Boolean> administrator = new AtomicReference<>();
    database.getSchema().getType("Restricted").getEvents()
        .registerListener((AfterRecordCreateListener) record -> administrator.set(currentUser().isServerAdministrator()));
    as(null, "INSERT INTO Log SET name = 'b'");
    database.getSchema().getMaterializedView("Inner").refresh();
    assertThat(administrator.getAndSet(null)).isTrue();

    as(root, scriptTrigger("T", "AFTER CREATE ON TYPE Outer", "database.getSchema().getMaterializedView(\"Inner\").refresh()"));
    as(null, "INSERT INTO Log SET name = 'c'");
    database.getSchema().getMaterializedView("Outer").refresh();
    assertThat(administrator.getAndSet(null)).isFalse();

    // And with the code started by a write nobody is bound to, rather than by a refresh
    as(root, scriptTrigger("W", "AFTER CREATE ON TYPE Source", "database.getSchema().getMaterializedView(\"Inner\").refresh()"));
    as(null, "INSERT INTO Log SET name = 'd'");
    as(null, "INSERT INTO Source SET name = 'd'");
    assertThat(administrator.get()).isFalse();
  }

  private HttpResponse<String> forwarded(final boolean storedCode) throws Exception {
    return forwarded(storedCode, null);
  }

  private HttpResponse<String> forwarded(final boolean storedCode, final String requestId) throws Exception {
    final HttpRequest.Builder request = PeerRequest.newRequest(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName()), false,
        StoredCodePermissionsServerTest.class, "testing", CLUSTER_TOKEN, "root").header("Content-Type", "application/json");
    if (storedCode)
      request.header(LeaderForwardContext.FORWARDED_STORED_CODE_HEADER, "true");
    if (requestId != null)
      request.header(IdempotencyCache.HEADER_REQUEST_ID, requestId);
    final String body = new JSONObject().put("language", "opencypher").put("command", loadCsv).toString();
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private static String scriptTrigger(final String name, final String event, final String script) {
    return "CREATE TRIGGER " + name + " " + event + " EXECUTE JAVASCRIPT '" + script + "'";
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

  private Object call(final ServerSecurityUser user, final String function) {
    bind(user);
    try {
      return database.getSchema().getFunction("code", function).execute();
    } finally {
      bind(null);
    }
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

  private int query(final ServerSecurityUser user, final String language, final String query) {
    bind(user);
    try (final ResultSet rs = database.query(language, query)) {
      int rows = 0;
      for (; rs.hasNext(); rows++)
        rs.next().toJSON();
      return rows;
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
    return database.countType(type, false);
  }
}
