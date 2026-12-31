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
import com.arcadedb.schema.Type;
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
 * A default value that runs a query or a function keeps the name of its creator, and is evaluated with the permissions that user has at
 * that moment, whoever creates the record.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PropertyDefaultCreatorServerTest extends BaseGraphServerTest {
  private static final String   USER     = "default-creator";
  private static final String   GROUP    = "defaultCreators";
  private static final String   PASSWORD = "defaultcreator17";
  private static final String   QUERY    = "(SELECT name FROM Restricted LIMIT 1)";
  private static final String[] ALL      = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };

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
    for (final String type : List.of("Source", "Restricted"))
      database.command("sql", "CREATE VERTEX TYPE " + type).close();
    as(null, "INSERT INTO Restricted SET name = 'r'");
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
  void aQueryRunsWithThePermissionsItsCreatorHasNow() {
    asCreator("CREATE PROPERTY Source.note STRING (default " + QUERY + ")");
    assertThat(creatorOf("note")).isEqualTo(USER);

    for (final ServerSecurityUser inserting : new ServerSecurityUser[] { null, security.getUser("root") }) {
      assertThatThrownBy(() -> as(inserting, "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining("Source.note")
          .hasStackTraceContaining("User '" + USER + "' is not allowed to read");
      assertThat(count("Source")).isZero();
    }

    allowRestricted(true);
    as(writer(), "INSERT INTO Source SET name = 'a'");
    assertThat((String) single("SELECT note FROM Source", "note")).contains("r");

    allowRestricted(false);
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'b'")).hasStackTraceContaining(USER);
    // A record that has the property does not evaluate its default
    as(security.getUser("root"), "INSERT INTO Source SET name = 'b', note = 'mine'");
    assertThat(count("Source")).isEqualTo(2);
  }

  @Test
  void aStatementThatAppliesTheDefaultsAndADefaultSetLaterFollowTheSameRule() {
    as(null, "INSERT INTO Source SET name = 'a'");
    as(null, "CREATE PROPERTY Source.note STRING");
    asCreator("ALTER PROPERTY Source.note DEFAULT " + QUERY);
    assertThat(creatorOf("note")).isEqualTo(USER);
    assertThatThrownBy(() -> as(security.getUser("root"), "UPDATE Source SET name = 'b' APPLY DEFAULTS")).hasStackTraceContaining(USER);
    assertThat(single("SELECT note FROM Source", "note")).isNull();
  }

  @Test
  void aFunctionRunsWithThePermissionsOfTheCreatorOfTheDefault() {
    as(security.getUser("root"), "DEFINE FUNCTION lib.first \"SELECT name FROM Restricted\" LANGUAGE sql");
    asCreator("CREATE PROPERTY Source.note STRING (default `lib.first`())");
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER);
    assertThat(count("Source")).isZero();
  }

  @Test
  void whatTheDefaultWritesIsWrittenAsItsCreator() {
    asCreator("CREATE PROPERTY Source.note STRING (default (INSERT INTO Restricted SET name = 'w'))");
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'a'")).hasStackTraceContaining(USER);
    assertThat(count("Restricted")).isEqualTo(1);

    allowRestricted(true);
    as(writer(), "INSERT INTO Source SET name = 'a'");
    assertThat(count("Restricted")).isEqualTo(2);
  }

  @Test
  void aDefaultWhoseCreatorWasDroppedRefusesTheRecordUntilItIsSetAgain() {
    asCreator("CREATE PROPERTY Source.id STRING (default uuid())");
    asCreator("CREATE PROPERTY Source.fixed STRING (default 'f')");
    assertThat(creatorOf("fixed")).isNull();
    as(writer(), "INSERT INTO Source SET name = 'a'");

    security.dropUser(USER);
    assertThatThrownBy(() -> as(security.getUser("root"), "INSERT INTO Source SET name = 'b'")).hasStackTraceContaining("Source.id")
        .hasStackTraceContaining("creator '" + USER + "' does not exist any more. Set it again as another user");
    assertThat(count("Source")).isEqualTo(1);

    // The same text: only the creator changes
    as(security.getUser("root"), "ALTER PROPERTY Source.id DEFAULT uuid()");
    assertThat(creatorOf("id")).isEqualTo("root");
    as(security.getUser("root"), "INSERT INTO Source SET name = 'b'");
    assertThat(count("Source")).isEqualTo(2);
  }

  @Test
  void aDefaultWithNoCreatorIsEvaluatedAsWhoCreatesTheRecord() {
    as(null, "CREATE PROPERTY Source.note STRING (default " + QUERY + ")");
    assertThat(creatorOf("note")).isNull();
    as(security.getUser("root"), "INSERT INTO Source SET name = 'a'");
    assertThatThrownBy(() -> asCreator("INSERT INTO Source SET name = 'b'")).hasStackTraceContaining(USER);
    assertThat(count("Source")).isEqualTo(1);
  }

  @Test
  void aChangeOfTheTypeOfThePropertyByAnotherUserKeepsTheCreator() {
    asCreator("CREATE PROPERTY Source.n INTEGER (default abs(-1))");
    bind(security.getUser("root"));
    try {
      database.command("opencypher", "CREATE CONSTRAINT FOR (s:Source) REQUIRE s.n IS :: INTEGER").close();
    } finally {
      bind(null);
    }
    assertThat(database.getSchema().getType("Source").getProperty("n").getType()).isEqualTo(Type.LONG);
    assertThat(creatorOf("n")).isEqualTo(USER);
  }

  @Test
  void whoCreatesAPropertyFromADefinitionIsTheCreatorOfItsDefault() {
    bind(security.getUser(USER));
    try {
      database.getSchema().getType("Source").createProperty("note",
          new JSONObject().put("type", "STRING").put("default", QUERY).put("defaultCreator", "root"));
    } finally {
      bind(null);
    }
    assertThat(creatorOf("note")).isEqualTo(USER);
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

  private String creatorOf(final String property) {
    return database.getSchema().getType("Source").getProperty(property).toJSON().getString("defaultCreator", null);
  }
}
