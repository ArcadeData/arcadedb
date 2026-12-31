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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A user-defined function and its library keep the name of their creator: replacing or deleting one is for its creator, or for a user
 * who may update the security.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FunctionCreatorServerTest extends BaseGraphServerTest {
  private static final String ALICE    = "function-creator-a";
  private static final String BOB      = "function-creator-b";
  private static final String GROUP    = "functionCreators";
  private static final String PASSWORD = "functioncreator17";

  private DatabaseInternal database;
  private ServerSecurity   security;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createUsers() {
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP,
        new JSONObject().put("access", new JSONArray().put("updateSchema")).put("types",
            new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))));
    security.saveGroups();
    for (final String user : new String[] { ALICE, BOB })
      security.createUser(new JSONObject().put("name", user).put("password", security.encodePassword(PASSWORD))
          .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
  }

  @AfterEach
  void dropUsers() {
    for (final String user : new String[] { ALICE, BOB })
      if (security.existsUser(user))
        security.dropUser(user);
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).remove(GROUP);
    security.saveGroups();
  }

  @Test
  void theCreatorOfAFunctionAndOfItsLibraryIsRecorded() {
    define(ALICE, "lib.a", 1);
    define(BOB, "lib.b", 2);
    final JSONObject library = library("lib");
    assertThat(library.getString("creator")).isEqualTo(ALICE);
    assertThat(library.getJSONObject("functions").getJSONObject("a").getString("creator")).isEqualTo(ALICE);
    assertThat(library.getJSONObject("functions").getJSONObject("b").getString("creator")).isEqualTo(BOB);

    schema().restoreSchemaMembersFromJSON(schema().toJSON(), LocalSchema.SchemaMemberSource.SCHEMA_FILE);
    assertThat(library("lib").toMap()).isEqualTo(library.toMap());
  }

  @Test
  void aFunctionIsReplacedByItsCreatorOrByWhoMayUpdateTheSecurity() {
    define("root", "lib.r", 1);
    define(ALICE, "lib.a", 1);

    refused(BOB, "DELETE FUNCTION lib.a", "lib.a");
    refused(ALICE, "DELETE FUNCTION lib.r", "lib.r");
    assertThatThrownBy(() -> define(BOB, "lib.a", 2)).hasMessageContaining("already defined");
    assertThat(call("lib.a")).isEqualTo(1);
    assertThat(call("lib.r")).isEqualTo(1);
    assertThat(creatorOf("lib", "a")).isEqualTo(ALICE);

    as(ALICE, "DELETE FUNCTION lib.a");
    define(ALICE, "lib.a", 2);
    assertThat(call("lib.a")).isEqualTo(2);

    as("root", "DELETE FUNCTION lib.a");
    define("root", "lib.a", 3);
    assertThat(call("lib.a")).isEqualTo(3);
    refused(ALICE, "DELETE FUNCTION lib.a", "lib.a");

    // Nothing to delete, nothing to refuse
    as(BOB, "DELETE FUNCTION lib.none");
  }

  @Test
  void aCypherFunctionIsReplacedByItsCreatorToo() {
    as(ALICE, "DEFINE FUNCTION cy.a \"RETURN 1 AS r\" LANGUAGE opencypher");
    refused(BOB, "DELETE FUNCTION cy.a", "cy.a");
    as(ALICE, "DELETE FUNCTION cy.a");
    assertThat(schema().getFunctionLibrary("cy").hasFunction("a")).isFalse();
  }

  @Test
  void aFunctionWithNoCreatorRecordedNeedsThePermissionOnTheSecurity() {
    // Defined with no user bound, and read from a document of a version that does not record it
    define(null, "lib.n", 1);
    define(ALICE, "lib.a", 1);
    final JSONObject document = schema().toJSON();
    LocalSchema.removeFunctionCreators(document);
    schema().restoreSchemaMembersFromJSON(document, LocalSchema.SchemaMemberSource.SCHEMA_FILE);

    refused(ALICE, "DELETE FUNCTION lib.n", "lib.n");
    refused(ALICE, "DELETE FUNCTION lib.a", "lib.a");
    as("root", "DELETE FUNCTION lib.n");
    as(null, "DELETE FUNCTION lib.a");
    assertThat(library("lib").getJSONObject("functions").isEmpty()).isTrue();
  }

  @Test
  void aLibraryIsRemovedByTheCreatorOfAllItHolds() {
    define(ALICE, "lib.a", 1);
    define(BOB, "lib.b", 2);
    for (final String user : new String[] { ALICE, BOB })
      assertThatThrownBy(() -> removeLibrary(user, "lib")).isInstanceOf(SecurityException.class).hasMessageContaining(user);
    assertThat(schema().hasFunctionLibrary("lib")).isTrue();

    as(BOB, "DELETE FUNCTION lib.b");
    assertThatThrownBy(() -> removeLibrary(BOB, "lib")).isInstanceOf(SecurityException.class);
    removeLibrary(ALICE, "lib");
    assertThat(schema().hasFunctionLibrary("lib")).isFalse();

    define(ALICE, "lib.a", 1);
    removeLibrary("root", "lib");
    assertThat(schema().hasFunctionLibrary("lib")).isFalse();
  }

  @Test
  void whoImportsAFunctionIsItsCreator() {
    define("root", "lib.f", 1);
    final JSONObject file = schema().toJSON();
    removeLibrary("root", "lib");

    assertThat(importAs(ALICE, file)).isZero();
    assertThat(library("lib").getString("creator")).isEqualTo(ALICE);
    assertThat(creatorOf("lib", "f")).isEqualTo(ALICE);
    as(ALICE, "DELETE FUNCTION lib.f");
  }

  @Test
  void anImportReplacesALibraryOfTheImporterOnly() {
    define(ALICE, "lib.f", 2);
    final JSONObject file = schema().toJSON();
    removeLibrary(ALICE, "lib");
    define("root", "lib.f", 1);

    assertThat(importAs(ALICE, file)).isEqualTo(1);
    assertThat(call("lib.f")).isEqualTo(1);
    assertThat(creatorOf("lib", "f")).isEqualTo("root");

    assertThat(importAs("root", file)).isZero();
    assertThat(call("lib.f")).isEqualTo(2);
    assertThat(creatorOf("lib", "f")).isEqualTo("root");
  }

  private int importAs(final String user, final JSONObject file) {
    final JSONObject functions = new JSONObject().put("functions", file.getJSONObject("functions"));
    bind(user);
    try {
      return schema().restoreSchemaMembersFromJSON(functions, LocalSchema.SchemaMemberSource.IMPORTED_FILE);
    } finally {
      bind(null);
    }
  }

  private void removeLibrary(final String user, final String name) {
    bind(user);
    try {
      schema().unregisterFunctionLibrary(name);
    } finally {
      bind(null);
    }
  }

  private void define(final String user, final String function, final int value) {
    as(user, "DEFINE FUNCTION " + function + " \"SELECT " + value + " AS r\" LANGUAGE sql");
  }

  private int call(final String function) {
    try (final ResultSet rs = database.query("sql", "SELECT `" + function + "`() AS r")) {
      return rs.next().<Number>getProperty("r").intValue();
    }
  }

  private void refused(final String user, final String command, final String function) {
    assertThatThrownBy(() -> as(user, command)).isInstanceOf(SecurityException.class).hasMessageContaining(user)
        .hasMessageContaining(function);
  }

  private void as(final String user, final String command) {
    bind(user);
    try {
      database.command("sql", command).close();
    } finally {
      bind(null);
    }
  }

  private void bind(final String user) {
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null)
      context = DatabaseContext.INSTANCE.init(database);
    context.setCurrentUser(user != null ? security.getUser(user).getDatabaseUser(database) : null);
  }

  private LocalSchema schema() {
    return (LocalSchema) database.getSchema().getEmbedded();
  }

  private JSONObject library(final String name) {
    return schema().toJSON().getJSONObject("functions").getJSONObject(name);
  }

  private String creatorOf(final String library, final String function) {
    return library(library).getJSONObject("functions").getJSONObject(function).getString("creator");
  }
}
