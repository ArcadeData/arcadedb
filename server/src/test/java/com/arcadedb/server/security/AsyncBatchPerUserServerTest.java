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
import com.arcadedb.database.RID;
import com.arcadedb.database.async.AsyncResultsetCallback;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two users of the server whose asynchronous commands run on the same worker: each gets the answers it would get alone.
 */
class AsyncBatchPerUserServerTest extends BaseGraphServerTest {
  private static final String WRITER = "batch-writer";
  private static final String OTHER  = "batch-other";
  private static final String GROUP  = "batchOthers";

  private final List<Exception> writerErrors = new CopyOnWriteArrayList<>();
  private final List<Exception> otherErrors  = new CopyOnWriteArrayList<>();

  private DatabaseInternal database;
  private ServerSecurity   security;
  private RID              rid;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void createTypesAndUsers() {
    database = (DatabaseInternal) getServerDatabase(0, getDatabaseName());
    security = getServer(0).getSecurity();
    database.async().setParallelLevel(1);
    database.command("sql", "CREATE DOCUMENT TYPE Notes").close();
    database.command("sql", "CREATE DOCUMENT TYPE Restricted").close();
    database.transaction(() -> rid = database.newDocument("Restricted").set("n", 1).save().getIdentity());
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).put(GROUP, new JSONObject().put("access", new JSONArray())
        .put("types", new JSONObject().put("*", access("createRecord", "readRecord")).put("Restricted", access())));
    security.saveGroups();
    security.updateSchema(database);
    createUser(WRITER, "admin");
    createUser(OTHER, GROUP);
  }

  @AfterEach
  void dropUsers() {
    bind(null);
    for (final String user : List.of(WRITER, OTHER))
      if (security.existsUser(user))
        security.dropUser(user);
    ServerSecurityTestAccess.databaseGroups(security, getDatabaseName()).remove(GROUP);
    security.saveGroups();
  }

  @Test
  void theCommandsOfTwoUsersAreCheckedOneByOne() {
    submit(WRITER, "UPDATE Restricted SET n = 2", writerErrors);
    submit(OTHER, "INSERT INTO Notes FROM SELECT FROM " + rid, otherErrors);
    bind(null);
    database.async().waitCompletion();

    assertThat(database.countType("Notes", true)).isZero();
    assertThat(otherErrors).hasSize(1);
    assertThat(otherErrors.getFirst()).hasStackTraceContaining("SecurityException");
    assertThat(writerErrors).isEmpty();
    database.transaction(() -> assertThat(rid.asDocument().getInteger("n")).isEqualTo(2));
  }

  @Test
  void aRefusedCommandLeavesTheWritesOfAnotherUser() {
    for (int i = 0; i < 10; i++)
      submit(WRITER, "INSERT INTO Restricted SET n = 3", writerErrors);
    submit(OTHER, "INSERT INTO Restricted SET n = 4", otherErrors);
    bind(null);
    database.async().waitCompletion();

    assertThat(otherErrors).hasSize(1);
    assertThat(writerErrors).isEmpty();
    assertThat(database.countType("Restricted", true)).isEqualTo(11);
  }

  private void submit(final String user, final String command, final List<Exception> errors) {
    bind(user);
    database.async().command("sql", command, new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
      }

      @Override
      public void onError(final Exception exception) {
        errors.add(exception);
      }
    });
  }

  private void createUser(final String name, final String group) {
    security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword("batchperuser17"))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(group))));
  }

  private void bind(final String user) {
    final DatabaseContext.DatabaseContextTL existing = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final DatabaseContext.DatabaseContextTL context = existing != null ? existing : DatabaseContext.INSTANCE.init(database);
    context.setCurrentUser(user != null ? security.getUser(user).getDatabaseUser(database) : null);
  }

  private static JSONObject access(final String... names) {
    return new JSONObject().put("access", new JSONArray(List.of(names)));
  }
}
