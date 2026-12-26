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
package com.arcadedb.remote;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15135: the server creates a database whose name holds a space, a quote, a '#', ';' or a '%', and the Java remote
 * client could not reach it. A space or a quote made the request URL invalid, '#' and ';' ended the path early, so the request
 * went to the database named by what came before them, and a name that reads as an escape ("x%20y") was decoded by the server into
 * another name ("x y").
 * <p>
 * End to end against a real server: each name is created, written through a remote transaction and read back embedded, with the
 * databases the old URL would have reached standing next to it and staying untouched.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15135RemoteDatabaseNameIT extends BaseGraphServerTest {
  // No '?' here: the commands that create a database refuse one in its name (issue #14612). The client encodes it (%3F) like the
  // others, and the server reads it back as part of the name (issue #15562, Issue15562EncodedQuestionMarkInPathTest).
  private static final String[] NAMES  = { "a b", "q\"q", "a#b", "a;b", "x%20y", "a+b", "ünï" };
  // What the unencoded URL named instead: the path cut at '#' or ';', and "x%20y" decoded
  private static final String[] DECOYS = { "a", "x y" };

  private final List<String> created = new ArrayList<>();

  @Override
  protected boolean isCreateDatabases() {
    return false;
  }

  @Test
  void aDatabaseWithASpecialCharacterInItsNameIsReachedByTheRemoteClient() {
    final RemoteServer admin = new RemoteServer("127.0.0.1", getServerHttpPort(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    try {
      for (final String decoy : DECOYS)
        create(admin, decoy);

      for (final String name : NAMES) {
        // A database is a directory of that name, and Windows refuses a double quote in a file name
        if (File.separatorChar == '\\' && name.indexOf('"') > -1)
          continue;

        assertThat(admin.exists(name)).as("'%s' before it is created", name).isFalse();
        create(admin, name);
        assertThat(admin.exists(name)).as("'%s' once created", name).isTrue();

        final RemoteDatabase db = new RemoteDatabase("127.0.0.1", getServerHttpPort(), name, "root", DEFAULT_PASSWORD_FOR_TESTS);
        try {
          db.command("sql", "CREATE DOCUMENT TYPE D15135");
          db.transaction(() -> db.command("sql", "INSERT INTO D15135 SET name = ?", name));
          db.begin();
          db.command("sql", "INSERT INTO D15135 SET name = 'rolled back'");
          db.rollback();

          assertThat(db.countType("D15135", true)).as("records in '%s', read remotely", name).isEqualTo(1L);
          try (final ResultSet streamed = db.queryStream("sql", "SELECT name FROM D15135")) {
            assertThat(streamed.next().<String>getProperty("name")).isEqualTo(name);
          }
        } finally {
          db.close();
        }

        // The database of that name is the one that was written, not a neighbour the path happened to spell
        final Database embedded = getServer(0).getDatabaseForOperator(name);
        assertThat(embedded.countType("D15135", true)).as("records in '%s', read embedded", name).isEqualTo(1L);
      }

      for (final String decoy : DECOYS)
        assertThat(getServer(0).getDatabaseForOperator(decoy).getSchema().existsType("D15135")).as(
            "the database '%s' received a request meant for another one", decoy).isFalse();
    } finally {
      admin.close();
    }
  }

  private void create(final RemoteServer admin, final String name) {
    admin.create(name);
    created.add(name);
  }

  @AfterEach
  @Override
  public void endTest() {
    try {
      final RemoteServer admin = new RemoteServer("127.0.0.1", getServerHttpPort(), "root", DEFAULT_PASSWORD_FOR_TESTS);
      try {
        for (final String name : created)
          if (admin.exists(name))
            admin.drop(name);
      } finally {
        admin.close();
      }
    } finally {
      super.endTest();
    }
  }
}
