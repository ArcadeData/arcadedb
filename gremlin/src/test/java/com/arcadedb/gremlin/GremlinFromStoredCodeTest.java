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
package com.arcadedb.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The capabilities Gremlin keeps for the server administrator are for the statements of the administrator: a trigger or a function that
 * runs for that user does not have them.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinFromStoredCodeTest {
  private static final String PATH    = "target/databases/GremlinFromStoredCodeTest";
  private static final String REFUSED = "reserved to the server administrator";

  private DatabaseFactory factory;
  private Database        database;
  private File            target;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(new SecurityManager() {
      @Override
      public void updateSchema(final DatabaseInternal database) {
        // NOTHING TO UPDATE
      }

      @Override
      public SecurityDatabaseUser getDatabaseUser(final DatabaseInternal database, final String name) {
        return user(name);
      }
    });
    if (factory.exists())
      factory.open().drop();

    target = new File("target/GremlinFromStoredCodeTest.xml").getAbsoluteFile();
    target.delete();
    database = factory.create();
    database.command("sql", "CREATE VERTEX TYPE Item");
    database.transaction(() -> database.newVertex("Item").set("k", 1).save());
    bindUser(user("root"));
  }

  @AfterEach
  void tearDown() {
    GlobalConfiguration.GREMLIN_ENGINE.reset();
    bindUser(null);
    target.delete();
    database.drop();
    factory.close();
  }

  @Test
  void theAdministratorStillHasThem() {
    assertThat(read(database.command("gremlin", io()))).isZero();
    assertThat(target).exists();
    GlobalConfiguration.GREMLIN_ENGINE.setValue("groovy");
    assertThat(read(database.command("gremlin", "g.V().count()"))).isEqualTo(1);
  }

  @Test
  void aTriggerDoesNotHaveThem() {
    database.command("sql", "CREATE TRIGGER T AFTER READ ON TYPE Item EXECUTE JAVASCRIPT '" + script(io()) + ".hasNext(); true'").close();
    assertThatThrownBy(() -> read(database.query("sql", "SELECT FROM Item"))).hasStackTraceContaining(REFUSED);
    assertThat(target).doesNotExist();

    GlobalConfiguration.GREMLIN_ENGINE.setValue("groovy");
    database.command("sql", "DROP TRIGGER T").close();
    database.command("sql", "CREATE TRIGGER T AFTER READ ON TYPE Item EXECUTE JAVASCRIPT '" + script("1 + 1") + "; true'").close();
    assertThatThrownBy(() -> read(database.query("sql", "SELECT FROM Item"))).hasStackTraceContaining(REFUSED);
  }

  @Test
  void aFunctionDoesNotHaveThem() {
    GlobalConfiguration.GREMLIN_ENGINE.setValue("groovy");
    database.command("sql", "DEFINE FUNCTION code.run '" + script("1 + 1") + "; return 1' LANGUAGE js").close();
    assertThatThrownBy(() -> read(database.query("sql", "SELECT `code.run`()"))).hasStackTraceContaining(REFUSED);
  }

  /** The traversal of a statement runs while its result is read: who executes the statement is asked for the permission too. */
  @Test
  void aResultLeftUnreadIsCheckedWhenTheStatementIsExecuted() {
    database.command("sql", "DEFINE FUNCTION code.dump 'return " + script(io()) + "' LANGUAGE js").close();
    assertThatThrownBy(() -> database.getSchema().getFunction("code", "dump").execute()).hasStackTraceContaining(REFUSED);

    bindUser(user("alice"));
    assertThatThrownBy(() -> database.command("gremlin", io())).hasStackTraceContaining(REFUSED);
    assertThat(target).doesNotExist();
  }

  private String io() {
    return "g.io(\"" + target.getPath().replace('\\', '/') + "\").write()";
  }

  private static String script(final String gremlin) {
    return "database.command(\"gremlin\", `" + gremlin + "`)";
  }

  private static int read(final ResultSet result) {
    int rows = 0;
    try (result) {
      for (; result.hasNext(); rows++)
        result.next();
    }
    return rows;
  }

  private void bindUser(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  /** May do everything on the database, and administers the server when it is root. */
  private static SecurityDatabaseUser user(final String name) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return name;
      }

      @Override
      public boolean isServerAdministrator() {
        return "root".equals(name);
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
