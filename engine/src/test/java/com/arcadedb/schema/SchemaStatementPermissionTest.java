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
package com.arcadedb.schema;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema statements and builders require the permission to change the schema, {@code IF [NOT] EXISTS} included.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaStatementPermissionTest {
  private static final String PATH = "target/databases/SchemaStatementPermissionTest";

  private DatabaseFactory  factory;
  private DatabaseInternal database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = (DatabaseInternal) factory.create();
    database.command("sql", "CREATE DOCUMENT TYPE Payroll").close();
    database.command("sql", "CREATE DOCUMENT TYPE Book").close();
    database.command("sql", "CREATE VERTEX TYPE Person").close();
    database.transaction(() -> database.command("sql", "INSERT INTO Person SET name = 'one'").close());
    database.command("sql", "CREATE BUCKET archive").close();
    database.command("sql", "CREATE PROPERTY Payroll.salary INTEGER").close();
    database.command("sql", "CREATE INDEX ON Payroll (salary) NOTUNIQUE").close();
    database.command("sql", "CREATE TRIGGER audit AFTER UPDATE ON TYPE Payroll EXECUTE SQL 'SELECT true'").close();
    database.command("sql", "CREATE MATERIALIZED VIEW PayrollView AS SELECT FROM Payroll").close();
    database.command("sql", "CREATE TIMESERIES TYPE Metric TIMESTAMP ts FIELDS (v DOUBLE)").close();
    database.command("sql", "CREATE CONTINUOUS AGGREGATE Hourly AS "
        + "SELECT ts.timeBucket('1h', ts) AS hour, sum(v) AS total FROM Metric GROUP BY hour").close();
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen()) {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
    }
    factory.close();
  }

  @Test
  void triggerStatementsRequireTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "audit", "absent" }) {
      for (final String guard : new String[] { "", "IF NOT EXISTS" }) {
        final String create = "CREATE TRIGGER " + guard + " " + name + " BEFORE CREATE ON TYPE Book EXECUTE ";
        assertRefused("sql", create + "SQL 'SELECT true'", "update schema");
        assertRefused("sql", create + "JAVASCRIPT 'true'", "update schema");
      }
      for (final String guard : new String[] { "", "IF EXISTS" })
        assertRefused("sql", "DROP TRIGGER " + guard + " " + name, "update schema");
    }
  }

  @Test
  void scriptTriggerAlsoRequiresTheSecurityPermission() {
    bindUser(DATABASE_ACCESS.UPDATE_SCHEMA);

    for (final String name : new String[] { "audit", "absent" })
      assertRefused("sql", "CREATE TRIGGER IF NOT EXISTS " + name + " BEFORE CREATE ON TYPE Book EXECUTE JAVASCRIPT 'true'",
          "update security");
  }

  @Test
  void propertyStatementsRequireTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "salary", "absent" }) {
      assertRefused("sql", "CREATE PROPERTY Payroll." + name + " INTEGER", "update schema");
      assertRefused("sql", "CREATE PROPERTY Payroll." + name + " IF NOT EXISTS INTEGER", "update schema");
      assertRefused("sql", "DROP PROPERTY Payroll." + name, "update schema");
      assertRefused("sql", "DROP PROPERTY Payroll." + name + " IF EXISTS", "update schema");
      assertRefused("sql", "ALTER PROPERTY Payroll." + name + " MANDATORY false", "update schema");
    }
  }

  @Test
  void indexStatementsRequireTheSchemaPermission() {
    bindUser();

    for (final String property : new String[] { "salary", "absent" }) {
      assertRefused("sql", "CREATE INDEX ON Payroll (" + property + ") NOTUNIQUE", "update schema");
      assertRefused("sql", "CREATE INDEX IF NOT EXISTS ON Payroll (" + property + ") NOTUNIQUE", "update schema");
      assertRefused("sql", "DROP INDEX `Payroll[" + property + "]`", "update schema");
      assertRefused("sql", "DROP INDEX `Payroll[" + property + "]` IF EXISTS", "update schema");
    }
    assertRefused("sql", "DROP INDEX *", "update schema");
  }

  @Test
  void viewStatementsRequireTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "PayrollView", "absent" }) {
      for (final String guard : new String[] { "", "IF NOT EXISTS" })
        assertRefused("sql", "CREATE MATERIALIZED VIEW " + guard + " " + name + " AS SELECT FROM Payroll", "update schema");
      for (final String guard : new String[] { "", "IF EXISTS" })
        assertRefused("sql", "DROP MATERIALIZED VIEW " + guard + " " + name, "update schema");
    }

    for (final String name : new String[] { "Hourly", "absent" }) {
      for (final String guard : new String[] { "", "IF NOT EXISTS" })
        assertRefused("sql", "CREATE CONTINUOUS AGGREGATE " + guard + " " + name + " AS "
            + "SELECT ts.timeBucket('1h', ts) AS hour, sum(v) AS total FROM Metric GROUP BY hour", "update schema");
      for (final String guard : new String[] { "", "IF EXISTS" })
        assertRefused("sql", "DROP CONTINUOUS AGGREGATE " + guard + " " + name, "update schema");
    }
  }

  @Test
  void viewBuildersRequireTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "PayrollView", "absent" })
      assertThatThrownBy(() -> database.getSchema().buildMaterializedView().withName(name).withQuery("SELECT FROM Payroll")
          .withIgnoreIfExists(true).create()).as(name).isInstanceOf(SecurityException.class);

    for (final String name : new String[] { "Hourly", "absent" })
      assertThatThrownBy(() -> database.getSchema().buildContinuousAggregate().withName(name)
          .withQuery("SELECT ts.timeBucket('1h', ts) AS hour FROM Metric GROUP BY hour").withIgnoreIfExists(true).create())
          .as(name).isInstanceOf(SecurityException.class);
  }

  @Test
  void timeSeriesAlterRequiresTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "Metric", "Book", "Absent" })
      assertRefused("sql", "ALTER TIMESERIES TYPE " + name + " PRECISION MILLISECOND", "update schema");
  }

  @Test
  void typeStatementsRequireTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "Payroll", "Person", "Absent" }) {
      for (final String kind : new String[] { "DOCUMENT", "VERTEX", "EDGE" })
        for (final String guard : new String[] { "", "IF NOT EXISTS" })
          assertRefused("sql", "CREATE " + kind + " TYPE " + name + " " + guard, "update schema");
      for (final String guard : new String[] { "", "IF EXISTS" }) {
        assertRefused("sql", "DROP TYPE " + name + " " + guard, "update schema");
        assertRefused("sql", "DROP TYPE " + name + " " + guard + " UNSAFE", "update schema");
      }
      assertRefused("sql", "ALTER TYPE " + name + " CUSTOM owner = 'me'", "update schema");
    }
    for (final String superType : new String[] { "Payroll", "Absent" })
      assertRefused("sql", "CREATE DOCUMENT TYPE Invoice EXTENDS " + superType, "update schema");
  }

  @Test
  void timeSeriesTypeCreationRequiresTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "Metric", "Book", "Absent" })
      for (final String guard : new String[] { "", "IF NOT EXISTS" })
        assertRefused("sql", "CREATE TIMESERIES TYPE " + name + " " + guard + " TIMESTAMP ts FIELDS (v DOUBLE)", "update schema");
  }

  @Test
  void bucketStatementsRequireTheSchemaPermission() {
    bindUser();

    for (final String name : new String[] { "archive", "absent" }) {
      for (final String guard : new String[] { "", "IF NOT EXISTS" })
        assertRefused("sql", "CREATE BUCKET " + name + " " + guard, "update schema");
      for (final String guard : new String[] { "", "IF EXISTS" })
        assertRefused("sql", "DROP BUCKET " + name + " " + guard, "update schema");
    }
    for (final int id : new int[] { database.getSchema().getBucketByName("archive").getFileId(), 9999 })
      for (final String guard : new String[] { "", "IF EXISTS" })
        assertRefused("sql", "DROP BUCKET " + id + " " + guard, "update schema");
  }

  @Test
  void openCypherSchemaStatementsRequireTheSchemaPermission() {
    database.command("opencypher", "CREATE CONSTRAINT bookTitle FOR (n:Book) REQUIRE n.title IS UNIQUE").close();
    database.command("opencypher", "CREATE INDEX bookYear FOR (n:Book) ON (n.year)").close();
    bindUser();

    for (final String name : new String[] { "bookYear", "absent" }) {
      assertRefused("opencypher", "CREATE INDEX " + name + " IF NOT EXISTS FOR (n:Book) ON (n.year)", "update schema");
      assertRefused("opencypher", "DROP INDEX " + name, "update schema");
      assertRefused("opencypher", "DROP INDEX " + name + " IF EXISTS", "update schema");
    }
    for (final String name : new String[] { "bookTitle", "absent" }) {
      assertRefused("opencypher", "CREATE CONSTRAINT " + name + " IF NOT EXISTS FOR (n:Book) REQUIRE n.title IS UNIQUE",
          "update schema");
      assertRefused("opencypher", "DROP CONSTRAINT " + name, "update schema");
      assertRefused("opencypher", "DROP CONSTRAINT " + name + " IF EXISTS", "update schema");
    }
  }

  @Test
  void aUserWithTheSchemaPermissionIsAnsweredWhenThereIsNothingToDo() {
    bindUser(DATABASE_ACCESS.UPDATE_SCHEMA);

    assertFlag("CREATE TRIGGER IF NOT EXISTS audit BEFORE CREATE ON TYPE Book EXECUTE SQL 'SELECT true'", "created");
    assertFlag("DROP TRIGGER IF EXISTS absent", "dropped");
    assertFlag("CREATE PROPERTY Payroll.salary IF NOT EXISTS INTEGER", "created");
    assertFlag("DROP PROPERTY Payroll.absent IF EXISTS", "dropped");
    assertFlag("CREATE INDEX IF NOT EXISTS ON Payroll (salary) NOTUNIQUE", "created");
    assertFlag("CREATE MATERIALIZED VIEW IF NOT EXISTS PayrollView AS SELECT FROM Payroll", "created");
    assertFlag("DROP MATERIALIZED VIEW IF EXISTS absent", "dropped");
    assertFlag("DROP CONTINUOUS AGGREGATE IF EXISTS absent", "dropped");
    database.command("sql", "DROP INDEX `Payroll[absent]` IF EXISTS").close();
    assertFlag("CREATE DOCUMENT TYPE Payroll IF NOT EXISTS", "created");
    assertFlag("DROP TYPE Absent IF EXISTS", "dropped");
    assertFlag("CREATE TIMESERIES TYPE Metric IF NOT EXISTS TIMESTAMP ts FIELDS (v DOUBLE)", "created");
    assertFlag("CREATE BUCKET archive IF NOT EXISTS", "created");
    assertFlag("DROP BUCKET absent IF EXISTS", "dropped");
    database.command("opencypher", "DROP INDEX absent IF EXISTS").close();
  }

  private void assertFlag(final String statement, final String flag) {
    try (final ResultSet rows = database.command("sql", statement)) {
      assertThat(rows.next().<Boolean>getProperty(flag)).as(statement).isFalse();
    }
  }

  private void assertRefused(final String language, final String statement, final String permission) {
    assertThatThrownBy(() -> database.command(language, statement).close()).as(statement).isInstanceOf(SecurityException.class)
        .hasMessageContaining("not allowed to " + permission);
  }

  /** A user with every record permission and, on the database, only the ones given. */
  private void bindUser(final DATABASE_ACCESS... granted) {
    final Set<DATABASE_ACCESS> databaseAccess = Set.of(granted);
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return databaseAccess.contains(access);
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
    });
  }
}
