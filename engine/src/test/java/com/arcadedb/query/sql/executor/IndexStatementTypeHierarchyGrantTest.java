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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityDatabaseUser.ACCESS;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The index a type declares holds the entries of that type and of every type under it, each with grants of its own. A statement
 * that answers from the entries, or removes them, without loading any record asks the grant of every type whose entries it works
 * on.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class IndexStatementTypeHierarchyGrantTest {
  private static final String PATH  = "target/databases/IndexStatementTypeHierarchyGrantTest";
  private static final String INDEX = "INDEX:`Parent[code]`";

  /** Every shape of condition an index target takes, with keys of both types and a key of none. */
  private static final List<String> CONDITIONS = List.of("", " WHERE key > ''", " WHERE key < 'zzz'",
      " WHERE key BETWEEN 'a' AND 'z'", " WHERE key IN ['child', 'parent']", " WHERE key = 'child'", " WHERE key = 'parent'",
      " WHERE key = 'missing'");

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();

    database = factory.create();

    database.command("sql", "CREATE DOCUMENT TYPE Parent");
    database.command("sql", "CREATE PROPERTY Parent.code STRING");
    database.command("sql", "CREATE INDEX ON Parent (code) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent");
    database.command("sql", "CREATE DOCUMENT TYPE Sibling EXTENDS Parent");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Parent SET code = 'parent'");
      database.command("sql", "INSERT INTO Child SET code = 'child'");
      database.command("sql", "INSERT INTO Sibling SET code = 'sibling'");
    });
  }

  @AfterEach
  void tearDown() {
    unbindUser();
    database.drop();
    factory.close();
  }

  @Test
  void indexTargetAsksTheReadGrantOfEveryTypeInTheIndex() {
    bindUserWithout("Child", ACCESS.READ_RECORD);

    for (final String condition : CONDITIONS)
      assertThatThrownBy(() -> rows("SELECT FROM " + INDEX + condition)).as("SELECT FROM " + INDEX + condition)
          .isInstanceOf(SecurityException.class);
  }

  /** The plan of the first execution is cached and copied for the next one. */
  @Test
  void aCachedPlanAsksTheGrantsOfTheUserRunningIt() {
    final String query = "SELECT FROM " + INDEX + " WHERE key > ''";
    assertThat(rows(query)).hasSize(3);

    bindUserWithout("Child", ACCESS.READ_RECORD);

    assertThatThrownBy(() -> rows(query)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rows(query)).isInstanceOf(SecurityException.class);
  }

  @Test
  void indexCountAsksTheReadGrantOfEveryTypeInTheIndex() {
    bindUserWithout("Child", ACCESS.READ_RECORD);

    assertThatThrownBy(() -> rows("SELECT count(*) AS entries FROM " + INDEX)).isInstanceOf(SecurityException.class);
  }

  @Test
  void indexTargetDeleteAsksTheDeleteGrantOfEveryTypeInTheIndex() {
    bindUserWithout("Child", ACCESS.DELETE_RECORD);

    for (final String condition : CONDITIONS)
      if (!condition.isEmpty() && !condition.contains(" IN "))
        assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM " + INDEX + condition)))
            .as("DELETE FROM " + INDEX + condition).isInstanceOf(SecurityException.class);

    unbindUser();
    assertThat(rows("SELECT FROM " + INDEX)).as("every entry is still there").hasSize(3);
    assertThat(rows("SELECT FROM Child WHERE code = 'child'")).hasSize(1);
  }

  @Test
  void maxMinFromIndexAsksTheReadGrantOfEveryTypeItReads() {
    assertThat(explain("SELECT max(code) FROM Parent")).contains("MAX FROM INDEX");
    assertThat(explain("SELECT min(code) FROM Child")).contains("MIN FROM INDEX");

    bindUserWithout("Child", ACCESS.READ_RECORD);

    for (final String query : List.of("SELECT min(code) AS code FROM Child", "SELECT max(code) AS code FROM Child",
        "SELECT min(code) AS code FROM Parent", "SELECT max(code) AS code FROM Parent"))
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(SecurityException.class);

    // The same index answers for a type whose entries the user may read
    assertThat(rows("SELECT min(code) AS code FROM Sibling").getFirst().<String>getProperty("code")).isEqualTo("sibling");
  }

  /** Several aggregates in one row are each read from the index: every one of them asks the grants (issue #12284). */
  @Test
  void maxMinAndCountTogetherAskTheReadGrantOfEveryTypeTheyRead() {
    assertThat(explain("SELECT min(code), max(code) FROM Parent")).contains("MIN FROM INDEX").contains("MAX FROM INDEX");
    assertThat(explain("SELECT count(*), max(code) FROM Child")).contains("COUNT FROM TYPE").contains("MAX FROM INDEX");
    // planned, and cached, by a user with every grant
    assertThat(rows("SELECT min(code) AS lo, max(code) AS hi FROM Parent")).hasSize(1);

    bindUserWithout("Child", ACCESS.READ_RECORD);

    for (final String query : List.of("SELECT min(code) AS lo, max(code) AS hi FROM Parent",
        "SELECT min(code) AS lo, max(code) AS hi FROM Child", "SELECT count(*) AS n, max(code) AS hi FROM Child",
        "SELECT count(*) AS n, min(code) AS lo, max(code) AS hi FROM Parent"))
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(SecurityException.class);

    // The same index answers for a type whose entries the user may read
    final Result sibling = rows("SELECT min(code) AS lo, max(code) AS hi, count(*) AS n FROM Sibling").getFirst();
    assertThat(sibling.<String>getProperty("lo")).isEqualTo("sibling");
    assertThat(sibling.<String>getProperty("hi")).isEqualTo("sibling");
    assertThat(sibling.<Long>getProperty("n")).isEqualTo(1L);
  }

  @Test
  void aTypeAddedUnderTheIndexedTypeLaterIsAskedToo() {
    database.command("sql", "CREATE DOCUMENT TYPE Linked");
    database.command("sql", "ALTER TYPE Linked SUPERTYPE +Parent");
    database.transaction(() -> database.command("sql", "INSERT INTO Linked SET code = 'linked'"));
    assertThat(rows("SELECT FROM " + INDEX)).hasSize(4);

    bindUserWithout("Linked", ACCESS.READ_RECORD, ACCESS.DELETE_RECORD);

    assertThatThrownBy(() -> rows("SELECT FROM " + INDEX)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rows("SELECT count(*) FROM " + INDEX)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rows("SELECT max(code) FROM Parent")).isInstanceOf(SecurityException.class);
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "DELETE FROM " + INDEX + " WHERE key = 'linked'")))
        .isInstanceOf(SecurityException.class);
  }

  /** A reload of the schema binds the index of each bucket again, to the type that owns the bucket. */
  @Test
  void theGrantsAreTheSameAfterReopeningTheDatabase() {
    database.close();
    database = factory.open();

    final List<String> childIndexes = bucketIndexesOf("Child");
    assertThat(childIndexes).isNotEmpty();

    bindUserWithout("Child", ACCESS.READ_RECORD);

    assertThatThrownBy(() -> rows("SELECT FROM " + INDEX)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rows("SELECT count(*) FROM " + INDEX)).isInstanceOf(SecurityException.class);
    assertThatThrownBy(() -> rows("SELECT max(code) FROM Parent")).isInstanceOf(SecurityException.class);
    for (final String bucketIndex : childIndexes)
      assertThatThrownBy(() -> rows("SELECT FROM INDEX:`" + bucketIndex + "`")).as(bucketIndex)
          .isInstanceOf(SecurityException.class);
  }

  /** An indexed WHERE loads each record it answers, through the record's own bucket. */
  @Test
  void anIndexedWhereStillAnswersTheRecordsTheUserMayRead() {
    bindUserWithout("Child", ACCESS.READ_RECORD, ACCESS.DELETE_RECORD);

    assertThat(rows("SELECT FROM Parent WHERE code = 'parent'")).hasSize(1);
    assertThat(rows("SELECT FROM Parent WHERE code = 'sibling'")).hasSize(1);
    assertThat(rows("SELECT FROM Sibling WHERE code > ''")).hasSize(1);
  }

  @Test
  void aUserWithEveryGrantRunsAllTheStatements() {
    bindUserWithout("Child");

    assertThat(rows("SELECT FROM " + INDEX)).hasSize(3);
    assertThat(rows("SELECT count(*) AS entries FROM " + INDEX).getFirst().<Long>getProperty("entries")).isEqualTo(3L);
    assertThat(rows("SELECT min(code) AS code FROM Parent").getFirst().<String>getProperty("code")).isEqualTo("child");
    assertThat(rows("SELECT max(code) AS code FROM Parent").getFirst().<String>getProperty("code")).isEqualTo("sibling");

    database.transaction(() -> database.command("sql", "DELETE FROM " + INDEX + " WHERE key = 'child'"));
    assertThat(rows("SELECT FROM " + INDEX)).hasSize(2);
  }

  private List<Result> rows(final String query) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("sql", query)) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    return rows;
  }

  private String explain(final String query) {
    return database.query("sql", "EXPLAIN " + query).getExecutionPlan().orElseThrow().prettyPrint(0, 2);
  }

  private List<String> bucketIndexesOf(final String typeName) {
    final List<Integer> bucketIds = database.getSchema().getType(typeName).getBucketIds(false);
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Parent[code]");

    final List<String> names = new ArrayList<>();
    for (final IndexInternal onBucket : index.getIndexesOnBuckets())
      if (bucketIds.contains(onBucket.getAssociatedBucketId()))
        names.add(onBucket.getName());
    return names;
  }

  private void unbindUser() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }

  /** Binds a user holding every grant on every type, except {@code missing} on {@code typeName}. */
  private void bindUserWithout(final String typeName, final ACCESS... missing) {
    final Set<Integer> bucketIds = new HashSet<>(database.getSchema().getType(typeName).getBucketIds(false));
    final Set<ACCESS> missingAccess = new HashSet<>(Arrays.asList(missing));

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !bucketIds.contains(fileId) || !missingAccess.contains(access);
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
