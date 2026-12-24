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
package com.arcadedb.query;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A security group's {@code resultSetLimit} caps the rows a statement answers, and nothing it writes (issue #12888): an openCypher
 * {@code SET}, a Gremlin {@code property()} and a MongoDB {@code updateMany} reach every record they match. A SQL {@code UPDATE}
 * and {@code DELETE} used to take the quota as their LIMIT, so a user under a quota of 2 on a type of 40 records updated or
 * deleted 2 of them and was answered {@code count = 2}.
 */
class SqlWriteResultSetLimitTest {
  private static final String PATH    = "target/databases/SqlWriteResultSetLimitTest";
  private static final int    RECORDS = 40;
  private static final int    QUOTA   = 2;

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    // A SECURITY MANAGER, OR THE DATABASE READS NO QUOTA FROM THE CURRENT USER AT ALL
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();

    database = factory.create();
    database.command("sql", "CREATE VERTEX TYPE Item BUCKETS 4");
    database.transaction(() -> {
      for (int k = 1; k <= RECORDS; k++)
        database.newVertex("Item").set("k", k).save();
    });
  }

  @AfterEach
  void tearDown() {
    bindUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void anUpdateWritesEveryRecordItMatches() {
    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(() -> database.command("sql", "UPDATE Item SET touched = true WHERE k > 0"));
    assertThat(answer).hasSize(1);
    assertThat(answer.getFirst().<Number>getProperty("count").intValue()).isEqualTo(RECORDS);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(RECORDS);
  }

  @Test
  void aDeleteRemovesEveryRecordItMatches() {
    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(() -> database.command("sql", "DELETE FROM Item WHERE k > 10"));
    assertThat(answer).hasSize(1);
    assertThat(answer.getFirst().<Number>getProperty("count").intValue()).isEqualTo(RECORDS - 10);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item")).isEqualTo(10);
  }

  @Test
  void aDeleteVertexRemovesEveryVertexItMatches() {
    bindUser(quota(QUOTA));
    inTransaction(() -> database.command("sql", "DELETE VERTEX FROM Item WHERE k > 10"));

    bindUser(null);
    assertThat(countOf("SELECT FROM Item")).isEqualTo(10);
  }

  /** The rows a statement answers are capped, after every record is written. */
  @Test
  void anUpdateThatReturnsRecordsAnswersTheQuotaAndWritesEveryRecord() {
    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(() -> database.command("sql", "UPDATE Item SET touched = true RETURN AFTER WHERE k > 0"));
    assertThat(answer).hasSize(QUOTA);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(RECORDS);
  }

  @Test
  void aDeleteThatReturnsRecordsAnswersTheQuotaAndDeletesEveryRecord() {
    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(() -> database.command("sql", "DELETE FROM Item RETURN BEFORE WHERE k > 10"));
    assertThat(answer).hasSize(QUOTA);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item")).isEqualTo(10);
  }

  /** The rows past the quota are not held, so they do not count against the element cap of the operation: the statement is not refused for them. */
  @Test
  void aReturnedAnswerPastTheQuotaDoesNotCountAgainstTheElementCap() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
    bindUser(quota(QUOTA));

    final List<Result> updated = inTransaction(() -> database.command("sql", "UPDATE Item SET touched = true RETURN AFTER WHERE k > 0"));
    assertThat(updated).hasSize(QUOTA);
    final List<Result> deleted = inTransaction(() -> database.command("sql", "DELETE FROM Item RETURN BEFORE WHERE k > 10"));
    assertThat(deleted).hasSize(QUOTA);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(10);
    assertThat(countOf("SELECT FROM Item")).isEqualTo(10);
  }

  /** The LIMIT the statement itself carries is what it writes up to: the quota is not one. */
  @Test
  void aLimitOfTheStatementStaysInForce() {
    bindUser(quota(QUOTA));
    inTransaction(() -> database.command("sql", "UPDATE Item SET touched = true LIMIT 5"));

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(5);
  }

  @Test
  void aScriptStatementWritesEveryRecordItMatches() {
    bindUser(quota(QUOTA));
    inTransaction(() -> database.command("sqlscript", "UPDATE Item SET touched = true WHERE k > 0;"));
    inTransaction(() -> database.command("sqlscript", "DELETE FROM Item WHERE k > 30;"));

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(30);
    assertThat(countOf("SELECT FROM Item")).isEqualTo(30);
  }

  /** The last statement of a script answers the script's caller: its rows are capped, after every record is written. */
  @Test
  void aScriptStatementThatReturnsRecordsAnswersTheQuotaAndWritesEveryRecord() {
    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(
        () -> database.command("sqlscript", "UPDATE Item SET touched = true RETURN AFTER WHERE k > 0;"));
    assertThat(answer).hasSize(QUOTA);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(RECORDS);
  }

  /**
   * The quota used to become the LIMIT of the statement, and a delete from an index takes none: a user under a quota was refused
   * with "Cannot apply a LIMIT on a delete from index".
   */
  @Test
  void aDeleteFromAnIndexIsNotRefusedForALimitTheUserNeverWrote() {
    database.command("sql", "CREATE DOCUMENT TYPE Keyed BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Keyed.key INTEGER");
    database.command("sql", "CREATE INDEX ON Keyed (key) NOTUNIQUE");
    database.transaction(() -> {
      for (int k = 0; k < 10; k++)
        database.newDocument("Keyed").set("key", k).save();
    });
    final String indexName = database.getSchema().getType("Keyed").getAllIndexes(false).iterator().next().getIndexesOnBuckets()[0]
        .getName();

    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(() -> database.command("sql", "DELETE FROM INDEX:`" + indexName + "` WHERE key >= 0"));
    assertThat(answer).hasSize(1);
    assertThat(answer.getFirst().<Number>getProperty("count").intValue()).isEqualTo(10);
  }

  /**
   * The answer of a statement is capped where the answer of a SELECT is, so a script variable holds as many rows of an UPDATE as
   * it holds of a SELECT over the same records. Every record is written whatever the variable holds.
   */
  @Test
  void anUpdateAssignedToAScriptVariableAnswersTheRowsASelectDoes() {
    bindUser(quota(QUOTA));
    final List<Result> answer = inTransaction(() -> database.command("sqlscript", """
        LET $s = SELECT FROM Item WHERE k > 0;
        LET $u = UPDATE Item SET touched = true RETURN AFTER WHERE k > 0;
        RETURN { "selected": $s.size(), "updated": $u.size() };"""));
    assertThat(answer).hasSize(1);
    final Map<String, Object> sizes = answer.getFirst().getProperty("value");
    assertThat(sizes.get("updated")).isEqualTo(sizes.get("selected")).isEqualTo(QUOTA);

    bindUser(null);
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(RECORDS);
  }

  /**
   * A statement run as a part of one the quota already caps (the body of a function an openCypher statement calls) answers every
   * row to it: the outer statement caps what the user is answered.
   */
  @Test
  void anUpdateRunInsideACappedStatementAnswersEveryRow() {
    bindUser(quota(QUOTA));
    ProfiledLimitScope.enter();
    try {
      assertThat(inTransaction(() -> database.command("sql", "UPDATE Item SET touched = true RETURN AFTER WHERE k > 0"))).hasSize(RECORDS);
      assertThat(inTransaction(() -> database.command("sql", "DELETE FROM Item RETURN BEFORE WHERE k > 10"))).hasSize(RECORDS - 10);
    } finally {
      ProfiledLimitScope.exit();
    }
  }

  /** The statement cache hands one statement to every user: the cap on its answer belongs to the user, not to the text. */
  @Test
  void theCapOnAnAnswerBelongsToItsUserNotToTheStatementText() {
    final String update = "UPDATE Item SET touched = true RETURN AFTER WHERE k > 0";
    assertThat(inTransaction(() -> database.command("sql", update))).hasSize(RECORDS);

    bindUser(quota(QUOTA));
    assertThat(inTransaction(() -> database.command("sql", update))).hasSize(QUOTA);

    bindUser(null);
    assertThat(inTransaction(() -> database.command("sql", update))).hasSize(RECORDS);
  }

  /** What the same user reads is still capped: only the writes are out of the quota's reach. */
  @Test
  void aReadOfTheSameUserIsStillCapped() {
    bindUser(quota(QUOTA));
    inTransaction(() -> database.command("sql", "UPDATE Item SET touched = true WHERE k > 0"));
    assertThat(countOf("SELECT FROM Item WHERE touched = true")).isEqualTo(QUOTA);
  }

  private List<Result> inTransaction(final Supplier<ResultSet> statement) {
    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = statement.get()) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
    });
    return rows;
  }

  private int countOf(final String query) {
    int count = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }

  private void bindUser(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(user);
  }

  private static SecurityDatabaseUser quota(final long resultSetLimit) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "capped";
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
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return resultSetLimit;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
