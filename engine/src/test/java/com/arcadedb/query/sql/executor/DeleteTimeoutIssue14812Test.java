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

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.DeleteStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14812: {@code DELETE ... TIMEOUT <ms> [EXCEPTION | RETURN]} is documented, but the grammar refused it as a syntax error.
 * It bounds the statement as it does for UPDATE.
 */
class DeleteTimeoutIssue14812Test extends TestHelper {

  @Test
  void theClauseIsParsedAndRenderedWhereTheDocumentationPutsIt() {
    final Statement statement = ((DatabaseInternal) database).getStatementCache()
        .get("DELETE FROM T WHERE k = 1 LIMIT 5 BATCH 2 TIMEOUT 1000 RETURN UNSAFE");
    assertThat(statement).isInstanceOf(DeleteStatement.class);
    assertThat(statement.getTimeout().getVal().longValue()).isEqualTo(1000L);
    assertThat(statement.toString()).contains(" TIMEOUT 1000 RETURN UNSAFE");
    assertThat(statement.copy().getTimeout().getVal().longValue()).isEqualTo(1000L);
    assertThat(statement.copy()).isEqualTo(statement);
  }

  @Test
  void aTimeoutThatDoesNotExpireDeletes() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newDocument("T").set("k", i).save();
    });

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM T WHERE k < 5 TIMEOUT 60000")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(5L);
      }
      try (final ResultSet rs = database.command("sql", "DELETE FROM T WHERE k = 9 TIMEOUT 0")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).as("TIMEOUT 0 disables the clause").isEqualTo(1L);
      }
    });
    assertThat(database.countType("T", true)).isEqualTo(4L);
  }

  @Test
  void anExpiredTimeoutFailsTheStatementAndDeletesNothing() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.newDocument("T").set("k", i).save();
    });

    // Each record's WHERE sleeps far longer than the clause allows: the statement cannot finish within it
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "DELETE FROM T WHERE util.sleep(30000) IS NULL TIMEOUT 50 EXCEPTION").close()))
        .isInstanceOf(TimeoutException.class);
    assertThat(database.countType("T", true)).isEqualTo(3L);
  }

  @Test
  void aTargetWithNoSourceScanRefusesTheClause() {
    database.getSchema().createDocumentType("T").createProperty("k", Type.INTEGER);
    database.getSchema().getType("T").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
    database.command("sql", "CREATE TIMESERIES TYPE TS14812 TIMESTAMP ts FIELDS (v DOUBLE)");

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "DELETE FROM INDEX:`T[k]` WHERE key = 1 TIMEOUT 1000").close()))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("TIMEOUT");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM TS14812 TIMEOUT 1000").close()))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("TIMEOUT");
  }
}
