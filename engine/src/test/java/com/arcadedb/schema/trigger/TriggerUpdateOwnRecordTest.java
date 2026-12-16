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
package com.arcadedb.schema.trigger;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A SQL trigger whose body targets {@code $record} of a saved record ({@code UPDATE $record SET ...}) failed with a raw
 * {@code NullPointerException} ("this.rids" is null): the variable target is parsed without a RID list, and resolving it to the
 * record added to that missing list.
 */
class TriggerUpdateOwnRecordTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getConfiguration().setValue(GlobalConfiguration.USER_CODE_MAX_NESTING, 20);
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
  }

  @Test
  void anAfterCreateTriggerUpdatesTheRecordItRunsFor() {
    database.command("sql", "CREATE TRIGGER t AFTER CREATE ON TYPE T EXECUTE SQL 'UPDATE $record SET n = x * 10'").close();

    // two records: the second firing must address its own record, not the one the first firing resolved
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET x = 1").close();
      database.command("sql", "INSERT INTO T SET x = 2").close();
    });

    assertThat(values("SELECT n FROM T ORDER BY x")).containsExactly(10, 20);
  }

  @Test
  void aBeforeUpdateTriggerThatUpdatesItsOwnRecordIsRefusedAsRecursion() {
    database.transaction(() -> database.command("sql", "INSERT INTO T SET n = 1").close());
    database.command("sql", "CREATE TRIGGER s BEFORE UPDATE ON TYPE T EXECUTE SQL 'UPDATE $record SET n = 999'").close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.command("sql", "UPDATE T SET a = 1").close());
    database.rollback();

    assertThat(refused).isInstanceOf(CommandSemanticException.class).hasMessageContaining("nested 20 deep")
        .hasMessageContaining("SQL trigger 's'");
    assertThat(refused.getMessage()).doesNotContain("failed:");
    assertThat(values("SELECT n FROM T")).containsExactly(1);
  }

  private List<Integer> values(final String sql) {
    final List<Integer> result = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      rs.forEachRemaining(r -> result.add(r.<Integer>getProperty("n")));
    }
    return result;
  }
}
