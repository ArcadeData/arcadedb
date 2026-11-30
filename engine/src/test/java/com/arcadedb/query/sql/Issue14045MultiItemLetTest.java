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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14045: a SQL script's {@code LET} assigns more than one variable - {@code LET $a = 1, $b = 2} - but only the first
 * assignment was kept: the second variable stayed undefined and every read of it answered null.
 */
class Issue14045MultiItemLetTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.n INTEGER");
  }

  @Test
  void everyVariableOfTheLetIsAssigned() {
    assertThat(valueOf("LET $a = 1, $b = 2; SELECT $b AS v;")).isEqualTo(2);
    assertThat(valueOf("LET $a = 1, $b = 2; SELECT $a AS v;")).isEqualTo(1);
    assertThat(valueOf("LET $a = 1, $b = 2; SELECT $a + $b AS v;")).isEqualTo(3);
  }

  @Test
  void threeVariablesAreAssigned() {
    assertThat(valueOf("LET $a = 1, $b = 2, $c = 3; SELECT $c AS v;")).isEqualTo(3);
    assertThat(valueOf("LET $a = 1, $b = 2, $c = 3; SELECT $a + $b + $c AS v;")).isEqualTo(6);
  }

  @Test
  void theLaterVariablesCanBeUsedByTheFollowingStatements() {
    database.transaction(() -> database.command("sqlscript", "LET $a = 1, $b = 2; INSERT INTO T SET n = $b;"));
    try (final ResultSet rs = database.query("sql", "SELECT n FROM T")) {
      assertThat(rs.next().<Integer>getProperty("n")).isEqualTo(2);
    }
    assertThat(valueOf("LET $a = 1, $b = $a + 1; SELECT $b AS v;")).isEqualTo(2);
  }

  @Test
  void aSingleVariableLetStillWorks() {
    assertThat(valueOf("LET $a = 1; SELECT $a AS v;")).isEqualTo(1);
  }

  private Object valueOf(final String script) {
    try (final ResultSet rs = database.query("sqlscript", script)) {
      final Result row = rs.next();
      return row.getProperty("v");
    }
  }
}
