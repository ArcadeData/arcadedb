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
import com.arcadedb.exception.CommandSQLParsingException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The lexer's INTEGER_LITERAL accepts a hexadecimal literal (0x10) and an L suffix, which every expression reads; the clauses that take
 * a count or an id (BUCKETS, PAGESIZE, bucket:N, COMMIT RETRY ...) are decimal only (Issue12082SqlOctalLiteralTest pins it) but called
 * Integer.parseInt on the text: a NumberFormatException reported as "Error parsing SQL: For input string: "0x10"". A value beyond int
 * ended the same way. Both are parse errors that name the literal and what the clause takes.
 */
class DdlIntegerLiteralTest extends TestHelper {

  @Test
  void aHexadecimalOrSuffixedClauseValueIsRefusedWithAMessageThatSaysWhy() {
    for (final String sql : new String[] { "CREATE VERTEX TYPE H1 BUCKETS 0x2", "CREATE DOCUMENT TYPE H2 BUCKETS 2L", "SELECT FROM bucket:0x5", "COMMIT RETRY 0x2",
        "CREATE DOCUMENT TYPE H3 PAGESIZE 0X20000", "DROP BUCKET 0x10" })
      assertThatThrownBy(() -> database.command("sql", sql).close()).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("decimal number").hasMessageNotContaining("For input string");
    assertThat(database.getSchema().existsType("H1")).isFalse();
  }

  @Test
  void aValueBeyondIntIsAParsingErrorThatNamesTheLiteral() {
    assertThatThrownBy(() -> database.command("sql", "CREATE VERTEX TYPE H4 BUCKETS 4294967296").close()).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("out of range").hasMessageContaining("4294967296").hasMessageNotContaining("For input string");
    assertThatThrownBy(() -> database.command("sql", "CREATE DOCUMENT TYPE H5 PAGESIZE 99999999999999999999").close()).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("out of range").hasMessageNotContaining("For input string");
  }

  @Test
  void aDecimalClauseValueIsUnchanged() {
    database.command("sql", "CREATE VERTEX TYPE H6 BUCKETS 03").close();
    assertThat(database.getSchema().getType("H6").getBuckets(false)).hasSize(3);
  }
}
