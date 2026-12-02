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
package com.arcadedb.function;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14692: {@code DEFINE FUNCTION} refuses a body that does not parse with a parse error, for JavaScript, SQL and Cypher, as
 * {@code CREATE TRIGGER} does (#12904). The function is not created. A body that parses is accepted as before.
 */
class Issue14692DefineFunctionSyntaxTest extends TestHelper {

  @Test
  void javascriptBodyThatDoesNotParseIsAParseError() {
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION j.junk 'this is not ) js' LANGUAGE js"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("junk")
        .hasMessageContaining("SyntaxError");

    assertThat(database.getSchema().hasFunctionLibrary("j")).isFalse();
  }

  @Test
  void sqlBodyThatDoesNotParseIsRefused() {
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION s.junk 'THIS IS NOT SQL' LANGUAGE sql"))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("SQL function 'junk' does not parse");

    assertThat(database.getSchema().hasFunctionLibrary("s")).isFalse();
  }

  @Test
  void cypherBodyThatDoesNotParseIsRefused() {
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION c.junk 'MATCH (( RETURN' LANGUAGE cypher"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("Cypher function 'junk' does not parse");

    assertThat(database.getSchema().hasFunctionLibrary("c")).isFalse();
  }

  /** A refused body leaves the library and its other functions as they were. */
  @Test
  void refusedBodyLeavesTheLibraryUnchanged() {
    database.command("sql", "DEFINE FUNCTION s.one 'SELECT 1 AS r' LANGUAGE sql");

    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION s.bad 'SELECT FROM' LANGUAGE sql"))
        .isInstanceOf(CommandSQLParsingException.class);

    assertThat(database.getSchema().getFunctionLibrary("s").hasFunction("bad")).isFalse();
    assertThat(database.getSchema().getFunctionLibrary("s").hasFunction("one")).isTrue();
  }

  /** The SQL body runs as a script, so a body of more than one statement is accepted, and so are parameters. */
  @Test
  void bodiesThatParseAreAccepted() {
    database.command("sql", "DEFINE FUNCTION s.multi 'LET $x = SELECT 1 AS v; RETURN $x' LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION s.sum 'SELECT :a + :b AS r' PARAMETERS [a, b] LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION c.twice 'RETURN $x * 2' PARAMETERS [x] LANGUAGE cypher");
    database.command("sql", "DEFINE FUNCTION j.sum 'return a + b;' PARAMETERS [a, b] LANGUAGE js");

    assertThat(database.getSchema().getFunctionLibrary("s").hasFunction("multi")).isTrue();
    try (final ResultSet rs = database.query("sql", "SELECT `s.sum`(1, 2) AS s, `c.twice`(3) AS c, `j.sum`(4, 5) AS j")) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("s").intValue()).isEqualTo(3);
      assertThat(row.<Number>getProperty("c").intValue()).isEqualTo(6);
      assertThat(row.<Number>getProperty("j").intValue()).isEqualTo(9);
    }
  }
}
