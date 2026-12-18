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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.cypher.CypherFunctionDefinition;
import com.arcadedb.function.sql.SQLFunctionDefinition;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14692: {@code DEFINE FUNCTION} with a body that does not parse. A JavaScript body was refused with a
 * {@link FunctionExecutionException}, which a client reads as a failure of the server and not of its statement, and an SQL or a
 * Cypher body was accepted and failed at every call. All three are refused where the function is defined, with a parse error, and
 * nothing is created.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14692DefineFunctionBodyParseTest extends TestHelper {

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
        .hasMessageContaining("SQL function 's.junk' does not parse");

    assertThat(database.getSchema().hasFunctionLibrary("s")).isFalse();
  }

  @Test
  void cypherBodyThatDoesNotParseIsRefused() {
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION c.junk 'MATCH (( RETURN' LANGUAGE cypher"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("Cypher function 'c.junk' does not parse");

    assertThat(database.getSchema().hasFunctionLibrary("c")).isFalse();
  }

  /**
   * The Cypher parser also checks the text on its own, with nothing of the schema: a variable that is not defined is refused by
   * the parse of every call, so it is refused by the parse of the definition as well.
   */
  @Test
  void cypherBodyTheParserRefusesAtEveryCallIsRefused() {
    assertThatThrownBy(() -> database.query("opencypher", "RETURN missing AS r").close())
        .isInstanceOf(CommandParsingException.class);

    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION c.undefined 'RETURN missing AS r' LANGUAGE cypher"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("Cypher function 'c.undefined' does not parse");

    assertThat(database.getSchema().hasFunctionLibrary("c")).isFalse();
  }

  @Test
  void refusedBodyLeavesTheLibraryAsItWas() {
    database.command("sql", "DEFINE FUNCTION s.one 'SELECT 1 AS r' LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION c.one 'RETURN 1 AS r' LANGUAGE cypher");

    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION s.bad 'SELECT FROM' LANGUAGE sql"))
        .isInstanceOf(CommandSQLParsingException.class);
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION c.bad 'RETURN (' LANGUAGE cypher"))
        .isInstanceOf(CommandParsingException.class);

    assertThat(database.getSchema().getFunctionLibrary("s").hasFunction("bad")).isFalse();
    assertThat(database.getSchema().getFunctionLibrary("s").hasFunction("one")).isTrue();
    assertThat(database.getSchema().getFunctionLibrary("c").hasFunction("bad")).isFalse();
    assertThat(database.getSchema().getFunctionLibrary("c").hasFunction("one")).isTrue();
  }

  /** A definition with no body has nothing to parse: the check answers, and refuses nothing. */
  @Test
  void aDefinitionWithNoBodyHasNothingToParse() {
    assertThatCode(() -> FunctionLibraryFactory.checkBodyParses((DatabaseInternal) database, "s", new SQLFunctionDefinition(database, "none", null)))
        .doesNotThrowAnyException();
    assertThatCode(() -> FunctionLibraryFactory.checkBodyParses((DatabaseInternal) database, "c", new CypherFunctionDefinition(database, "none", null)))
        .doesNotThrowAnyException();
  }

  /** A JavaScript body that parses and fails when it runs is still an execution error, at the call. */
  @Test
  void javascriptBodyThatFailsWhenItRunsIsStillAnExecutionError() {
    database.command("sql", "DEFINE FUNCTION j.fails 'return a.notAFunction();' PARAMETERS [a] LANGUAGE js");

    assertThatThrownBy(() -> database.getSchema().getFunction("j", "fails").execute(1))
        .isInstanceOf(FunctionExecutionException.class);
  }

  /**
   * Nothing is resolved against the schema: a body may name a type, or call a function, that is defined after it, and a script of several
   * statements and a body with parameters are bodies that parse.
   */
  @Test
  void bodiesThatParseAreAccepted() {
    database.command("sql", "DEFINE FUNCTION s.multi 'LET $x = SELECT 1 AS v; RETURN $x' LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION s.sum 'SELECT :a + :b AS r' PARAMETERS [a, b] LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION s.later 'SELECT count(*) AS r FROM NotYetAType' LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION s.caller 'SELECT `s.callee`() AS r' LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION s.callee 'SELECT 7 AS r' LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION c.twice 'RETURN $x * 2' PARAMETERS [x] LANGUAGE cypher");
    database.command("sql", "DEFINE FUNCTION c.later 'MATCH (n:NotYetALabel) RETURN count(n) AS r' LANGUAGE cypher");
    database.command("sql", "DEFINE FUNCTION c.caller 'RETURN c.callee() AS r' LANGUAGE cypher");
    database.command("sql", "DEFINE FUNCTION c.callee 'RETURN 9 AS r' LANGUAGE cypher");
    database.command("sql", "DEFINE FUNCTION j.sum 'return a + b;' PARAMETERS [a, b] LANGUAGE js");

    try (final ResultSet rs = database.query("sql",
        "SELECT `s.sum`(1, 2) AS s, `c.twice`(3) AS c, `j.sum`(4, 5) AS j, `s.caller`() AS sc")) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("s").intValue()).isEqualTo(3);
      assertThat(row.<Number>getProperty("c").intValue()).isEqualTo(6);
      assertThat(row.<Number>getProperty("j").intValue()).isEqualTo(9);
      assertThat(row.<Number>getProperty("sc").intValue()).isEqualTo(7);
    }
    assertThat(database.getSchema().getFunctionLibrary("c").hasFunction("caller")).isTrue();
  }
}
