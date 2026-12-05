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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13726: {@code toString()}, {@code toInteger()}, {@code toFloat()} and {@code toBoolean()} of a value of a kind they do not
 * convert, read at run time (a list property, a node), is a {@link TypeMismatchException}: the engine's type error, which Bolt
 * answers as Neo4j's {@code Neo.ClientError.Statement.TypeError} (the driver's {@code CypherTypeError}, which neo4j-graphrag and
 * langchain-neo4j catch around their enhanced-schema query). It was a {@code CommandSemanticException}, which Bolt answers as
 * {@code SemanticError}. HTTP answers 400 for both.
 */
class Issue13726ConvertFunctionTypeErrorTest extends TestHelper {
  @BeforeEach
  void createData() {
    database.command("sql", "CREATE VERTEX TYPE T IF NOT EXISTS");
    database.transaction(() -> database.command("opencypher", "CREATE (:T {v: [1, 2], m: 'x'})"));
  }

  private void run(final String query) {
    try (final ResultSet result = database.query("opencypher", query)) {
      while (result.hasNext())
        result.next();
    }
  }

  @Test
  void aListPropertyIsATypeError() {
    for (final String function : List.of("toString", "toInteger", "toFloat", "toBoolean"))
      assertThatThrownBy(() -> run("MATCH (n:T) RETURN " + function + "(n.v) AS x"))
          .as(function)
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining(function + "() cannot convert");
  }

  @Test
  void aMapAndANodeAreATypeError() {
    assertThatThrownBy(() -> run("MATCH (n:T) RETURN toString({a: n.m}) AS x")).isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> run("MATCH (n:T) RETURN toString(n) AS x")).isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> run("MATCH (n:T) RETURN toBoolean(n) AS x")).isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void theErrorIsAClientErrorOnEveryProtocol() {
    try {
      run("MATCH (n:T) RETURN toString(n.v) AS x");
    } catch (final RuntimeException e) {
      assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION);
      return;
    }
    throw new AssertionError("toString of a list property must be refused");
  }

  /**
   * OPTIONAL suppresses "no rows", not a bad argument type (issue #5602). {@code apoc.convert.toString()} runs
   * {@code toString()} and, unlike it, can be called through CALL: its type error is raised inside OPTIONAL CALL as well, and
   * keeps its class outside it, instead of being answered as a null row or wrapped as a server fault.
   */
  @Test
  void aTypeErrorIsNotSwallowedByOptionalCall() {
    for (final String call : List.of("OPTIONAL CALL", "CALL"))
      assertThatThrownBy(() -> run("MATCH (n:T) " + call + " apoc.convert.toString(n.v) RETURN n.m AS m"))
          .as(call)
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toString() cannot convert");
  }

  @Test
  void theOrNullVariantsStillAnswerNull() {
    for (final String function : List.of("toStringOrNull", "toIntegerOrNull", "toFloatOrNull", "toBooleanOrNull"))
      try (final ResultSet result = database.query("opencypher", "MATCH (n:T) RETURN " + function + "(n.v) AS x")) {
        assertThat(result.next().<Object>getProperty("x")).as(function).isNull();
      }
  }

  @Test
  void convertibleValuesStillConvert() {
    try (final ResultSet result = database.query("opencypher",
        "MATCH (n:T) RETURN toString(n.m) AS s, toInteger('12') AS i, toFloat('1.5') AS f, toBoolean('true') AS b")) {
      final var row = result.next();
      assertThat(row.<String>getProperty("s")).isEqualTo("x");
      assertThat(row.<Long>getProperty("i")).isEqualTo(12L);
      assertThat(row.<Double>getProperty("f")).isEqualTo(1.5);
      assertThat(row.<Boolean>getProperty("b")).isTrue();
    }
  }
}
