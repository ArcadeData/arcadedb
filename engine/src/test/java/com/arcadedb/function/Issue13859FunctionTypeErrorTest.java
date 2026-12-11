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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13859: a function handed a stored value of a type it does not accept is refused as a {@link TypeMismatchException}
 * (Bolt: TypeError, as in Neo4j), not as a {@code CommandSemanticException} (Bolt: SemanticError). The value is only known once
 * the query runs; the refusal stays a client error and null still propagates.
 */
class Issue13859FunctionTypeErrorTest extends TestHelper {

  @BeforeEach
  void load() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Item {i: 3, s: 'ab', b: true, l: [1, 2]})").close());
  }

  @Test
  void numberFunctionsRefuseAStringOrAList() {
    for (final String expression : new String[] { "abs(n.s)", "abs(n.l)", "sqrt(n.s)", "sign(n.s)", "floor(n.s)", "round(n.l)" })
      assertTypeMismatch(expression);
  }

  @Test
  void textFunctionsRefuseANumberOrAList() {
    for (final String expression : new String[] { "toLower(n.i)", "upper(n.l)", "trim(n.i)", "substring(n.i, 0, 1)", "left(n.i, 1)",
        "split(n.i, ',')", "replace(n.i, 'a', 'b')", "char_length(n.i)" })
      assertTypeMismatch(expression);
  }

  @Test
  void listAndSizeFunctionsRefuseAScalar() {
    for (final String expression : new String[] { "size(n.i)", "size(n.b)", "reverse(n.i)", "head(n.i)", "last(n.i)", "range(1, n.s)",
        "isEmpty(n.i)" })
      assertTypeMismatch(expression);
  }

  @Test
  void aNullAndAValueOfTheRightTypeStillAnswer() {
    assertThat(value("size(n.missing)")).isNull();
    assertThat(value("abs(n.missing)")).isNull();
    assertThat(((Number) value("size(n.l)")).longValue()).isEqualTo(2L);
    assertThat(((Number) value("size(n.s)")).longValue()).isEqualTo(2L);
    assertThat(value("toLower(n.s)")).isEqualTo("ab");
    assertThat(((Number) value("abs(n.i)")).longValue()).isEqualTo(3L);
  }

  private void assertTypeMismatch(final String expression) {
    assertThatThrownBy(() -> value(expression)).as(expression).isInstanceOf(TypeMismatchException.class);
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Item) RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
