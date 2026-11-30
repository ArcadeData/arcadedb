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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13857: arithmetic on a stored value of the wrong type is refused as a {@link TypeMismatchException} (Bolt: TypeError, as
 * in Neo4j), not as an argument error. Arithmetic on numbers is untouched.
 */
class Issue13857ArithmeticTypeErrorTest extends TestHelper {

  @BeforeEach
  void load() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Item {b: true, s: 'ab', l: [1], d: date('2020-01-01'), i: 3, f: 1.5})")
        .close());
  }

  @Test
  void everyOperatorRefusesABooleanAsATypeMismatch() {
    for (final String expression : new String[] { "n.b + 1", "1 - n.b", "n.b * 2", "n.b / 2", "n.b % 2", "n.b ^ 2", "-n.b" })
      assertThatThrownBy(() -> value(expression)).as(expression).isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void aStringAListAndADateAreRefusedAsATypeMismatch() {
    for (final String expression : new String[] { "n.s - 1", "n.s * 2", "n.l - 1", "n.l * 2", "n.d + 1", "n.d * 2" })
      assertThatThrownBy(() -> value(expression)).as(expression).isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void numbersAndConcatenationStillAnswer() {
    assertThat(((Number) value("n.i * 2 + n.f")).doubleValue()).isEqualTo(7.5);
    assertThat(value("n.s + n.i")).isEqualTo("ab3");
    assertThat(value("n.d + duration({days: 1})")).hasToString("2020-01-02");
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Item) RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
