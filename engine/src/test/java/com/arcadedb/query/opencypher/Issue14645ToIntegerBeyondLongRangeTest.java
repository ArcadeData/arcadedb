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
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #14645: a JSON integer parameter past the 64-bit range binds as a BigDecimal (issue #9004), and a
 * sum() past the long range answers one (issue #12993). toInteger(), toIntegerOrNull(), toIntegerList(), convert.toInteger() and
 * duration() read it with longValue(), which keeps the low 64 bits: 2^64 + 1 became 1 and 2^63 became -2^63.
 */
class Issue14645ToIntegerBeyondLongRangeTest extends TestHelper {
  private static final BigDecimal TWO_POW_64_PLUS_1 = new BigDecimal("18446744073709551617");
  private static final BigDecimal TWO_POW_63        = new BigDecimal("9223372036854775808");

  @Test
  void toIntegerRefusesAnExactIntegerPastTheLongRange() {
    for (final Object x : List.of(TWO_POW_64_PLUS_1, TWO_POW_63, new BigDecimal("-9223372036854775809"), new BigDecimal("1E+400"),
        new BigInteger("18446744073709551617")))
      assertThatThrownBy(() -> single("RETURN toInteger($x) AS r", x))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("too large");
  }

  @Test
  @SuppressWarnings("unchecked")
  void theOrNullListAndConvertFormsAnswerNull() {
    assertThat(single("RETURN toIntegerOrNull($x) AS r", TWO_POW_64_PLUS_1)).isNull();
    assertThat(single("RETURN toIntegerOrNull($x) AS r", TWO_POW_63)).isNull();
    assertThat((List<Object>) single("RETURN toIntegerList([$x, 2]) AS r", TWO_POW_64_PLUS_1)).containsExactly(null, 2L);
    assertThat(single("RETURN convert.toInteger($x) AS r", TWO_POW_64_PLUS_1)).isNull();
    assertThat(single("RETURN convert.toInteger($x) AS r", new BigInteger("-9223372036854775809"))).isNull();
  }

  @Test
  void aLookupByTheConvertedParameterDoesNotMatchTheWrappedRecord() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2})"));
    assertThatThrownBy(() -> single("MATCH (p:P {id: toInteger($x)}) RETURN p.id AS r", TWO_POW_64_PLUS_1))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("too large");
    try (final ResultSet rs = database.query("opencypher", "MATCH (p:P {id: toIntegerOrNull($x)}) RETURN p.id AS r",
        Map.of("x", TWO_POW_64_PLUS_1))) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void durationRefusesAFieldPastTheLongRange() {
    for (final String field : List.of("days", "seconds", "months", "nanoseconds"))
      for (final Object x : List.of(TWO_POW_63, TWO_POW_64_PLUS_1, new BigInteger("-9223372036854775809")))
        assertThatThrownBy(() -> single("RETURN duration({" + field + ": $x}) AS r", x))
            .as(field + " = " + x)
            .isInstanceOf(ArithmeticErrorException.class)
            .hasMessageContaining("Duration fields overflow");
    assertThatThrownBy(() -> single("RETURN duration({days: $x, hours: 1}) AS r", TWO_POW_63))
        .isInstanceOf(ArithmeticErrorException.class)
        .hasMessageContaining("Duration fields overflow");
  }

  @Test
  void aSumPastTheLongRangeIsNotWrapped() {
    assertThatThrownBy(() -> single("UNWIND [9223372036854775807, 1] AS x WITH sum(x) AS s RETURN toInteger(s) AS r", null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("too large");
    assertThatThrownBy(() -> single("UNWIND [9223372036854775807, 1] AS x WITH sum(x) AS s RETURN duration({days: s}) AS r", null))
        .isInstanceOf(ArithmeticErrorException.class)
        .hasMessageContaining("Duration fields overflow");
  }

  @Test
  void valuesInTheLongRangeAreUnchanged() {
    assertThat(single("RETURN toInteger($x) AS r", new BigDecimal("9223372036854775807"))).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toInteger($x) AS r", new BigDecimal("-9223372036854775808"))).isEqualTo(Long.MIN_VALUE);
    assertThat(single("RETURN toInteger($x) AS r", new BigDecimal("12.9"))).isEqualTo(12L);
    assertThat(single("RETURN toInteger($x) AS r", BigInteger.valueOf(42))).isEqualTo(42L);
    assertThat(single("RETURN convert.toInteger($x) AS r", new BigDecimal("9223372036854775807"))).isEqualTo(Long.MAX_VALUE);
    assertThat(single("RETURN toString(duration({days: $x})) AS r", new BigDecimal("9223372036854775807")))
        .isEqualTo("P9223372036854775807D");
    // a FLOAT past the range still saturates, as in Neo4j
    assertThat(single("RETURN toInteger(1e19) AS r", null)).isEqualTo(Long.MAX_VALUE);
  }

  private Object single(final String query, final Object x) {
    try (final ResultSet rs = x == null ? database.query("opencypher", query) : database.query("opencypher", query, Map.of("x", x))) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }
}
