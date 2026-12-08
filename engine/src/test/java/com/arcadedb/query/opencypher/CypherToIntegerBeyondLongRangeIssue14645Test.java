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
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14645: an exact integer past the 64-bit range (a BIGDECIMAL or BigInteger parameter) was wrapped
 * to its low 64 bits by {@code toInteger()}, {@code toIntegerOrNull()}, {@code toIntegerList()}, {@code convert.toInteger()} and
 * {@code duration()}: 2^64 + 1 became 1. It is refused (or null where the function answers null for what it cannot convert).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherToIntegerBeyondLongRangeIssue14645Test extends TestHelper {
  private static final List<Number> BEYOND = List.of(new BigDecimal("18446744073709551617"), new BigDecimal("9223372036854775808"),
      new BigDecimal("-9223372036854775809"), new BigInteger("18446744073709551617"), new BigDecimal("1e400"));

  @Test
  void toIntegerRefusesAnExactIntegerBeyondTheLongRange() {
    for (final Number x : BEYOND)
      assertThatThrownBy(() -> value("RETURN toInteger($x) AS v", x)).as(x.toString())//
          .isInstanceOf(CommandSemanticException.class)//
          .hasMessageContaining("is too large");
  }

  @Test
  void toIntegerOrNullAndListAnswerNull() {
    for (final Number x : BEYOND) {
      assertThat(value("RETURN toIntegerOrNull($x) AS v", x)).as(x.toString()).isNull();
      assertThat(value("RETURN toIntegerList([$x, 2]) AS v", x)).as(x.toString()).isEqualTo(Arrays.asList(null, 2L));
      assertThat(value("RETURN convert.toInteger($x) AS v", x)).as(x.toString()).isNull();
    }
  }

  @Test
  void durationRefusesAFieldBeyondTheLongRange() {
    for (final Number x : BEYOND)
      for (final String field : new String[] { "days", "months", "seconds", "milliseconds" })
        assertThatThrownBy(() -> value("RETURN duration({" + field + ": $x}) AS v", x)).as(field + ": " + x)//
            .isInstanceOf(ArithmeticErrorException.class);
    assertThatThrownBy(() -> value("RETURN duration({days: $x, hours: 1}) AS v", new BigDecimal("18446744073709551617")))//
        .isInstanceOf(ArithmeticErrorException.class);
  }

  @Test
  void aLookupByAnIntegerBeyondTheLongRangeDoesNotFindTheWrappedId() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2})"));
    assertThat(value("MATCH (p:P {id: toIntegerOrNull($x)}) RETURN count(p) AS v", new BigDecimal("18446744073709551617"))).isEqualTo(0L);
  }

  @Test
  void valuesInsideTheRangeAreStillConverted() {
    assertThat(value("RETURN toInteger($x) AS v", new BigDecimal("9223372036854775807"))).isEqualTo(Long.MAX_VALUE);
    assertThat(value("RETURN toInteger($x) AS v", new BigDecimal("-9223372036854775808"))).isEqualTo(Long.MIN_VALUE);
    assertThat(value("RETURN toInteger($x) AS v", new BigInteger("42"))).isEqualTo(42L);
    assertThat(value("RETURN convert.toInteger($x) AS v", new BigDecimal("42"))).isEqualTo(42L);
    assertThat(value("RETURN toString(duration({days: $x})) AS v", new BigDecimal("9223372036854775807"))).isEqualTo("P9223372036854775807D");
    // a float past the range still saturates, as Neo4j's toInteger() does
    assertThat(value("RETURN toInteger(1e19) AS v", null)).isEqualTo(Long.MAX_VALUE);
  }

  private Object value(final String query, final Object x) {
    try (final ResultSet rs = x == null ? database.query("opencypher", query) : database.query("opencypher", query, Map.of("x", x))) {
      return rs.next().getProperty("v");
    }
  }
}
