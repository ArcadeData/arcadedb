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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static com.arcadedb.database.DocumentValidator.sameReadonlyValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14640: the READONLY check compared the stored and the new value with {@code equals()}, so it refused a write of the value
 * the property already holds when the two differ only by the Java class of a number or by the scale of a DECIMAL: {@code '1.50'} over
 * {@code 1.5}, or a list written by SQL (Integer elements) over the same list written by Cypher (Long elements). SQL {@code =}, the
 * unique index and DISTINCT all treat these pairs as one value. A real change is still refused.
 */
class Issue14640ReadonlyEqualNumberTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE PROPERTY T.k INTEGER");
    database.command("sql", "CREATE PROPERTY T.p LIST (READONLY true)");
    database.command("sql", "CREATE PROPERTY T.d DECIMAL (READONLY true)");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:T {k: 1, p: [1, 2]})");
      database.command("sql", "INSERT INTO T SET k = 2, p = [1, 2], d = 1.5");
    });
  }

  @Test
  void aDecimalWithAnotherScaleIsNoChange() {
    database.transaction(() -> assertThat(updated("UPDATE T SET d = '1.50' WHERE k = 2")).isEqualTo(1L));
  }

  @Test
  void aListWhoseNumbersDifferOnlyByClassIsNoChange() {
    database.transaction(() -> {
      assertThat(updated("UPDATE T SET p = [1, 2] WHERE k = 1")).isEqualTo(1L);
      database.command("opencypher", "MATCH (n:T {k: 2}) SET n.p = [1, 2]");
    });
  }

  @Test
  void anotherValueIsStillRefused() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET d = 1.6 WHERE k = 2")))
        .hasStackTraceContaining("is immutable");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET p = [1, 3] WHERE k = 1")))
        .hasStackTraceContaining("is immutable");
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:T {k: 2}) SET n.p = [1, 2.5]")))
        .hasStackTraceContaining("is immutable");
  }

  @Test
  void numbersCompareByValue() {
    assertThat(sameReadonlyValue(1, 1L)).isTrue();
    assertThat(sameReadonlyValue((short) 7, 7)).isTrue();
    assertThat(sameReadonlyValue(new BigDecimal("1.5"), new BigDecimal("1.50"))).isTrue();
    assertThat(sameReadonlyValue(List.of(1, 2), List.of(1L, 2L))).isTrue();
    assertThat(sameReadonlyValue(1, 2L)).isFalse();
    assertThat(sameReadonlyValue(new BigDecimal("1.5"), new BigDecimal("1.51"))).isFalse();
    // one class keeps equals(): a READONLY double must not change sign
    assertThat(sameReadonlyValue(-0.0d, 0.0d)).isFalse();
  }

  /**
   * A negative zero is kept apart from a zero across classes as well, as it is inside one class: the comparison by value reads
   * {@code -0.0} as {@code 0}, and accepting the write would replace the stored negative zero.
   */
  @Test
  void aNegativeZeroOfAnotherClassIsStillAChange() {
    assertThat(sameReadonlyValue(-0.0d, 0)).isFalse();
    assertThat(sameReadonlyValue(0, -0.0d)).isFalse();
    assertThat(sameReadonlyValue(-0.0f, 0.0d)).isFalse();
    assertThat(sameReadonlyValue(0.0d, -0.0f)).isFalse();
    assertThat(sameReadonlyValue(-0.0d, BigDecimal.ZERO)).isFalse();
    assertThat(sameReadonlyValue(-0.0d, -0.0f)).isTrue();
    assertThat(sameReadonlyValue(0.0d, 0L)).isTrue();
    assertThat(sameReadonlyValue(0.0f, BigDecimal.ZERO)).isTrue();

    database.transaction(() -> database.newVertex("T").set("k", 3).set("p", List.of(-0.0d)).save());
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET p = [0] WHERE k = 3")))
        .hasStackTraceContaining("is immutable");
  }

  private long updated(final String sql) {
    try (final ResultSet rs = database.command("sql", sql)) {
      return ((Number) rs.next().getProperty("count")).longValue();
    }
  }
}
