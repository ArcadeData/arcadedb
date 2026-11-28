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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13715: a duration is a (negative) {@code seconds} plus a positive nanosecond fraction, so {@code seconds * 1_000_000_000}
 * passes {@code Long.MIN_VALUE} for the duration whose total is exactly {@code Long.MIN_VALUE} nanoseconds while the total fits.
 * {@code .nanoseconds} raised an ArithmeticError for it; Neo4j 5.26 answers {@code -9223372036854775808}.
 */
class Issue13715DurationMinNanosecondsTest extends TestHelper {
  private long nanoseconds(final String duration) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + duration + ".nanoseconds AS ns")) {
      return ((Number) rs.next().getProperty("ns")).longValue();
    }
  }

  @Test
  void theDurationOfLongMinValueNanosecondsAnswersItsTotal() {
    assertThat(nanoseconds("duration({seconds: -9223372037, nanoseconds: 145224192})")).isEqualTo(Long.MIN_VALUE);
  }

  @Test
  void theDurationOfLongMaxValueNanosecondsStillAnswersItsTotal() {
    assertThat(nanoseconds("duration({seconds: 9223372036, nanoseconds: 854775807})")).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void aTotalBeyondTheRangeIsStillAnArithmeticError() {
    assertThatThrownBy(() -> nanoseconds("duration({seconds: -9223372037, nanoseconds: 145224191})")).hasMessageContaining("does not fit");
    assertThatThrownBy(() -> nanoseconds("duration({seconds: 9223372036, nanoseconds: 854775808})")).hasMessageContaining("does not fit");
  }
}
