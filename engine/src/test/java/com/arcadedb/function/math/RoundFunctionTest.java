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
package com.arcadedb.function.math;

import com.arcadedb.exception.CommandSemanticException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RoundFunctionTest {

  private final RoundFunction fn = new RoundFunction();

  // Calling round() with the wrong number of arguments is the caller's mistake, so it raises a CommandSemanticException
  // (HTTP 400) rather than the CommandExecutionException the HTTP layer would report as a 500. See issue #5484.
  @Test
  void rejectsTooFewArgumentsWithAccurateMessage() {
    assertThatThrownBy(() -> fn.execute(new Object[] {}, null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("Function 'round' expects 1-3 arguments");
  }

  @Test
  void rejectsTooManyArgumentsWithAccurateMessage() {
    assertThatThrownBy(() -> fn.execute(new Object[] { 1.5, 2, "HALF_UP", "extra" }, null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("Function 'round' expects 1-3 arguments");
  }

  @Test
  void oneArgRoundsToNearestInteger() {
    assertThat(fn.execute(new Object[] { 2.4 }, null)).isEqualTo(2.0);
  }

  @Test
  void twoArgRoundsToPrecision() {
    assertThat(fn.execute(new Object[] { 2.345, 2 }, null)).isEqualTo(2.35);
  }

  @Test
  void threeArgFormHonoursRoundingMode() {
    // The 3-arg form documented in the javadoc must be accepted.
    assertThat(fn.execute(new Object[] { 2.341, 2, "FLOOR" }, null)).isEqualTo(2.34);
    assertThat(fn.execute(new Object[] { 2.341, 2, "CEILING" }, null)).isEqualTo(2.35);
  }

  // An explicit null precision answers null for every value, as round(1.5, null) already did: a NaN or an infinite value
  // returned early and answered itself (issue #15010).
  @Test
  void nullPrecisionPropagatesForANonFiniteValue() {
    assertThat(fn.execute(new Object[] { 1.5, null }, null)).isNull();
    assertThat(fn.execute(new Object[] { Double.NaN, null }, null)).isNull();
    assertThat(fn.execute(new Object[] { Double.POSITIVE_INFINITY, null }, null)).isNull();
    assertThat(fn.execute(new Object[] { Double.NEGATIVE_INFINITY, null, "UP" }, null)).isNull();
    // a non-finite value with a precision, or alone, is still answered as itself
    assertThat((Double) fn.execute(new Object[] { Double.NaN, 2 }, null)).isNaN();
    assertThat(fn.execute(new Object[] { Double.POSITIVE_INFINITY }, null)).isEqualTo(Double.POSITIVE_INFINITY);
  }
}
