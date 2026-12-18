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
package com.arcadedb.function.math;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #13801: the apoc.math constants and the hyperbolic reciprocals answer the values APOC
 * 5.26.33 answers.
 */
class Issue13801MathConstantsTest {

  @Test
  void maxIntAnswersTheIntegerMaximum() {
    assertThat(new MathMaxInt().execute(new Object[] {}, null)).isEqualTo(2147483647);
  }

  @Test
  void minIntAnswersTheIntegerMinimum() {
    assertThat(new MathMinInt().execute(new Object[] {}, null)).isEqualTo(-2147483648);
  }

  @Test
  void maxByteAnswersTheByteMaximum() {
    assertThat(new MathMaxByte().execute(new Object[] {}, null)).isEqualTo((byte) 127);
  }

  @Test
  void minByteAnswersTheByteMinimum() {
    assertThat(new MathMinByte().execute(new Object[] {}, null)).isEqualTo((byte) -128);
  }

  @Test
  void minDoubleAnswersTheDoubleMinimum() {
    assertThat(new MathMinDouble().execute(new Object[] {}, null)).isEqualTo(Double.MIN_VALUE);
  }

  @Test
  void cothAnswersTheReciprocalOfTheHyperbolicTangent() {
    assertThat((Double) new MathCoth().execute(new Object[] { 0.5 }, null))
        .isCloseTo(2.163953413738653, within(1e-12));
  }

  @Test
  void cschAnswersTheReciprocalOfTheHyperbolicSine() {
    assertThat((Double) new MathCsch().execute(new Object[] { 0.5 }, null))
        .isCloseTo(1.9190347513349437, within(1e-12));
  }

  @Test
  void sechAnswersTheReciprocalOfTheHyperbolicCosine() {
    assertThat((Double) new MathSech().execute(new Object[] { 0.5 }, null))
        .isCloseTo(0.8868188839700739, within(1e-12));
  }

  @Test
  void aNullArgumentAnswersNull() {
    assertThat(new MathCoth().execute(new Object[] { null }, null)).isNull();
    assertThat(new MathCsch().execute(new Object[] { null }, null)).isNull();
    assertThat(new MathSech().execute(new Object[] { null }, null)).isNull();
  }
}
