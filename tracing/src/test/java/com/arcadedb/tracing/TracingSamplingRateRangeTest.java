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
package com.arcadedb.tracing;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code arcadedb.serverMetrics.tracing.samplingRate} is documented as a ratio in [0.0,1.0], but the sampler was built from the raw
 * value: -1 silently meant "never" and 5 silently meant "always", with no word in the log. A value outside the range is clamped to
 * it, and the plugin says so.
 */
class TracingSamplingRateRangeTest {

  @Test
  void aRateInsideTheRangeIsKeptAsItIs() {
    for (final float rate : new float[] { 0f, 0.25f, 0.5f, 1f }) {
      assertThat(TracingPlugin.isValidSamplingRate(rate)).as("rate " + rate).isTrue();
      assertThat(TracingPlugin.clampedSamplingRate(rate)).isEqualTo((double) rate);
    }
  }

  @Test
  void aRateOutsideTheRangeIsReportedAndClampedToTheNearestEnd() {
    assertThat(TracingPlugin.isValidSamplingRate(-1f)).isFalse();
    assertThat(TracingPlugin.clampedSamplingRate(-1f)).isEqualTo(0.0);
    assertThat(TracingPlugin.isValidSamplingRate(5f)).isFalse();
    assertThat(TracingPlugin.clampedSamplingRate(5f)).isEqualTo(1.0);
    assertThat(TracingPlugin.isValidSamplingRate(Float.POSITIVE_INFINITY)).isFalse();
    assertThat(TracingPlugin.clampedSamplingRate(Float.POSITIVE_INFINITY)).isEqualTo(1.0);
  }

  @Test
  void notANumberIsReportedAndSamplesNothing() {
    assertThat(TracingPlugin.isValidSamplingRate(Float.NaN)).isFalse();
    assertThat(TracingPlugin.clampedSamplingRate(Float.NaN)).isEqualTo(0.0);
  }
}
