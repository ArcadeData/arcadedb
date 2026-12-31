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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.DoubleSupplier;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15087: {@code arcadedb.serverMetrics.tracing.samplingRate} is documented as a ratio in [0.0,1.0], but the sampler was
 * built from the raw value: -1 silently meant "never", 5 silently meant "always" and NaN reached the ratio sampler, with no word in
 * the log. A value outside the range is clamped to it, and the plugin says so.
 */
class TracingSamplingRateRangeTest {
  private static final String KEY = GlobalConfiguration.SERVER_METRICS_TRACING_SAMPLING_RATE.getKey();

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

  @Test
  void theConfiguredRateInsideTheRangeIsUsedWithoutAWarning() {
    final List<String> warnings = new ArrayList<>();
    final double rate = warningsOf(() -> new TracingPlugin().resolveSamplingRate(configuredWith("0.25")), warnings);

    assertThat(rate).isEqualTo(0.25);
    assertThat(warnings).isEmpty();
  }

  @Test
  void aConfiguredRateAboveTheRangeSamplesEveryTraceAndIsReported() {
    final List<String> warnings = new ArrayList<>();
    final double rate = warningsOf(() -> new TracingPlugin().resolveSamplingRate(configuredWith("5")), warnings);

    assertThat(rate).isEqualTo(1.0);
    assertThat(warnings).singleElement().satisfies(line -> assertThat(line).contains(KEY, "5.0", "1.0"));
  }

  @Test
  void aConfiguredRateBelowTheRangeSamplesNoTraceAndIsReported() {
    final List<String> warnings = new ArrayList<>();
    final double rate = warningsOf(() -> new TracingPlugin().resolveSamplingRate(configuredWith("-1")), warnings);

    assertThat(rate).isEqualTo(0.0);
    assertThat(warnings).singleElement().satisfies(line -> assertThat(line).contains(KEY, "-1.0", "0.0"));
  }

  @Test
  void aConfiguredRateThatIsNotANumberSamplesNoTraceAndIsReported() {
    final List<String> warnings = new ArrayList<>();
    final double rate = warningsOf(() -> new TracingPlugin().resolveSamplingRate(configuredWith("NaN")), warnings);

    assertThat(rate).isEqualTo(0.0);
    assertThat(warnings).singleElement().satisfies(line -> assertThat(line).contains(KEY, "NaN", "0.0"));
  }

  private static ContextConfiguration configuredWith(final String value) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.SERVER_METRICS_TRACING_SAMPLING_RATE, value);
    return configuration;
  }

  /** Runs {@code action}, collecting into {@code warnings} every WARNING the plugin logs, rendered as "message arg1 arg2 ...". */
  private static double warningsOf(final DoubleSupplier action, final List<String> warnings) {
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
          final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
          final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        log(requester, level, message, exception, context, new Object[] { arg1, arg2, arg3 });
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object... args) {
        if (!(requester instanceof TracingPlugin) || level != Level.WARNING)
          return;
        final StringBuilder line = new StringBuilder(message);
        for (final Object arg : args)
          line.append(' ').append(arg);
        synchronized (warnings) {
          warnings.add(line.toString());
        }
      }

      @Override
      public void flush() {
      }
    });
    try {
      return action.getAsDouble();
    } finally {
      LogManager.instance().setLogger(previous);
    }
  }
}
