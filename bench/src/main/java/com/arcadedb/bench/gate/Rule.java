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
package com.arcadedb.bench.gate;

/** The regression rule: a relative band widened to the measured spread, plus an absolute floor per unit. */
final class Rule {

  static final double MIN_BAND = 0.10;

  /**
   * The minimum band of a correctness {@code check_s}. The check runs once, so it has no spread to widen {@link #MIN_BAND} with,
   * and one sample per night has been seen to rise 15% on perf-01 with no change behind it.
   */
  private static final double CHECK_MIN_BAND = 0.25;

  /**
   * The minimum band of a native {@code peak_rss_bytes}. The native image touches only the part of its fixed 8 GB heap it has needed so
   * far, so the peak moves with the moment its collector runs: it has been seen to move by more than 10% in a third of the nights, both
   * ways. The JVM image holds the whole heap from the start and keeps {@link #MIN_BAND}.
   */
  private static final double NATIVE_RSS_MIN_BAND = 0.25;

  private static final double MS_FLOOR       = 1.0;
  private static final double S_FLOOR        = 0.5;
  private static final double BYTE_FLOOR     = 1048576;
  /** An issue ratio (unit {@code factor}) must move by a whole factor to be news: a ratio near 1 wobbles night to night. */
  private static final double FACTOR_FLOOR   = 1.0;
  /** An issue exponent (unit {@code exponent}) must move by a quarter to be news: a fit over three sizes wobbles too. */
  private static final double EXPONENT_FLOOR = 0.25;

  private Rule() {
  }

  /**
   * The smallest absolute move of a metric of this unit that can be news. Infinite for the informational units {@code flag} (a
   * 0/1 state such as the ramp's {@code ceiling_reached}), {@code steps} (how many steps a ramp ran, which grows with the
   * knee) and {@code changes} (how many times a cluster's leader changed during a repetition, the ha workload's
   * {@code leader_changes}: a failover is an event to look at, not a regression of the engine's speed) and
   * {@code operations} (how many operations a mixed-phase loop completed in a repetition, a sizing check and not a speed) and
   * {@code per_hour} (a soak's leak slope, near zero by design, which the soak case judges against its own limits: relative
   * bands around a near-zero baseline would only judge noise): they are recorded and plotted, never judged.
   */
  static double absoluteFloor(final String unit) {
    if (unit == null)
      return 0;
    return switch (unit) {
      case "flag", "steps", "changes", "operations", "per_hour" -> Double.POSITIVE_INFINITY;
      case "ms" -> MS_FLOOR;
      case "s" -> S_FLOOR;
      case "bytes" -> BYTE_FLOOR;
      case "factor" -> FACTOR_FLOOR;
      case "exponent" -> EXPONENT_FLOOR;
      default -> 0;
    };
  }

  /** (max - min) / median of the repetition values; 0 with fewer than 2 values or a zero median. */
  static double spread(final double median, final double[] values) {
    if (values == null || values.length < 2 || median == 0)
      return 0;
    double min = values[0];
    double max = values[0];
    for (final double v : values) {
      if (v < min)
        min = v;
      if (v > max)
        max = v;
    }
    return (max - min) / Math.abs(median);
  }

  static double minBand(final LineKey key) {
    if ("correctness".equals(key.workload()) && "check_s".equals(key.metric()))
      return CHECK_MIN_BAND;
    return "native".equals(key.variant()) && "peak_rss_bytes".equals(key.metric()) ? NATIVE_RSS_MIN_BAND : MIN_BAND;
  }

  static double band(final Point baseline, final Point newest, final double minBand) {
    return Math.max(Math.max(spread(baseline.median(), baseline.values()), spread(newest.median(), newest.values())), minBand);
  }

  /** Relative change, positive = worse; 0 when the base is 0. */
  static double change(final Point baseline, final Point newest) {
    if (baseline.median() == 0)
      return 0;
    return signedDiff(baseline, newest) / Math.abs(baseline.median());
  }

  /** Compares a metric pair, or a status pair (NaN medians), of a line with the default {@link #MIN_BAND}. */
  static Verdict.Kind compare(final Point baseline, final Point newest) {
    return compare(baseline, newest, MIN_BAND);
  }

  /** Compares a metric pair, or a status pair (NaN medians). */
  static Verdict.Kind compare(final Point baseline, final Point newest, final double minBand) {
    if (isStatus(baseline) || isStatus(newest)) {
      if (baseline.valid() && !newest.valid())
        return Verdict.Kind.WORSE;
      if (!baseline.valid() && newest.valid())
        return Verdict.Kind.BETTER;
      return Verdict.Kind.SAME;
    }
    final double diff = signedDiff(baseline, newest);
    if (Math.abs(newest.median() - baseline.median()) < absoluteFloor(newest.unit()))
      return Verdict.Kind.SAME;
    final boolean zeroBase = baseline.median() == 0;
    final double change = change(baseline, newest);
    final double band = band(baseline, newest, minBand);
    if (zeroBase ? diff > 0 : change > band)
      return Verdict.Kind.WORSE;
    if (zeroBase ? diff < 0 : change < -band)
      return Verdict.Kind.BETTER;
    return Verdict.Kind.SAME;
  }

  private static boolean isStatus(final Point p) {
    return Double.isNaN(p.median());
  }

  /** Positive = worse. */
  private static double signedDiff(final Point baseline, final Point newest) {
    return "higher".equals(newest.better()) ? baseline.median() - newest.median() : newest.median() - baseline.median();
  }
}
