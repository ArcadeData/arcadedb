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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Judges the newest point of each trigger of each line against its baseline. A point of a case during which the host was not quiet
 * ({@link Point#hostNotQuiet()}) is not a measurement: it is never judged, never a baseline and never followed.
 * <p>
 * A release and a status line are compared with the run before them. A nightly metric is noisier than one run can tell, so its baseline is
 * the median of up to {@link #BASELINE_RUNS} runs, and it is worse only when its last two runs are both worse than the runs before them.
 */
final class Judge {

  private static final String NIGHTLY = "nightly";

  static final String[] TRIGGERS = { NIGHTLY, "release" };

  /** How many runs the baseline of a nightly metric is the median of, when there are as many. */
  static final int BASELINE_RUNS = 7;

  private Judge() {
  }

  /** One verdict per (line, trigger) with a newest point, in line key order then nightly before release. */
  static List<Verdict> judge(final Map<LineKey, List<Point>> lines) {
    final List<Verdict> out = new ArrayList<>();
    for (final LineKey key : new TreeSet<>(lines.keySet())) {
      final List<Point> points = lines.get(key);
      final boolean statusLine = LineKey.STATUS.equals(key.metric());
      for (final String trigger : TRIGGERS) {
        final Point newest = newest(points, trigger);
        if (newest == null)
          continue;
        if (NIGHTLY.equals(trigger) && !statusLine) {
          out.add(judgeNightlyMetric(key, points, newest));
          continue;
        }
        final Point baseline = baselineOf(points, newest, statusLine);
        if (baseline == null || (!statusLine && !newest.valid()))
          out.add(new Verdict(key, trigger, Verdict.Kind.NOT_JUDGED, newest, baseline, 0, 0));
        else {
          final double minBand = Rule.minBand(key);
          out.add(new Verdict(key, trigger, Rule.compare(baseline, newest, minBand), newest, baseline, Rule.change(baseline, newest),
              statusLine ? 0 : Rule.band(baseline, newest, minBand)));
        }
      }
    }
    return out;
  }

  /**
   * The verdict of a nightly metric: worse when the newest run and the one before it are both worse than the median of the runs before the
   * two, else better or the same against the median of the runs before the newest. A worse run not confirmed yet is the same.
   */
  private static Verdict judgeNightlyMetric(final LineKey key, final List<Point> points, final Point newest) {
    final List<Point> earlier = newest.valid() ? earlierRuns(points, newest) : List.of();
    if (earlier.isEmpty())
      return new Verdict(key, NIGHTLY, Verdict.Kind.NOT_JUDGED, newest, baselineOf(points, newest, false), 0, 0);
    final double minBand = Rule.minBand(key);
    if (earlier.size() > 1) {
      final List<Point> before = earlier.subList(1, earlier.size());
      final Point baseline = medianOf(before);
      if (Rule.compare(baseline, newest, minBand) == Verdict.Kind.WORSE
          && Rule.compare(baseline, earlier.getFirst(), minBand) == Verdict.Kind.WORSE)
        return new Verdict(key, NIGHTLY, Verdict.Kind.WORSE, newest, baseline, Rule.change(baseline, newest),
            Rule.band(baseline, newest, minBand), before.size());
    }
    final List<Point> window = earlier.subList(0, Math.min(BASELINE_RUNS, earlier.size()));
    final Point baseline = medianOf(window);
    final Verdict.Kind kind = Rule.compare(baseline, newest, minBand) == Verdict.Kind.BETTER ? Verdict.Kind.BETTER : Verdict.Kind.SAME;
    return new Verdict(key, NIGHTLY, kind, newest, baseline, Rule.change(baseline, newest), Rule.band(baseline, newest, minBand), window.size());
  }

  /**
   * The valid runs of the trigger before {@code newest}, newest first, one point per ref (its last measurement): the one that may confirm
   * the newest and the {@link #BASELINE_RUNS} before it.
   */
  private static List<Point> earlierRuns(final List<Point> points, final Point newest) {
    final List<Point> runs = new ArrayList<>(BASELINE_RUNS + 1);
    final Set<String> refs = new HashSet<>();
    refs.add(newest.ref());
    for (int i = points.lastIndexOf(newest) - 1; i >= 0 && runs.size() <= BASELINE_RUNS; i--) {
      final Point p = points.get(i);
      if (p.trigger().equals(newest.trigger()) && p.valid() && refs.add(p.ref()))
        runs.add(p);
    }
    return runs;
  }

  /** The baseline of the runs (newest first): the newest of them, with the median of their medians and of their spreads. */
  private static Point medianOf(final List<Point> runs) {
    final double[] medians = new double[runs.size()];
    final double[] spreads = new double[runs.size()];
    for (int i = 0; i < medians.length; i++) {
      final Point p = runs.get(i);
      medians[i] = p.median();
      spreads[i] = Rule.spread(p.median(), p.values());
    }
    final double median = median(medians);
    final Point last = runs.getFirst();
    return new Point(last.trigger(), last.ref(), last.commit(), last.tag(), last.t(), last.runAt(), last.runId(), last.benchCommit(),
        last.status(), median, Point.valuesOfSpread(median, median(spreads)), last.unit(), last.better());
  }

  private static double median(final double[] values) {
    Arrays.sort(values);
    final int middle = values.length / 2;
    return values.length % 2 == 1 ? values[middle] : (values[middle - 1] + values[middle]) / 2;
  }

  /**
   * The points without the runs of the trigger before the run {@code ref}: a maintainer accepted the level of that run, so the runs before
   * it are no baseline any more. The points as they are when they hold no such run.
   */
  static List<Point> since(final List<Point> points, final String trigger, final String ref) {
    int from = -1;
    for (int i = 0; i < points.size() && from < 0; i++)
      if (trigger.equals(points.get(i).trigger()) && points.get(i).ref().equals(ref))
        from = i;
    if (from < 0)
      return points;
    final List<Point> kept = new ArrayList<>(points.size());
    for (int i = 0; i < points.size(); i++)
      if (i >= from || !trigger.equals(points.get(i).trigger()))
        kept.add(points.get(i));
    return kept;
  }

  /** The last point of the trigger measured on a quiet host, or null. */
  static Point newest(final List<Point> points, final String trigger) {
    for (int i = points.size() - 1; i >= 0; i--)
      if (trigger.equals(points.get(i).trigger()) && !points.get(i).hostNotQuiet())
        return points.get(i);
    return null;
  }

  /**
   * The runs of the trigger measured after {@code lastRun}, oldest first in the judge's order, one point per ref (its last measurement):
   * every run a tracked line has to be followed through, so a worse run between two invocations still resets its streak. Empty when the
   * newest run is {@code lastRun}; only the newest run when {@code lastRun} is not among the points.
   */
  static List<Point> runsAfter(final List<Point> points, final String trigger, final String lastRun) {
    int from = -1;
    for (int i = points.size() - 1; i >= 0; i--)
      if (trigger.equals(points.get(i).trigger()) && points.get(i).ref().equals(lastRun)) {
        from = i;
        break;
      }
    if (from < 0) {
      final Point newest = newest(points, trigger);
      return newest == null ? List.of() : List.of(newest);
    }
    final LinkedHashMap<String, Point> byRef = new LinkedHashMap<>();
    for (int i = from + 1; i < points.size(); i++) {
      final Point p = points.get(i);
      if (!trigger.equals(p.trigger()) || p.ref().equals(lastRun) || p.hostNotQuiet())
        continue;
      byRef.remove(p.ref());
      byRef.put(p.ref(), p);
    }
    return new ArrayList<>(byRef.values());
  }

  /**
   * The nearest earlier point of the same trigger and a different ref, measured on a quiet host: the first valid one for a metric line,
   * whatever its status for the status line. Null if none.
   */
  static Point baselineOf(final List<Point> points, final Point newest, final boolean statusLine) {
    final int idx = points.lastIndexOf(newest);
    for (int i = (idx < 0 ? points.size() : idx) - 1; i >= 0; i--) {
      final Point p = points.get(i);
      if (!p.trigger().equals(newest.trigger()) || p.ref().equals(newest.ref()) || p.hostNotQuiet())
        continue;
      if (statusLine || p.valid())
        return p;
    }
    return null;
  }
}
