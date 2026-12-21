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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import com.arcadedb.query.opencypher.planner.GatelessPlan;
import com.arcadedb.query.opencypher.planner.LegacyRoute;
import com.arcadedb.query.opencypher.planner.MatchSegment;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Pattern;

/**
 * Shadow mode of the openCypher paths (#15724): counts why every statement of a test run takes the path it takes (the route census of
 * #15593), and runs every read-only statement the optimizer plans on both paths through {@link BothPaths}, keeping what disagrees.
 * Installed for a whole run by {@link ShadowSessionListener}. It never fails a test: whatever it finds goes to the report.
 */
public final class ShadowObserver implements CypherPlanningObserver {
  /**
   * Functions whose value differs between two runs of one statement: such a statement is counted, never compared. The clock of a
   * statement or a transaction is one of them: each path is a statement of its own.
   */
  private static final Pattern NONDETERMINISTIC = Pattern.compile("(?i)"//
      + "\\b(rand|randomUUID|timestamp|sysdate|uuid|(apoc\\.)?create\\.uuid\\w*|(apoc\\.)?text\\.random|apoc\\.coll\\.shuffle"
      + "|apoc\\.coll\\.randomItems?|(apoc\\.)?date\\.currentTimestamp)\\s*\\("//
      + "|\\b(datetime|date|time|localdatetime|localtime)\\s*\\(\\s*(\\)|\\{\\s*timezone\\s*:[^,}]*\\}|'[A-Za-z]+/[A-Za-z_/]+'\\s*\\))"//
      + "|\\b(datetime|date|time|localdatetime|localtime)\\.(realtime|statement|transaction)\\s*\\(");
  private static final int     SAMPLES          = 5;
  /** How long each path of one comparison may run: a legacy path can take far longer than a test run can wait (#15432). */
  private static final long    BUDGET_MILLIS    = 10_000;

  private final Map<String, LongAdder>               routes    = new ConcurrentHashMap<>();
  private final Map<String, Set<String>>             samples   = new ConcurrentHashMap<>();
  private final Map<String, LongAdder>               verdicts  = new ConcurrentHashMap<>();
  private final Map<String, Set<String>>             findings  = new ConcurrentHashMap<>();
  /**
   * The routes already counted, one per statement text: the optimizer's plans are cached and planned once, every other plan is
   * planned again at each execution, so counting plannings would rank the legacy routes by how often a test repeats them. The
   * comparison still runs at every planning: the same text meets other data in another test.
   */
  private final Set<String>                          counted   = ConcurrentHashMap.newKeySet();
  /** The same for the plans built without the gate, by the statement object, which a body planned once per row repeats. */
  private final Map<CypherStatement, Set<GatelessPlan>> gateless = Collections.synchronizedMap(new WeakHashMap<>());

  @Override
  public void routed(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String queryText, final LegacyRoute route, final OptimizerDecline decline, final boolean optimizerFailed,
      final PhysicalPlan physicalPlan) {
    if (BothPaths.isComparing())
      return;

    final String key;
    if (route != null)
      key = "ROUTE:" + route;
    else if (decline != null)
      key = "DECLINE:" + decline;
    else if (optimizerFailed)
      key = "OPTIMIZER_FAILED";
    else if (physicalPlan != null && physicalPlan.hasSegments())
      key = "OPTIMIZER_BY_SEGMENTS";
    else if (physicalPlan != null)
      key = "OPTIMIZER";
    else
      key = "NO_PLAN_NO_REASON";
    final String text = queryText != null ? withoutBranchKey(queryText) : null;
    if (counted.add(key + "\t" + (text != null ? text : System.identityHashCode(statement)))) {
      count(routes, key);
      sample(key, text);
    }

    if (physicalPlan == null)
      return;
    if (!statement.isReadOnly()) {
      count(verdicts, "WRITE_SKIPPED");
      return;
    }
    if (queryText == null) {
      count(verdicts, "NO_QUERY_TEXT");
      return;
    }
    if (isNondeterministic(text)) {
      count(verdicts, "NONDETERMINISTIC");
      return;
    }

    try {
      // The statement as planned: the text of a UNION branch or of a conditional branch is the whole statement
      final Outcome outcome = BothPaths.compare(database, statement, parameters, text, BUDGET_MILLIS);
      count(verdicts, outcome.verdict().name());
      if (outcome.verdict() != Verdict.AGREE && outcome.verdict() != Verdict.COUNT_ONLY && outcome.verdict() != Verdict.BOTH_FAILED)
        findings.computeIfAbsent(outcome.verdict().name(), k -> ConcurrentHashMap.newKeySet())
            .add(oneLine(text) + "\t" + oneLine(outcome.detail()));
    } catch (final RuntimeException e) {
      count(verdicts, "SHADOW_ERROR");
      findings.computeIfAbsent("SHADOW_ERROR", k -> ConcurrentHashMap.newKeySet()).add(oneLine(text) + "\t" + oneLine(e.toString()));
    }
  }

  /**
   * Counts the route of each run of MATCH clauses of a statement planned by its runs (#15769), once per run of a statement text: what
   * the optimizer planned ({@code SEGMENT:OPTIMIZER}), what stayed on the steps and why ({@code SEGMENT_ROUTE:...},
   * {@code SEGMENT_DECLINE:...}).
   */
  @Override
  public void segmentRouted(final CypherStatement statement, final String queryText, final MatchSegment segment,
      final LegacyRoute route, final OptimizerDecline decline) {
    if (BothPaths.isComparing())
      return;
    final String key;
    if (route != null)
      key = "SEGMENT_ROUTE:" + route;
    else if (decline != null)
      key = "SEGMENT_DECLINE:" + decline;
    else
      key = "SEGMENT:OPTIMIZER";
    final String text = queryText != null ? withoutBranchKey(queryText) : null;
    if (counted.add(key + "\t" + segment.firstClause() + "\t" + (text != null ? text : System.identityHashCode(statement)))) {
      count(routes, key);
      sample(key, text);
    }
  }

  /**
   * The text of a branch of a conditional query is its plan-cache key, {@code "\0WHEN#<i>\0<query>"} or {@code "\0ELSE\0<query>"}:
   * the query, behind the key's prefix.
   */
  private static String withoutBranchKey(final String queryText) {
    if (queryText.isEmpty() || queryText.charAt(0) != '\u0000')
      return queryText;
    final int end = queryText.indexOf('\u0000', 1);
    return end < 0 ? queryText : queryText.substring(end + 1);
  }

  static boolean isNondeterministic(final String queryText) {
    return NONDETERMINISTIC.matcher(queryText).find();
  }

  @Override
  public void plannedWithoutGate(final GatelessPlan site, final CypherStatement statement) {
    if (!BothPaths.isComparing() && gateless.computeIfAbsent(statement, s -> EnumSet.noneOf(GatelessPlan.class)).add(site))
      count(routes, "GATELESS:" + site);
  }

  /**
   * How many times {@code key} was counted, a route key ({@code ROUTE:...}, {@code GATELESS:...}, {@code SEGMENT_ROUTE:...}) or a
   * verdict.
   */
  public long count(final String key) {
    final LongAdder adder = routes.containsKey(key) ? routes.get(key) : verdicts.get(key);
    return adder == null ? 0 : adder.sum();
  }

  /** Writes the census and the findings as TSV, one section per {@code # name} line. */
  public void writeReport(final Path file) throws IOException {
    Files.createDirectories(file.toAbsolutePath().getParent());
    try (final PrintWriter out = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
      out.println("# routes");
      for (final Map.Entry<String, Long> entry : ranked(routes)) {
        out.println(entry.getKey() + "\t" + entry.getValue());
        for (final String sample : samples.getOrDefault(entry.getKey(), Set.of()))
          out.println("  sample\t" + sample);
      }
      out.println("# verdicts");
      for (final Map.Entry<String, Long> entry : ranked(verdicts))
        out.println(entry.getKey() + "\t" + entry.getValue());
      out.println("# mismatches");
      for (final Map.Entry<String, Set<String>> entry : findings.entrySet())
        for (final String finding : entry.getValue())
          out.println(entry.getKey() + "\t" + finding);
    }
  }

  private static List<Map.Entry<String, Long>> ranked(final Map<String, LongAdder> counts) {
    final List<Map.Entry<String, Long>> entries = new ArrayList<>();
    for (final Map.Entry<String, LongAdder> entry : counts.entrySet())
      entries.add(Map.entry(entry.getKey(), entry.getValue().sum()));
    entries.sort(Map.Entry.<String, Long>comparingByValue().reversed());
    return entries;
  }

  private static void count(final Map<String, LongAdder> counts, final String key) {
    counts.computeIfAbsent(key, k -> new LongAdder()).increment();
  }

  private void sample(final String key, final String queryText) {
    if (queryText == null)
      return;
    final Set<String> keySamples = samples.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet());
    if (keySamples.size() < SAMPLES)
      keySamples.add(oneLine(queryText));
  }

  private static String oneLine(final String text) {
    return text == null ? "" : text.replace('\n', ' ').replace('\r', ' ').replace('\t', ' ');
  }
}
