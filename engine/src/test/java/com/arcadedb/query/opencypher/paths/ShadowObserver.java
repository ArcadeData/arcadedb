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

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordEvents;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import com.arcadedb.query.opencypher.planner.GatelessPlan;
import com.arcadedb.query.opencypher.planner.LegacyRoute;
import com.arcadedb.query.opencypher.planner.MatchSegment;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.schema.DocumentType;

import java.io.IOException;
import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Pattern;

/**
 * Shadow mode of the openCypher paths (#15724): counts why every statement of a test run takes the path it takes (the route census of
 * #15593), and runs every statement the optimizer plans on both paths through {@link BothPaths}, keeping what disagrees. A statement
 * that writes is compared in transactions that are rolled back, unless that could change the test ({@link WriteSkip}). Installed for a whole run by {@link ShadowSessionListener}. It never fails a test: whatever it finds goes to the report.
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
  /**
   * The nodes, and the relationships, a graph may hold for a statement that writes to be compared: it is read four times.
   */
  static final         int     MAX_RECORDS      = 500;
  /** The counter of a write that is not compared: WRITE_SKIPPED:reason, WRITE_BY_SEGMENTS_SKIPPED:reason (#15799) or WRITE_BODIES_SKIPPED:reason. */
  private static final String  SKIPPED          = "_SKIPPED:";
  /** Tests that measure what their own thread allocates, which a comparison on that thread adds to. */
  private static final Set<String> MEASURE_THE_THREAD = Set.of("plainCountOverTwoHopsAllocatesNothingPerPath");
  /** A CALL of a procedure, not of a subquery. */
  private static final Pattern PROCEDURE_CALL   = Pattern.compile("(?i)\\bCALL\\s+[`\\w]");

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

    // A statement on the steps may have a body the optimizer plans, which only a run of it tells (#15593)
    final boolean onlyBodies = physicalPlan == null && text != null && BothPaths.HAS_BODY.matcher(text).find();
    if (physicalPlan == null && !onlyBodies)
      return;
    // The verdicts on the statements that write are counted apart from the reads
    final boolean writes = !statement.isReadOnly();
    final String kind = !writes ? "" : onlyBodies ? "WRITE_BODIES" : physicalPlan.hasSegments() ? "WRITE_BY_SEGMENTS" : "WRITE";
    final String skipped = writes ? kind + SKIPPED : "";
    if (text == null) {
      count(verdicts, skipped + "NO_QUERY_TEXT");
      return;
    }
    if (isNondeterministic(text)) {
      count(verdicts, skipped + "NONDETERMINISTIC");
      return;
    }
    if (callsAFunctionOfTheTest(database, text)) {
      count(verdicts, skipped + "FUNCTION_OF_THE_TEST");
      return;
    }
    if (parameters != null && holdsAnObjectOfTheTest(parameters)) {
      count(verdicts, skipped + "OBJECT_OF_THE_TEST_IN_A_PARAMETER");
      return;
    }
    if (measuresTheThread()) {
      count(verdicts, skipped + "TEST_MEASURES_THE_THREAD");
      return;
    }
    if (writes) {
      compareWrite(database, statement, parameters, text, kind);
      return;
    }
    if (isHeard(database, "Read")) {
      count(verdicts, "READ_LISTENER");
      return;
    }

    try (final Footprint footprint = new Footprint(database, false)) {
      // The statement as planned: the text of a UNION branch or of a conditional branch is the whole statement
      final Outcome outcome = BothPaths.compare(database, statement, parameters, text, BUDGET_MILLIS);
      if (!onlyBodies)
        found(database, "", text, outcome);
      else if (outcome.verdict() != Verdict.NOT_OPTIMIZED)
        found(database, "BODIES:", text, outcome);
    } catch (final RuntimeException e) {
      count(verdicts, "SHADOW_ERROR");
      finding(database, "SHADOW_ERROR", text, e.toString());
    }
  }

  /**
   * Compares a statement that writes in two transactions that are rolled back, where a rollback leaves the test as it was, and counts
   * it under the reason ({@link WriteSkip}) where it does not.
   */
  private void compareWrite(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String text, final String kind) {
    final String skipped = kind + SKIPPED;
    final WriteSkip skip = skipOf(database, statement, parameters, text);
    if (skip != null) {
      count(verdicts, skipped + skip);
      return;
    }
    try {
      final Outcome outcome = BothPaths.compareWritesRolledBack(database, statement, parameters, text, BUDGET_MILLIS, MAX_RECORDS);
      // The optimizer had no plan for a body either: nothing was compared
      if (outcome.verdict() != Verdict.NOT_OPTIMIZED || !kind.equals("WRITE_BODIES"))
        found(database, kind + ":", text, outcome);
    } catch (final NotComparableException e) {
      count(verdicts, skipped + e.reason());
      finding(database, skipped + e.reason(), text, e.getMessage());
    } catch (final RuntimeException e) {
      count(verdicts, kind + ":SHADOW_ERROR");
      finding(database, kind + ":SHADOW_ERROR", text, e.toString());
    }
  }

  /** Why a rollback would not take back what a comparison of the statement does, null when it would. */
  static WriteSkip skipOf(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String text) {
    final TransactionContext open = database.isTransactionActive() ? database.getTransaction() : null;
    if (open != null && (!open.hasChangedNothing() || open.holdsExplicitLocks()))
      return WriteSkip.OPEN_TRANSACTION_WITH_CHANGES;
    if (statement.hasSubqueryInTransactions())
      return WriteSkip.IN_TRANSACTIONS;
    if (statement.hasBatchCommittingProcedure() || PROCEDURE_CALL.matcher(text).find())
      return WriteSkip.PROCEDURE_CALL;
    if (isHeard(database, ""))
      return WriteSkip.LISTENER_OR_TRIGGER;
    if (parameters != null && holdsARecord(parameters))
      return WriteSkip.RECORD_IN_A_PARAMETER;
    return null;
  }

  /** Whether a listener is registered whose kind, as {@code beforeCreate}, contains the text given: every one, with an empty text. */
  private static boolean isHeard(final DatabaseInternal database, final String kind) {
    if (database.getSchema().getTriggers().length > 0 || isHeard(database.getEmbedded().getEvents(), kind))
      return true;
    for (final DocumentType type : database.getSchema().getTypes())
      if (isHeard(type.getEvents(), kind))
        return true;
    return false;
  }

  private static boolean isHeard(final RecordEvents events, final String kind) {
    try {
      for (final Field listeners : RecordEventsRegistry.class.getDeclaredFields())
        if (listeners.getType() == List.class && listeners.getName().contains(kind)) {
          listeners.setAccessible(true);
          if (!((List<?>) listeners.get(events)).isEmpty())
            return true;
        }
      return false;
    } catch (final IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  private static boolean holdsARecord(final Object value) {
    return switch (value) {
      case Record record -> true;
      case Map<?, ?> map -> map.values().stream().anyMatch(ShadowObserver::holdsARecord);
      case Collection<?> collection -> collection.stream().anyMatch(ShadowObserver::holdsARecord);
      case Object[] array -> Arrays.stream(array).anyMatch(ShadowObserver::holdsARecord);
      case null, default -> false;
    };
  }

  /** Whether a parameter is a list or a map of a class of the tests, which may count what is read of it. */
  private static boolean holdsAnObjectOfTheTest(final Object value) {
    if (!(value instanceof Map || value instanceof Collection))
      return false;
    final String type = value.getClass().getName();
    if (!type.startsWith("java.") && !type.startsWith("com.arcadedb.serializer."))
      return true;
    return (value instanceof Map<?, ?> map ? map.values() : (Collection<?>) value).stream()
        .anyMatch(ShadowObserver::holdsAnObjectOfTheTest);
  }

  private static boolean measuresTheThread() {
    return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> MEASURE_THE_THREAD.contains(frame.getMethodName())));
  }

  /**
   * Whether the text names a function a test registered, in the registry or in a library of the database: it may count its calls, and
   * the comparison would call it too.
   */
  static boolean callsAFunctionOfTheTest(final DatabaseInternal database, final String queryText) {
    final String text = queryText.replace("`", "").toLowerCase(Locale.ROOT);
    for (final String name : CypherFunctionRegistry.getFunctionNames())
      if (!CypherFunctionRegistry.isBuiltInOrUnregistered(name) && text.contains(name))
        return true;
    if (text.contains("sql.")) {
      final DefaultSQLFunctionFactory functions = ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory();
      for (final String name : functions.getFunctionNames())
        if (!functions.isBuiltIn(name) && text.contains("sql." + name.toLowerCase(Locale.ROOT)))
          return true;
    }
    for (final FunctionLibraryDefinition<?> library : database.getSchema().getFunctionLibraries())
      if (text.contains(library.getName().toLowerCase(Locale.ROOT) + "."))
        return true;
    return false;
  }

  private void found(final DatabaseInternal database, final String prefix, final String text, final Outcome outcome) {
    final boolean differs = outcome.verdict() != Verdict.AGREE && outcome.verdict() != Verdict.COUNT_ONLY
        && outcome.verdict() != Verdict.BOTH_FAILED;
    final String verdict = prefix + (differs && isRunByAUser(database) ? "DIFFERS (run by a user, not shown)" : outcome.verdict());
    count(verdicts, verdict);
    // A write both paths refuse is shown: the comparison may be what makes it fail
    if (differs || outcome.verdict() == Verdict.BOTH_FAILED && prefix.startsWith("WRITE"))
      finding(database, verdict, text, outcome.detail());
  }

  /** Keeps a finding for the report, but none of a statement a user runs: it is only counted, like every other. */
  private void finding(final DatabaseInternal database, final String verdict, final String text, final String detail) {
    if (!isRunByAUser(database))
      findings.computeIfAbsent(verdict, k -> ConcurrentHashMap.newKeySet()).add(oneLine(text) + "\t" + oneLine(detail));
  }

  private static boolean isRunByAUser(final DatabaseInternal database) {
    return DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).getCurrentUser() != null;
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
