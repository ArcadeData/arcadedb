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
package com.arcadedb.query.sql.executor;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;
import com.arcadedb.utility.TimeBoundRegex;

import java.util.Map;

/**
 * Basic interface for commands. Manages the context variables during execution.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
@ExcludeFromJacocoGeneratedReport
public interface CommandContext {
  Object getVariablePath(String name);

  Object getVariablePath(String name, Object iDefault);

  Object getVariable(String name);

  Object getVariable(String name, Object iDefaultValue);

  CommandContext setVariable(String name, Object iValue);

  /**
   * Returns a value from an internal cache whose key is opaque: unlike {@link #getVariable(String)}, the name is never
   * interpreted as a {@code $var.field} nested path, so it can safely embed user data (e.g. a full-text query string with
   * dots). Used to memoize per-query computations within a command execution. Returns {@code null} if absent.
   */
  Object getCachedValue(String key);

  /**
   * Stores a value in the opaque internal cache. See {@link #getCachedValue(String)}.
   */
  CommandContext setCachedValue(String key, Object value);

  /**
   * Returns the absolute {@code arcadedb.command.regexTimeout} deadline (see {@link TimeBoundRegex#newDeadline(long)})
   * every regex evaluated through this command must finish by, resolved from
   * {@link GlobalConfiguration#COMMAND_REGEX_TIMEOUT} on first use and then fixed - like
   * {@link #getCommandDeadline()}, and for the same reason: a bound that restarts is not a bound.
   * <p>
   * One deadline per command rather than one per call site. Every site that bounds a regex against catastrophic
   * backtracking needs to share a budget across a series of matches (issue #5886), and the deadline used to live
   * in {@link #getCachedValue(String)} under a key each site chose for itself. That gave a query as many budgets
   * as it used regex features, and - because {@link #copy()} does not copy that cache - gave each parallel
   * bucket-scan worker one more, so a type scanned across N buckets was bounded by {@code N * timeoutMillis}
   * (issue #6304). Carried on the context and resolved before copying, it is one budget for the whole command,
   * however the command is decomposed. It also removes the key-collision hazard that shipped a real bug: a fixed
   * {@code "MATCHES_DEADLINE"} key collided with the pattern cache's {@code "MATCHES_" + <regex text>} keys for
   * the literal pattern text {@code DEADLINE}.
   * <p>
   * With the setting disabled the resolution costs no clock read at all - {@link TimeBoundRegex#newDeadline(long)}
   * answers {@link Long#MAX_VALUE} for a non-positive timeout.
   */
  long getRegexDeadline();

  /**
   * Returns {@code arcadedb.command.timeout} in milliseconds for this context's database, or {@code 0} when the
   * setting is disabled. Resolved once and remembered, so the hot paths that build a {@link WorkGuard} per
   * batch do not re-read the configuration.
   */
  long getCommandTimeout();

  /**
   * Returns the absolute epoch-millis instant past which this command must stop, or {@link Long#MAX_VALUE} when
   * {@code arcadedb.command.timeout} is disabled.
   * <p>
   * The deadline is computed on first use and then fixed for the lifetime of the context, and a context without
   * one of its own inherits its parent's. That is what makes the setting mean "no command runs longer than X"
   * rather than "no single step runs longer than X": a subquery, a {@code CALL} into a procedure or a per-row
   * expansion that builds its own guard all land on the same instant instead of each starting a fresh budget
   * (issue #6266).
   */
  long getCommandDeadline();

  /**
   * Names the bound {@link #getCommandDeadline()} currently expresses, for the abort message - e.g.
   * {@code "arcadedb.command.timeout of 30000ms"} or {@code "TIMEOUT clause of 50ms"}. Read only on the failure
   * path, so it costs nothing while the command is running.
   */
  String getCommandDeadlineDescription();

  /**
   * Pins this context's deadline to an already-computed instant, overriding whatever it would have resolved to,
   * and says what to call that bound when a check aborts on it.
   * <p>
   * Two callers need this. A nested plan runs with a context of its own and pins the outer command's instant, so
   * that nesting cannot buy extra budget. A SQL {@code TIMEOUT} clause is resolved by the planner rather than
   * from the configuration, so the statement's own bound has to be published here or the in-loop guards - which
   * read the deadline off this context - would never see it (issue #6266).
   * <p>
   * Every value is honoured, including {@code 0} - which pins a deadline already in the past, so the next check
   * aborts - and {@link Long#MAX_VALUE}, which lifts the bound entirely. The one exception is
   * {@link Long#MIN_VALUE}, which the implementation reserves as its "not resolved yet" marker and will
   * therefore re-resolve rather than pin. Nothing can produce it - an epoch-millis instant that far in the past
   * has no meaning and no arithmetic here reaches it - so it is named only so the next reader does not have to
   * rediscover it.
   */
  default void setCommandDeadline(final long deadlineEpochMillis, final String description) {
    setCommandDeadline(deadlineEpochMillis, description, false);
  }

  /**
   * As {@link #setCommandDeadline(long, String)}, additionally saying what reaching the deadline means.
   *
   * @param yieldPartialResults {@code true} for a bound that asks for the rows produced so far rather than for a
   *                            failure - a SQL {@code TIMEOUT n RETURN} clause. See
   *                            {@link #isCommandDeadlinePartial()}.
   */
  void setCommandDeadline(long deadlineEpochMillis, String description, boolean yieldPartialResults);

  /**
   * Whether reaching {@link #getCommandDeadline()} means "stop and yield what you have" rather than "fail".
   * <p>
   * Only a SQL {@code TIMEOUT n RETURN} clause sets this. A guard that reaches such a deadline raises
   * {@link com.arcadedb.exception.PartialResultTimeoutException} instead of a plain
   * {@link com.arcadedb.exception.TimeoutException}, and the step owning the clause turns that into the end of its
   * result set. Without the distinction the clause could not be enforced inside a scan loop at all: a guard can
   * only stop by throwing, and throwing is exactly what {@code RETURN} promises not to do (issue #6304).
   */
  boolean isCommandDeadlinePartial();

  CommandContext incrementVariable(String getNeighbors);

  Map<String, Object> getVariables();

  CommandContext getParent();

  /**
   * The heap the buffers of this command's query hold, which reserves them from the budget every query in the JVM shares
   * (issue #8591): the tracker of the root context, handed out as well by every context derived from it, so sub-queries
   * and parallel-scan workers charge the query they work for. Null when the context belongs to no query.
   */
  default QueryHeapTracker getQueryHeapTracker() {
    final CommandContext parent = getParent();
    return parent != null ? parent.getQueryHeapTracker() : null;
  }

  /**
   * The lookup that answers the incoming side of the unidirectional edge types for this command's query (issue #8625):
   * the root context's, handed out by every context derived from it, so the scan it builds once serves the whole query.
   * Null when the context belongs to no query.
   */
  default IncomingEdgeLookup getIncomingEdgeLookup() {
    final CommandContext parent = getParent();
    return parent != null ? parent.getIncomingEdgeLookup() : null;
  }

  /**
   * The graph views the statement this command belongs to has pinned (issue #10415): the scope the statement opened, handed out
   * by every context derived from it, so every operator of the statement reads one snapshot of each view. Null when no statement
   * opened one, and never created here: a scope created at the root of a script would outlive the statement that asked.
   */
  default GraphViewPins getGraphViewPins() {
    final CommandContext parent = getParent();
    return parent != null ? parent.getGraphViewPins() : null;
  }

  /**
   * The registry entry of the statement this command belongs to, whose termination the command's
   * {@link WorkGuard}s obey (issue #9680): the parent's, and at the root the one published on the thread that runs the
   * statement. Null when nothing registered the statement, as for every embedded call.
   */
  default RunningQuery getRunningQuery() {
    final CommandContext parent = getParent();
    return parent != null ? parent.getRunningQuery() : RunningQuery.current();
  }

  /**
   * The transaction levels the caller had open when the SQL script this command belongs to started (issue #14961): the script's own
   * {@code BEGIN}s are the levels above it, and a {@code COMMIT} or {@code ROLLBACK} reached with none of them open has no
   * {@code BEGIN} of its own. {@code -1} outside a script, where such a statement ends whatever transaction is open.
   */
  default int getScriptCallerTransactionLevels() {
    final CommandContext parent = getParent();
    return parent != null ? parent.getScriptCallerTransactionLevels() : -1;
  }

  /**
   * Whether this command runs under a row of an enclosing statement: a context above holds, as {@code current}, the row the
   * enclosing scan is on, which a correlated subquery or a per-row LET reads as {@code $parent.$current}. Such a command must
   * scan on the thread that holds the row (issue #10609): a record is not shared between threads, so workers of its own would
   * read the row of the enclosing thread concurrently. The same for the root of a MATCH node fetched for every partial row it
   * reads as {@code $matched} (issue #13415). False for a statement of its own, and for a FROM-subquery or a LET of the whole
   * statement, which run before any row.
   */
  default boolean isUnderEnclosingRow() {
    return false;
  }

  /**
   * Whether this context, or one above it, holds the row {@link #isUnderEnclosingRow()} looks for: what a context asks the one above
   * it. Asked from context to context instead of walked with {@link #getParent()}, which does not always answer the context itself:
   * a remembered subquery hands out a view of it, behind which the row was not seen, and which takes a walk through it for a read of
   * the outer query (issue #15917).
   */
  default boolean holdsEnclosingRow() {
    return isUnderEnclosingRow();
  }

  /**
   * Whether the statement that runs in this context belongs to a query, which only reads: the scripts it calls run in a
   * {@link com.arcadedb.database.ReadOnlyScope}. A context nested in one that is read-only is read-only too.
   */
  default boolean isReadOnly() {
    return false;
  }

  CommandContext setParent(CommandContext parentContext);

  CommandContext setChild(CommandContext context);

  boolean isProfiling();

  CommandContext setProfiling(boolean profilingEnabled);

  Map<String, Object> getInputParameters();

  void setInputParameters(Map<String, Object> inputParameters);

  /**
   * Creates a copy of execution context.
   */
  CommandContext copy();

  DatabaseInternal getDatabase();

  QueryStatistics getStatistics();

  void setStatistics(QueryStatistics statistics);

  void declareScriptVariable(String varName);

  boolean isScriptVariableDeclared(String varName);

  ContextConfiguration getConfiguration();

  void setConfiguration(ContextConfiguration configuration);

  CommandContext getContextDeclaredVariable(String varName);

  /** Context variable name set to {@code true} when CSR (Graph Analytical View) acceleration was used during execution. */
  String CSR_ACCELERATED_VAR = "_csrAccelerated";

  /** Partition-pruned bucket file ids ({@link com.arcadedb.utility.IntHashSet}) for the FROM type named in {@link #PARTITION_PRUNED_TYPE_NAME_VAR}. Single-valued: only one partitioned FROM type per query (issue #4087). */
  String PARTITION_PRUNED_BUCKET_FILE_IDS_VAR = "_partitionPrunedBucketFileIds";

  /** Companion to {@link #PARTITION_PRUNED_BUCKET_FILE_IDS_VAR}: the FROM type name the prune was derived from. Consumers must match before applying. */
  String PARTITION_PRUNED_TYPE_NAME_VAR = "_partitionPrunedTypeName";
}
