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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.parser.RecordAttribute;
import com.arcadedb.utility.TimeBoundRegex;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Basic implementation of CommandContext interface that stores variables in a map. Supports parent/child context to build a tree
 * of contexts. If a variable is not found on current object the search is applied recursively on child contexts.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class BasicCommandContext implements CommandContext {
  protected          DatabaseInternal     database;
  protected          boolean              recordMetrics           = false;
  protected          CommandContext       parent;
  protected          CommandContext       child;
  protected          Map<String, Object>  variables;
  protected          QueryStatistics      statistics;
  protected          Map<String, Object>  cachedValues;
  protected          Map<String, Object>  inputParameters;
  protected          ContextConfiguration configuration           = new ContextConfiguration();
  protected final    Set<String>          declaredScriptVariables = new HashSet<>();
  protected          boolean              profiling               = false;
  /**
   * Whether no record a row of the command holds can be older than the transaction's own copy of it: true only for a
   * command that writes nothing and is not nested in one that does, so no row can hold a record from before a write of it.
   * Lets a sort, an aggregation or the eager barrier hand its rows out without looking up the transaction's written copy of
   * every record they hold (issue #12565). False, the safe answer, unless the command's planner sets it.
   */
  protected          boolean              currentRecordsOnly      = false;
  /** Whether the statement runs for a query, which only reads. See {@link #isReadOnly()}. */
  protected          boolean              readOnly                = false;
  /**
   * {@link Long#MIN_VALUE} means "not resolved yet" for the two fields below.
   * <p>
   * The three resolvers that read them do a lazy check-then-set on a volatile without synchronizing, and the
   * race that allows is tolerated deliberately: two threads resolving concurrently walk the same parent chain
   * and read the same configuration, so they converge on equivalent values, and the loser's write is equivalent
   * to the winner's. Locking here would put a monitor on a path taken once per batch by every guarded loop in
   * the engine to protect a computation that is idempotent by construction. The one value that is <em>not</em>
   * idempotent - the clock read - is why {@link #copy()} resolves before copying rather than letting each
   * worker resolve its own.
   * <p>
   * The sentinel is outside the value domain rather than a plausible instant, so that no legitimate value can
   * be mistaken for "unresolved": a pinned deadline of {@code 0} means "already expired", which a caller may
   * well want and which a {@code 0} sentinel would have silently discarded on the next read.
   */
  private static final long               UNRESOLVED              = Long.MIN_VALUE;
  /** {@code arcadedb.command.timeout} in ms. See {@link #getCommandTimeout()}. */
  protected volatile long                 commandTimeout          = UNRESOLVED;
  /** Absolute epoch-millis deadline. See {@link #getCommandDeadline()}. */
  protected volatile long                 commandDeadline         = UNRESOLVED;
  /** What to call the bound above when a check aborts on it. See {@link #getCommandDeadlineDescription()}. */
  protected volatile String               commandDeadlineDescription;
  /** Whether reaching the bound above yields rather than fails. See {@link #isCommandDeadlinePartial()}. */
  protected volatile boolean              commandDeadlinePartial  = false;
  /** Absolute {@link System#nanoTime()} deadline for regex evaluation. See {@link #getRegexDeadline()}. */
  protected volatile long                 regexDeadline           = UNRESOLVED;
  /** Created by the root context on first use. See {@link #getQueryHeapTracker()}. */
  private volatile   QueryHeapTracker     queryHeapTracker;
  /** Created by the root context on first use. See {@link #getIncomingEdgeLookup()}. */
  private volatile   IncomingEdgeLookup   incomingEdgeLookup;
  /** Set by the statement that opens a scope. See {@link #getGraphViewPins()}. */
  private volatile   GraphViewPins        graphViewPins;
  /** Set on the root context of a SQL script. See {@link #getScriptCallerTransactionLevels()}. */
  private            int                  scriptCallerTransactionLevels = -1;
  /**
   * The registry entry of the statement, captured from the thread that builds the context (issue #9680). Captured at
   * construction rather than resolved on first use: a root context can be read first by a parallel worker, on a thread
   * that has no entry published. See {@link #getRunningQuery()}.
   */
  private            RunningQuery         runningQuery            = RunningQuery.current();
  /**
   * The budget published with {@link CommandTimeoutOverride} on the thread that builds the context, captured at construction for
   * the same reason as {@link #runningQuery}: the budget is resolved lazily, and a root context can be resolved first by a
   * parallel worker, on a thread that publishes none, which then resolved "no timeout" for the whole command (issue #10609).
   * {@code -1} for none. Only a root context reads it: a derived one takes its parent's.
   */
  private final      long                 forwardedTimeout        = CommandTimeoutOverride.get();
  /**
   * The statement whose function or trigger the thread that builds the context is running, captured at construction like
   * {@link #runningQuery}: what the body of a function or of a trigger runs is part of that statement and ends with its deadline.
   * {@code null} outside user code, or when that statement has no deadline. Only a root context reads it.
   */
  private final      CommandContext       userCodeStatement       = StatementDeadlineScope.ofUserCode();

  @Override
  public Object getVariablePath(final String name) {
    return getVariablePath(name, null);
  }

  @Override
  public Object getVariablePath(String name, final Object iDefault) {
    if (name == null)
      return iDefault;

    Object result;

    int pos = name.indexOf('.');
    String firstPart = pos > -1 ? name.substring(0, pos) : name;
    String otherParts = pos > -1 ? name.substring(pos + 1) : "";

    if (firstPart.startsWith("$"))
      firstPart = firstPart.substring(1);

    if ("CONTEXT".equalsIgnoreCase(firstPart))
      result = getVariables();
    else if ("PARENT".equalsIgnoreCase(firstPart)) {
      if (parent != null && !otherParts.isEmpty())
        return parent.getVariablePath(otherParts);
      result = parent;

    } else if ("ROOT".equalsIgnoreCase(firstPart)) {
      CommandContext p = this;
      while (p.getParent() != null)
        p = p.getParent();

      if (p != null && !otherParts.isEmpty())
        return p.getVariablePath(otherParts);

      result = p;
    } else {
      if (variables != null && variables.containsKey(firstPart))
        result = variables.get(firstPart);
      else {
        if (child != null)
          result = child.getVariablePath(firstPart);
        else
          result = getVariableFromParentHierarchy(firstPart);
      }

      // Fallback to database global variables if not found in context
      if (result == null && database != null)
        result = database.getGlobalVariable(firstPart);

      while (!otherParts.isEmpty()) {
        pos = otherParts.indexOf('.');
        firstPart = pos > -1 ? otherParts.substring(0, pos) : otherParts;
        otherParts = pos > -1 ? otherParts.substring(pos + 1) : "";

        if (result instanceof Result result1) {
          // Record attributes as the projection reads them: off the record, or off the row when it wraps none (issue #11131)
          if (RecordAttribute.isRowAttribute(firstPart))
            result = RecordAttribute.resolve(result1, firstPart);
          else
            result = result1.getProperty(firstPart);
        } else if (result instanceof Map map)
          result = map.get(firstPart);
        else if (result instanceof Document document) {
          // Handle special metadata properties that are not stored in the document
          if (RecordAttribute.isRowAttribute(firstPart))
            result = RecordAttribute.evaluateOnRecord(document, firstPart);
          else
            result = document.get(firstPart);
        }

      }
    }

    return result != null ? result : iDefault;
  }

  public Object getVariable(final String name) {
    return getVariable(name, null);
  }

  public Object getVariable(String name, final Object defaultValue) {
    if (name == null)
      return defaultValue;

    Object result;

    if (name.startsWith("$"))
      name = name.substring(1);

    String fieldName = null;
    if (name.contains(".")) {
      final String[] parts = name.split("\\.");
      if (parts.length > 2) {
        throw new CommandSQLParsingException(
            "Nested property access is not supported in this context: " + name);
      }
      name = parts[0];
      if (parts.length > 1) {
        fieldName = parts[1];
      }
    }

    if ("CONTEXT".equalsIgnoreCase(name))
      result = getVariables();
    else if ("PARENT".equalsIgnoreCase(name))
      result = parent;
    else if ("ROOT".equalsIgnoreCase(name)) {
      CommandContext p = this;
      while (p.getParent() != null)
        p = p.getParent();
      result = p;

    } else {
      if (variables != null && variables.containsKey(name))
        result = variables.get(name);
      else {
        if (child != null)
          result = child.getVariable(name);
        else
          result = getVariableFromParentHierarchy(name);
      }
    }

    // Fallback to database global variables if not found in context
    if (result == null && database != null)
      result = database.getGlobalVariable(name);

    if (fieldName != null) {
      // record attributes as getVariablePath() reads them: off the record, or off the row when it wraps none (issue #11131)
      if (result instanceof Result result1)
        result = RecordAttribute.isRowAttribute(fieldName) ? RecordAttribute.resolve(result1, fieldName) : result1.getProperty(fieldName);
    }
    return result != null ? result : defaultValue;
  }

  @Override
  public Object getCachedValue(final String key) {
    if (key == null)
      return null;

    if (cachedValues != null && cachedValues.containsKey(key))
      return cachedValues.get(key);

    if (child != null)
      return child.getCachedValue(key);

    return getCachedValueFromParentHierarchy(key);
  }

  @Override
  public CommandContext setCachedValue(final String key, final Object value) {
    if (key == null)
      return this;

    if (value == null) {
      if (cachedValues != null)
        cachedValues.remove(key);
    } else {
      if (cachedValues == null)
        cachedValues = new HashMap<>();
      cachedValues.put(key, value);
    }
    return this;
  }

  protected Object getCachedValueFromParentHierarchy(final String key) {
    if (cachedValues != null && cachedValues.containsKey(key))
      return cachedValues.get(key);

    if (parent instanceof BasicCommandContext context)
      return context.getCachedValueFromParentHierarchy(key);

    return null;
  }

  protected Object getVariableFromParentHierarchy(final String name) {
    if (this.variables != null && variables.containsKey(name)) {
      return variables.get(name);
    }
    if (parent instanceof BasicCommandContext context) {
      return context.getVariableFromParentHierarchy(name);
    }
    return null;
  }

  /**
   * The value this context itself binds to {@code name}, null when it binds none. Unlike {@link #getVariable(String)}, it does
   * not fall back to the child, the parent contexts or the database's global variables: it is the binding
   * {@link #setVariable(String, Object)} replaces, so a caller that binds a name for a while saves it with this method and
   * gives it back with {@code setVariable}, leaving the context as it was (issue #13766).
   */
  Object getOwnVariable(String name) {
    if (variables == null || name == null)
      return null;
    if (name.startsWith("$"))
      name = name.substring(1);
    return variables.get(name);
  }

  public CommandContext setVariable(String name, final Object value) {
    if (name == null)
      return null;

    if (name.startsWith("$"))
      name = name.substring(1);

    if (value == null) {
      if (variables != null)
        variables.remove(name);
    } else {
      init();
      variables.put(name, value);
    }

    return this;
  }

  @Override
  public long getCommandTimeout() {
    if (commandTimeout == UNRESOLVED) {
      if (parent != null) {
        final long inherited = parent.getCommandTimeout();
        // The contexts above know no database, so they could not read the setting: this one can
        commandTimeout = inherited <= 0 && readsBudgetFromItsOwnDatabase() ?
            CommandTimeoutOverride.effectiveTimeout(database, forwardedTimeout) :
            inherited;
      } else
        // The budget a peer forwarded this request with takes the place of this node's own setting, so the node that
        // forwarded it and this one enforce the same number (issue #8313).
        commandTimeout = CommandTimeoutOverride.effectiveTimeout(getDatabase(), forwardedTimeout);
    }
    return commandTimeout;
  }

  @Override
  public long getCommandDeadline() {
    if (commandDeadline == UNRESOLVED) {
      if (parent != null) {
        commandDeadlinePartial = parent.isCommandDeadlinePartial();
        final long inherited = parent.getCommandDeadline();
        if (inherited == Long.MAX_VALUE && readsBudgetFromItsOwnDatabase()) {
          // The contexts above know no database, so nothing they hold is a bound: this context starts the clock
          final long timeout = getCommandTimeout();
          if (timeout > 0) {
            commandDeadlineDescription = GlobalConfiguration.COMMAND_TIMEOUT.getKey() + " of " + timeout + "ms";
            commandDeadline = StatementTimeouts.deadlineIn(timeout);
          } else
            commandDeadline = Long.MAX_VALUE;
        } else
          commandDeadline = inherited;
      } else {
        final long timeout = getCommandTimeout();
        // The clock is read here and never again: everything downstream compares against this one instant, so
        // a statement cannot buy itself more time by nesting. The sum saturates: a timeout of Long.MAX_VALUE is a
        // deadline that never comes, not one already past (issue #15056).
        final long deadline = timeout > 0 ? StatementTimeouts.deadlineIn(timeout) : Long.MAX_VALUE;
        if (userCodeStatement != null && userCodeStatement.getCommandDeadline() < deadline) {
          // Never partial: the TIMEOUT clause that asked for the rows produced so far is not one of this statement
          commandDeadlineDescription = userCodeStatement.getCommandDeadlineDescription();
          commandDeadline = userCodeStatement.getCommandDeadline();
        } else
          commandDeadline = deadline;
      }
    }
    return commandDeadline;
  }

  /**
   * Whether this context knows a database that the contexts above it do not: a statement run under a root context that was
   * never given one. Such a root resolves every setting against no database, which reads as "no bound" for the command
   * timeout, so a context in that position resolves the budgets itself instead of inheriting them. A context that has a
   * database above it inherits as always, so the command still has one clock, started at its root.
   */
  private boolean readsBudgetFromItsOwnDatabase() {
    return database != null && parent != null && parent.getDatabase() == null;
  }

  @Override
  public String getCommandDeadlineDescription() {
    if (commandDeadlineDescription == null) {
      if (parent != null)
        commandDeadlineDescription = parent.getCommandDeadlineDescription();
      else
        // Built here rather than at resolution time: the description is read only when a check aborts, so a
        // command that finishes never pays for the string.
        commandDeadlineDescription = GlobalConfiguration.COMMAND_TIMEOUT.getKey() + " of " + getCommandTimeout() + "ms";
    }
    return commandDeadlineDescription;
  }

  @Override
  public void setCommandDeadline(final long deadlineEpochMillis, final String description,
      final boolean yieldPartialResults) {
    this.commandDeadline = deadlineEpochMillis;
    this.commandDeadlineDescription = description;
    this.commandDeadlinePartial = yieldPartialResults;
  }

  @Override
  public boolean isCommandDeadlinePartial() {
    // The flag qualifies the instant, so it is resolved with it and never separately: a context that inherited
    // its deadline from a parent must inherit what reaching it means, or a RETURN clause would abort a nested
    // plan with an exception it promised not to raise.
    getCommandDeadline();
    return commandDeadlinePartial;
  }

  @Override
  public long getRegexDeadline() {
    if (regexDeadline == UNRESOLVED) {
      if (parent != null && !readsBudgetFromItsOwnDatabase())
        regexDeadline = parent.getRegexDeadline();
      else
        // Same lazy check-then-set on a volatile as the two resolvers above, and tolerated for the same reason.
        regexDeadline = TimeBoundRegex.newDeadline(
            GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(getDatabase()));
    }
    return regexDeadline;
  }

  @Override
  public CommandContext incrementVariable(String name) {
    if (name != null) {
      if (name.startsWith("$"))
        name = name.substring(1);

      init();

      final Object v = variables.get(name);
      if (v == null)
        variables.put(name, 1);
      else if (v instanceof Number number)
        variables.put(name, number.longValue() + 1);
      else
        throw new IllegalArgumentException("Variable '" + name + "' is not a number, but: " + v.getClass());
    }
    return this;
  }

  public long updateMetric(final String iName, final long iValue) {
    if (!recordMetrics)
      return -1;

    init();
    Long value = (Long) variables.get(iName);
    if (value == null)
      value = iValue;
    else
      value = value + iValue;
    variables.put(iName, value);
    return value;
  }

  /**
   * Returns a read-only map with all the variables.
   */
  public Map<String, Object> getVariables() {
    final HashMap<String, Object> map = new HashMap<>();
    if (child != null)
      map.putAll(child.getVariables());

    if (variables != null)
      map.putAll(variables);

    return map;
  }

  /**
   * Set the inherited context avoid to copying all the values every time.
   */
  public CommandContext setChild(final CommandContext context) {
    if (context == null) {
      if (child != null) {
        // REMOVE IT
        child.setParent(null);
        child = null;
      }

    } else if (child != context) {
      // ADD IT
      child = context;
      context.setParent(this);
    }
    return this;
  }

  public CommandContext getParent() {
    return parent;
  }

  /**
   * Makes this context read the scans of an enclosing query, for a nested plan run on a context of its own. Null leaves
   * the context to create its own.
   */
  public void setIncomingEdgeLookup(final IncomingEdgeLookup incomingEdgeLookup) {
    this.incomingEdgeLookup = incomingEdgeLookup;
  }

  /**
   * The lookup of the query: the parent's, or this context's own when it is the root. Same contract as
   * {@link #getQueryHeapTracker()}: a derived context has to be given its parent before its first call.
   */
  @Override
  public IncomingEdgeLookup getIncomingEdgeLookup() {
    final IncomingEdgeLookup lookup = incomingEdgeLookup;
    if (lookup != null)
      return lookup;
    if (parent != null) {
      final IncomingEdgeLookup parentLookup = parent.getIncomingEdgeLookup();
      if (parentLookup != null)
        return parentLookup;
    }
    synchronized (this) {
      if (incomingEdgeLookup == null)
        incomingEdgeLookup = new IncomingEdgeLookup();
      return incomingEdgeLookup;
    }
  }

  /**
   * Makes this context the statement scope of the graph views its statement reads (issue #10415): the one an enclosing context
   * already holds - a sub-query is part of its statement - or a new one. Called by the statements that open a scope, on the
   * context they execute with, after it was given its parent.
   */
  public void openGraphViewPins() {
    if (getGraphViewPins() == null)
      graphViewPins = new GraphViewPins();
  }

  /** Makes this context read the graph views through {@code pins}, for a nested plan run on a context of its own. */
  public void setGraphViewPins(final GraphViewPins pins) {
    this.graphViewPins = pins;
  }

  /** Makes this context the root of a SQL script run under {@code levels} transaction levels of its caller (issue #14961). */
  public void setScriptCallerTransactionLevels(final int levels) {
    this.scriptCallerTransactionLevels = levels;
  }

  /** This context's own when it is the root of a script, otherwise the one of the context it derives from. */
  @Override
  public int getScriptCallerTransactionLevels() {
    if (scriptCallerTransactionLevels >= 0)
      return scriptCallerTransactionLevels;
    return parent != null ? parent.getScriptCallerTransactionLevels() : -1;
  }

  /** This context's scope, or the one of the context it derives from; null when no statement opened one. */
  @Override
  public GraphViewPins getGraphViewPins() {
    final GraphViewPins pins = graphViewPins;
    if (pins != null)
      return pins;
    return parent != null ? parent.getGraphViewPins() : null;
  }

  /**
   * The tracker of the query: the parent's, or this context's own when it is the root. A derived context has to be given
   * its parent before its first call, since a context that has none yet creates and keeps a tracker of its own, and
   * would then account the query's buffers apart from the rest of it.
   */
  @Override
  public QueryHeapTracker getQueryHeapTracker() {
    final QueryHeapTracker tracker = queryHeapTracker;
    if (tracker != null)
      return tracker;
    if (parent != null) {
      final QueryHeapTracker parentTracker = parent.getQueryHeapTracker();
      if (parentTracker != null)
        return parentTracker;
    }
    synchronized (this) {
      if (queryHeapTracker == null)
        queryHeapTracker = new QueryHeapTracker(getRunningQuery(), this::getTransactionHeapTracker);
      return queryHeapTracker;
    }
  }

  private QueryHeapTracker getTransactionHeapTracker() {
    final TransactionContext tx = database != null ? database.getTransactionIfExists() : null;
    return tx != null && tx.isActive() ? tx.getHeapTracker() : null;
  }

  /**
   * The statement's registry entry: this context's own, captured from the thread that built it, otherwise the parent's,
   * so a context derived on a worker thread still obeys the termination of the statement it works for.
   */
  @Override
  public RunningQuery getRunningQuery() {
    final RunningQuery query = runningQuery;
    if (query != null)
      return query;
    return parent != null ? parent.getRunningQuery() : null;
  }

  /**
   * A bare row (no record, no value, no property) does not count: it is the row a SELECT without a target runs its projection on,
   * so {@code SELECT expand(vector.neighbors(..., { filter: (SELECT ...) }))} would otherwise scan its filter on one thread
   * though there is nothing a worker could read concurrently (issue #12537). A real row further up the chain still counts.
   * <p>
   * A partial MATCH row bound as {@code $matched}, on this context or above it, counts too: the root of a node that reads another alias
   * of the pattern is fetched for every row (a correlated level of a {@link CartesianProductStep}, a {@link MatchJoinRootStep}), and the
   * workers of a parallel scan read the records of that row concurrently with each other and with the thread that holds it, which
   * answered rows of other candidates or none (issue #13415).
   */
  @Override
  public boolean isUnderEnclosingRow() {
    return holdsVariable(MatchBindMatchedStep.MATCHED_VARIABLE) || (parent != null && parent.holdsEnclosingRow());
  }

  @Override
  public boolean holdsEnclosingRow() {
    if (holdsVariable("current") && !(variables.get("current") instanceof ResultInternal row && row.isBare()))
      return true;
    return isUnderEnclosingRow();
  }

  /** Whether this context itself, not one above it, holds a value for the variable. */
  private boolean holdsVariable(final String name) {
    return variables != null && variables.get(name) != null;
  }

  /** Binds this context to the registry entry of a statement, for a context built apart from the statement's tree. */
  public void setRunningQuery(final RunningQuery runningQuery) {
    this.runningQuery = runningQuery;
  }

  public CommandContext setParent(final CommandContext iParentContext) {
    if (parent != iParentContext) {
      parent = iParentContext;
      if (parent != null)
        parent.setChild(this);
    }
    return this;
  }

  /**
   * Recursively checks if profiling is enabled up to the context root.
   */
  @Override
  public boolean isProfiling() {
    if (profiling)
      return true;

    if (parent != null)
      return parent.isProfiling();

    return false;
  }

  @Override
  public BasicCommandContext setProfiling(final boolean profiling) {
    this.profiling = profiling;
    return this;
  }

  /** @see #currentRecordsOnly */
  public boolean isCurrentRecordsOnly() {
    return currentRecordsOnly;
  }

  /** @see #currentRecordsOnly */
  public BasicCommandContext setCurrentRecordsOnly(final boolean currentRecordsOnly) {
    this.currentRecordsOnly = currentRecordsOnly;
    return this;
  }

  public CommandContext setParentWithoutOverridingChild(final CommandContext iParentContext) {
    if (parent != iParentContext)
      parent = iParentContext;
    return this;
  }

  @Override
  public String toString() {
    return toString(0);
  }

  public String toString(final int depth) {
    final StringBuilder buffer = new StringBuilder();

    if (inputParameters != null) {
      dumpDepth(buffer, depth).append("PARAMETERS:");
      for (Map.Entry<String, Object> entry : inputParameters.entrySet()) {
        dumpDepth(buffer, depth + 1).append(entry.getKey()).append(" = ");
        printValue(buffer, entry.getValue());
      }
    }

    if (variables != null) {
      dumpDepth(buffer, depth).append("VARIABLES:");
      for (Map.Entry<String, Object> entry : variables.entrySet()) {
        dumpDepth(buffer, depth + 1).append(entry.getKey()).append(" = ");
        printValue(buffer, entry.getValue());
      }
    }

    if (configuration != null)
      dumpDepth(buffer, depth).append("CONFIGURATION: ").append(configuration.toJSON());

    if (!declaredScriptVariables.isEmpty())
      dumpDepth(buffer, depth).append("SCRIPT VARIABLES: ").append(declaredScriptVariables);

    if (child != null) {
      dumpDepth(buffer, depth).append("CHILD:");
      buffer.append(((BasicCommandContext) child).toString(depth + 1));
    }

    return buffer.toString();
  }

  @Override
  public boolean isReadOnly() {
    return readOnly || (parent != null && parent.isReadOnly());
  }

  /** Marks the statement that runs in this context as one of a query. A context nested in this one is marked by it. */
  public BasicCommandContext setReadOnly(final boolean readOnly) {
    this.readOnly = readOnly;
    return this;
  }

  @Override
  public CommandContext copy() {
    return copyInto(new BasicCommandContext());
  }

  /**
   * Copies this context's state into {@code copy} and returns it: the body of {@link #copy()}, split out so that a
   * subclass can hand back a copy of its OWN type (a parallel bucket-scan worker must keep a subclass's behaviour,
   * not silently fall back to a plain context) without duplicating the field list below.
   */
  protected BasicCommandContext copyInto(final BasicCommandContext copy) {
    copy.init();

    if (variables != null && !variables.isEmpty())
      copy.variables.putAll(variables);

    copy.recordMetrics = recordMetrics;
    copy.parent = parent;
    copy.child = child;
    copy.profiling = profiling;
    copy.currentRecordsOnly = currentRecordsOnly;
    copy.readOnly = readOnly;
    // The deadline is the command's, not the context's: a parallel bucket-scan worker that gets its own copy
    // must share the budget rather than restart it. Resolved here rather than copied as-is, because copying an
    // unresolved deadline is the same thing as not copying one - every worker would then read the clock for
    // itself and a type scanned across N buckets would get N budgets (issue #6266).
    copy.commandTimeout = getCommandTimeout();
    copy.commandDeadlinePartial = isCommandDeadlinePartial();
    copy.commandDeadline = getCommandDeadline();
    copy.commandDeadlineDescription = commandDeadlineDescription;
    // Same argument for the regex bound, which used to live in cachedValues - a map copy() deliberately does not
    // share - and so restarted per worker (issue #6304). Free when the setting is disabled: no clock is read.
    copy.regexDeadline = getRegexDeadline();
    // Share the same statistics accumulator so mutations performed through the copied context
    // aggregate into one place instead of silently vanishing.
    copy.statistics = statistics;
    // Same for the heap the buffers hold: a parallel-scan worker charges the query it works for, whose budget it shares
    // and whose release gives its buffers back (issue #8591)
    copy.queryHeapTracker = getQueryHeapTracker();
    // And for the incoming-edge lookup, so the workers share the one scan the query builds (issue #8625)
    copy.incomingEdgeLookup = getIncomingEdgeLookup();
    // And for the graph views, so the workers read the snapshots the statement pinned (issue #10415)
    copy.graphViewPins = getGraphViewPins();
    // And for the script's caller levels, so a COMMIT run on a copy still knows which transactions are not the script's (#14961)
    copy.scriptCallerTransactionLevels = getScriptCallerTransactionLevels();
    // And for the termination switch, so a worker stops with the statement it works for (issue #9680)
    copy.runningQuery = getRunningQuery();
    return copy;
  }

  private void init() {
    if (variables == null)
      variables = new HashMap<>();
  }

  public Map<String, Object> getInputParameters() {
    if (inputParameters != null)
      return inputParameters;

    return parent == null ? null : parent.getInputParameters();
  }

  public void setInputParameters(final Map<String, Object> inputParameters) {
    if (inputParameters != null && inputParameters.containsKey("$profileExecution")) {
      this.profiling = Boolean.TRUE.equals(inputParameters.get("$profileExecution"));
      // The flag is stripped so it cannot be mistaken for a query parameter, but out of a COPY. Removing it in
      // place threw UnsupportedOperationException when the caller passed an immutable map (a plain Map.of(...)),
      // and silently mutated the caller's own map otherwise - including the parameter map a cached execution plan
      // holds on to, so a second run of the same plan no longer saw the flag. Copied only on the rare path that
      // carries it, so the ordinary one still hands the map straight through (issue #7330).
      final Map<String, Object> stripped = new HashMap<>(inputParameters);
      stripped.remove("$profileExecution");
      this.inputParameters = stripped;
    } else {
      this.inputParameters = inputParameters;
      this.profiling = false;
    }
  }

  public void setInputParameters(final Object[] args) {
    this.inputParameters = new HashMap<>();
    if (args != null) {
      for (int i = 0; i < args.length; i++) {
        this.inputParameters.put(String.valueOf(i), args[i]);
      }
    }
  }

  public DatabaseInternal getDatabase() {
    if (database != null)
      return database;

    if (parent != null)
      return parent.getDatabase();

    return null;
  }

  @Override
  public QueryStatistics getStatistics() {
    if (statistics == null)
      statistics = new QueryStatistics();
    return statistics;
  }

  @Override
  public void setStatistics(final QueryStatistics statistics) {
    this.statistics = statistics;
  }

  public CommandContext setDatabase(final Database database) {
    this.database = (DatabaseInternal) database;
    return this;
  }

  @Override
  public void declareScriptVariable(final String varName) {
    this.declaredScriptVariables.add(varName);
  }

  @Override
  public boolean isScriptVariableDeclared(String varName) {
    if (varName == null || varName.isEmpty())
      return false;

    String dollarVar = varName;
    if (!dollarVar.startsWith("$"))
      dollarVar = "$" + varName;

    varName = dollarVar.substring(1);
    if (variables != null && (variables.containsKey(varName) || variables.containsKey(dollarVar)))
      return true;

    return declaredScriptVariables.contains(varName) || declaredScriptVariables.contains(dollarVar) || (parent != null
        && parent.isScriptVariableDeclared(
        varName));
  }

  @Override
  public ContextConfiguration getConfiguration() {
    return configuration;
  }

  @Override
  public void setConfiguration(final ContextConfiguration configuration) {
    this.configuration = configuration;
  }

  @Override
  public CommandContext getContextDeclaredVariable(final String varName) {
    if (variables != null && variables.containsKey(varName))
      return this;

    if (parent != null)
      // SEARCH RECURSIVELY IN THE PARENT
      return parent.getContextDeclaredVariable(varName);

    return null;
  }

  private StringBuilder dumpDepth(final StringBuilder buffer, final int depth) {
    buffer.append('\n');
    for (int i = 0; i < depth; i++)
      buffer.append("  ");
    return buffer;
  }

  private StringBuilder printValue(final StringBuilder buffer, final Object value) {
    if (value == null)
      buffer.append("null");
    else if (value instanceof InternalResultSet set)
      buffer.append("resultset ").append(set.countEntries()).append(" entries");
    else
      buffer.append(value);

    return buffer;
  }
}
