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

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.Modifier;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Resolves a variable reference with modifiers at execution time and fetches the corresponding records.
 * This is needed when the FROM clause references a script variable (e.g., UPDATE $x.@rid[0] SET ...)
 * because variables are not available at plan creation time.
 * <p>
 * A record, or a row that only names one by its {@code @rid}, is loaded again. With {@code keepRows} a projection row is read as
 * it is, as a subquery target reads it (issue #14674): it has no record to load, or a value the record does not hold.
 * <p>
 * With {@code keepRows} (the target of a SELECT, UPDATE or DELETE) a variable without modifiers that holds a String resolves as
 * the planner resolves it when the variable is already set (issue #14966): a {@code '#bucket:position'} String is that record,
 * any other String is the name of a type whose records (polymorphic) are fetched by the plan of {@code FROM <type>}, so with
 * the same schema and permission checks. That plan is a scan of the type: the WHERE of the statement is applied by the filter
 * step that follows this one, without the index the planner would pick for a type it knows while planning.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class FetchFromVariableStep extends AbstractExecutionStep {
  private final String   variableName;
  private final Modifier modifier;
  private final boolean  keepRows;
  private       Iterator<Object>      iterator;
  private       InternalExecutionPlan typePlan;
  private       Result                nextResult = null;
  private       boolean               resolved   = false;

  /** Reads every item as the record it names, as TRAVERSE needs. */
  public FetchFromVariableStep(final String variableName, final Modifier modifier, final CommandContext context) {
    this(variableName, modifier, false, context);
  }

  public FetchFromVariableStep(final String variableName, final Modifier modifier, final boolean keepRows,
      final CommandContext context) {
    super(context);
    this.variableName = variableName;
    this.modifier = modifier;
    this.keepRows = keepRows;
  }

  /** True when the value holds a projection row that SELECT reads as it is (see {@link #isProjectionRow(Result)}). */
  static boolean holdsProjectionRows(final Object value) {
    if (value instanceof Result result)
      return isProjectionRow(result);
    if (value instanceof Collection<?> collection)
      for (final Object item : collection)
        if (holdsProjectionRows(item))
          return true;
    return false;
  }

  private void resolve(final CommandContext context) {
    if (resolved)
      return;
    resolved = true;

    final List<Object> sources = new ArrayList<>();
    Object value = context.getVariable(variableName);
    if (value != null && modifier != null)
      value = modifier.execute((Result) null, value, context);

    // as in SelectExecutionPlanner.handleFetchFromTarget, a String counts only for a variable without modifiers. TRAVERSE
    // (no keepRows) never read a String target, set or not while planning, and still does not
    final boolean acceptStrings = keepRows && modifier == null;
    if (acceptStrings && value instanceof String typeName && !typeName.startsWith("#"))
      typePlan = planTypeScan(typeName, context);
    else if (value != null)
      extractSources(value, sources, acceptStrings, context.getDatabase());

    iterator = sources.iterator();
  }

  /**
   * Adds the RID of each record to load, with {@code keepRows} each projection row as it is, and with {@code acceptStrings} the
   * record a {@code '#bucket:position'} String names.
   */
  private void extractSources(final Object value, final List<Object> sources, final boolean acceptStrings,
      final Database database) {
    if (value instanceof RID rid)
      sources.add(rid);
    else if (value instanceof Identifiable identifiable)
      sources.add(SelectExecutionPlanner.savedIdentity(identifiable));
    else if (value instanceof Result result) {
      if (keepRows && isProjectionRow(result))
        sources.add(result);
      else if (result.isElement())
        sources.add(SelectExecutionPlanner.savedIdentity(result.toElement()));
      else
        result.getIdentity().ifPresent(sources::add);
    } else if (value instanceof Collection<?> collection) {
      for (final Object item : collection)
        extractSources(item, sources, acceptStrings, database);
    } else if (acceptStrings && value instanceof String ridString && ridString.startsWith("#"))
      sources.add(database.newRID(ridString));
  }

  /**
   * A row that holds a value of its own: a record row with projected values ({@code SELECT *, i * 10 AS z}), or a row without
   * a record that has no {@code @rid} or a property whose name does not start with {@code @}. A plain record row, or a row of
   * only {@code @rid} (and other {@code @} attributes), names a record, which is loaded.
   */
  private static boolean isProjectionRow(final Result result) {
    // Only a plain ResultInternal is known to hold nothing but its record when isPlainRecordRow() says so: a subclass that wraps
    // an element (an UpdatableResult, a traverse row) is read as the record it wraps, as before
    if (result.isElement())
      return result.getClass() == ResultInternal.class && !ResultInternal.isPlainRecordRow(result);
    if (result.getIdentity().isEmpty())
      return true;
    for (final String name : result.getPropertyNames())
      if (!name.startsWith("@"))
        return true;
    return false;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);
    resolve(context);

    if (typePlan != null)
      return typePlan.fetchNext(nRecords);

    return new ResultSet() {
      int internalNext = 0;

      private void fetchNext() {
        if (nextResult != null)
          return;

        while (iterator.hasNext()) {
          final Object next = iterator.next();
          if (next instanceof Result row) {
            // A row of its own: the variable (or the outer row of $parent.$current) still holds this one, and a later step writes
            // on the row it reads (a per-record LET sets its metadata)
            nextResult = row.getClass() == ResultInternal.class ?
                ((ResultInternal) row).copyOfRow() :
                ResultInternal.copyBindings(row, 0);
            break;
          }

          // extractSources() adds nothing but projection rows and the RIDs of the records to load
          final RID nextRid = (RID) next;
          if (nextRid == null)
            continue;

          final Identifiable nextDoc;
          try {
            nextDoc = context.getDatabase().lookupByRID(nextRid, false);
          } catch (final RecordNotFoundException e) {
            continue;
          }

          nextResult = new ResultInternal(nextDoc);
          break;
        }
      }

      @Override
      public boolean hasNext() {
        if (internalNext >= nRecords)
          return false;

        if (nextResult == null)
          fetchNext();

        return nextResult != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();

        internalNext++;
        final Result result = nextResult;
        nextResult = null;
        return result;
      }
    };
  }

  /**
   * Plans {@code SELECT FROM <typeName>} as the planner plans a type target, so a lightweight edge type or a TimeSeries
   * type is read as it is from {@code FROM <type>}. The WHERE clause of the statement is applied by its own filter step.
   */
  private static InternalExecutionPlan planTypeScan(final String typeName, final CommandContext context) {
    if (typeName.startsWith("$")) {
      // the planner would read the name as a variable again, and '$x' held by $x would never end
      final SelectExecutionPlan plan = new SelectExecutionPlan(context, 0);
      plan.chain(new FetchFromTypeExecutionStep(typeName, null, context, null));
      return plan;
    }
    final FromItem item = new FromItem();
    item.setIdentifier(new Identifier(typeName));
    final FromClause from = new FromClause();
    from.setItem(item);
    return new SelectExecutionPlanner(DmlSourcePlanKey.newSource(from, null, null, null)).createExecutionPlan(context, false);
  }

  /**
   * Closes the plan of the type scan too: a statement that stops reading early (a LIMIT, a failure) would otherwise leave what
   * its steps hold (the read-ahead of a bucket scan, a parallel scan) to the garbage collector.
   */
  @Override
  public void close() {
    final InternalExecutionPlan plan = typePlan;
    if (plan != null) {
      typePlan = null;
      resolved = true;
      iterator = Collections.emptyIterator();
      plan.close();
    }
    super.close();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    return ExecutionStepInternal.getIndent(depth, indent) + "+ FETCH FROM VARIABLE " + variableName;
  }
}
