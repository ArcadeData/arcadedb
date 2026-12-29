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
package com.arcadedb.postgres;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SuspendedCursor;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class PostgresPortal {
  public String                    query;
  public String                    language;
  /**
   * How the literals of {@link #query} are read: {@code standard_conforming_strings} as it stood when the statement was parsed. A
   * SET between the Parse and an Execute does not change what a text already received means.
   */
  boolean                          standardConformingStrings = true;
  public Statement                 sqlStatement;
  public List<Long>                parameterTypes;
  public List<Integer>             parameterFormats;
  public List<Object>              parameterValues;
  public List<Integer>             resultFormats;
  public List<Result>              cachedResultSet;
  public Map<String, PostgresType> columns;
  public boolean                   ignoreExecution      = false;
  /**
   * True for a statement whose text is empty (or only whitespace and ';'): a valid statement that runs nothing, as PostgreSQL
   * registers it. Describe answers it {@code NoData} and Execute {@code EmptyQueryResponse} instead of a command tag (issue
   * #11028). It is also {@link #ignoreExecution}, so nothing reaches an engine.
   */
  public boolean                   emptyQuery           = false;
  public boolean                   isExpectingResult;
  public boolean                   executed             = false;
  /**
   * True only when a {@code Describe('S')} for this exact statement text already sent the client a real
   * RowDescription (schema-sampled column OIDs, since no row has run yet) - as opposed to {@link #columns}
   * being non-null for some other reason (a catalog, SHOW or system-query answer PARSE precomputed, or one
   * recomputed fresh on every Bind). Statement-level Describe is a per-connection contract a client is
   * entitled to rely on for every later Bind+Execute of the same statement with different parameters (issue
   * #6725): once set, {@code executeCommand()} must keep serializing under that exact promised shape instead
   * of silently re-deriving and re-announcing a different one from whatever row this particular Execute
   * happens to return - a schemaless type's undeclared property can hold a different Postgres type per row,
   * and a client that already negotiated binary transfer off the first shape has no way to know the second
   * one ever happened.
   */
  public boolean                   columnsDescribed     = false;
  /**
   * True when a {@code Describe('S')} of this statement answered {@code NoData}: a promise that its portals return no
   * result set, which {@code executeCommand()} must keep, because a DataRow is only legal after a RowDescription and
   * Execute never sends one (issue #8379). Set on the prepared-statement template; a bound portal reads it through
   * {@link #statement}, so a portal bound BEFORE the statement was described is held to it too.
   */
  public boolean                   describedNoData      = false;
  /** The prepared statement this portal was bound from, or null for a statement template itself (issue #8379). */
  public PostgresPortal            statement;
  /**
   * True on a prepared-statement template that PARSE registered under a name. A named statement is the one a client
   * keeps and re-executes, and may describe once and reuse that description for later rows (issue #9009).
   */
  public boolean                   namedStatement       = false;
  /** On a prepared-statement template: how many Syncs the connection had received when PARSE registered it (issue #11838). */
  public long                      parsedAtSync;
  /**
   * True on a prepared-statement template that a Bind used before the Sync closing the exchange that parsed it: the client
   * prepared it while running it, which is what pgjdbc, Npgsql's auto-prepare and node-postgres do (issue #11838). pgjdbc and
   * Npgsql then decode every later execution with the RowDescription of that first portal, so each portal of such a statement is
   * described with a layout every record fits (issue #9009). A statement prepared on its own, Parse (and Describe('S')) then
   * Sync, as libpq's PQprepare, psycopg and pgx do, is described portal by portal from the rows: PQexecPrepared and pgx's
   * ExecPrepared describe every portal they run.
   */
  public boolean                   preparedWhileRunning = false;
  /** True once a {@code Describe('P')} answered this portal with a RowDescription, which supersedes a statement-level NoData. */
  public boolean                   rowsDescribed        = false;
  /**
   * Memoizes {@code PostgresNetworkExecutor.resolveQueryTargetType(sqlStatement)} (issue #6447): a portal can
   * be described and executed - possibly executed repeatedly, for a cursor-based fetch with a LIMIT - several
   * times over its lifetime, and the schema type its FROM target names does not change between them.
   */
  public DocumentType               queryTargetType;
  public boolean                    queryTargetTypeResolved = false;
  /**
   * Memoizes {@code PostgresNetworkExecutor.resolveAliasToSourceProperty(sqlStatement)} (issue #6473), for the
   * same reason and on the same lifecycle as {@link #queryTargetType}.
   */
  public Map<String, String>        aliasToSourceProperty;
  public boolean                    aliasToSourcePropertyResolved = false;
  /**
   * True when the query is about the emulated system catalog and could not be answered at Parse time because
   * its filters are bound parameters, whose values only arrive with the Bind message (issue #6412).
   */
  public boolean                   catalogQuery         = false;
  /**
   * True when the query is about the emulated system catalog, has no bound parameters and was therefore answered at
   * Parse. The schema can change between that Parse and an Execute of the same prepared statement, so Execute
   * recomputes the answer before the first row goes out, the way SHOW does (issue #10922).
   */
  public boolean                   catalogAnsweredAtParse = false;
  /**
   * Which transaction-control statement this portal carries, or null for everything else. Parse only RECORDS it here
   * (the keyword is recognized there because it must never reach the SQL grammar, issue #6543); the session flag and
   * the engine transaction are moved by {@code executeCommand()}, which is where PostgreSQL applies a transaction
   * command too. Applying it at Parse let a client that prepares a statement without running it - Parse and Sync,
   * no Bind or Execute - open, commit or roll back a transaction it never executed.
   */
  public TransactionControl        transactionControl;
  /**
   * The isolation level a {@code BEGIN ISOLATION <level>} asked for, recorded next to {@link #transactionControl} and
   * applied with it at Execute (issue #8273). Null for a plain BEGIN and for every other statement.
   */
  public Database.TRANSACTION_ISOLATION_LEVEL isolationLevel;
  /**
   * The parsed {@code SET}/{@code RESET} statement, or null for everything else (issue #8135). Parse only
   * parses and RECORDS it here, exactly as it does {@link #transactionControl}; {@code executeCommand()} applies it
   * and then clears it on the portal it acted on. Applying it at Parse let a statement that was only prepared change
   * the session, and left every later Bind+Execute of the cached statement answering {@code CommandComplete SET}
   * without re-applying anything.
   */
  public PostgresSessionSettings.Assignment setting;

  /**
   * The parsed {@code DISCARD}/{@code DEALLOCATE}/{@code CLOSE} statement, or null for everything else (issue #9328).
   * Recorded at Parse and applied at Execute, and cleared once applied, exactly like {@link #setting}.
   */
  public PostgresSessionCommand sessionCommand;

  /**
   * The three transaction-control statements this server recognizes ahead of the SQL grammar, in any of their
   * accepted spellings ({@code BEGIN WORK}, {@code COMMIT TRANSACTION}, {@code END}, ...).
   */
  public enum TransactionControl {
    BEGIN, COMMIT, ROLLBACK
  }
  /**
   * Non-null when the statement is a {@code COPY ... TO STDOUT} (issue #7188): Describe answers {@code NoData},
   * since a COPY returns no result set, and Execute streams the rows as {@code CopyData} instead of
   * {@code DataRow}. {@link #sqlStatement} then holds the parsed query INSIDE the COPY.
   */
  public PostgresCopyStatement     copyStatement;
  /**
   * The parameter name of a {@code SHOW}, whose value every Execute reads afresh rather than the one fixed at Parse.
   */
  public String                    showName;
  /**
   * The complete materialized result of this portal's statement (issue #6458), set once - by whichever of a
   * Describe('P') or the first Execute runs the statement first - and read by every Execute after that to
   * hand out {@code limit}-sized slices via {@link #resultCursor}. {@link #cachedResultSet} holds only the
   * current slice (what the in-flight Execute is about to write to the wire), matching what every existing
   * reader of that field already expects; this field is what makes a second slice possible without re-running
   * the statement or losing the rows a Describe already had to materialize to discover the row's columns.
   * <p>
   * Only for a portal whose rows alone can name its columns - a wildcard, an expression, an undeclared property, a
   * language this server does not parse - since a document can carry a property no earlier row had. A portal whose
   * columns are fixed before its first row is read is served from {@link #cursor} instead (issue #6659).
   */
  public List<Result>              fullResultSet;
  /** True when {@link #fullResultSet} was read by this portal alone, so its rows can be let go one by one. */
  boolean                          ownsRows;
  /**
   * The live result set an Execute pulls this portal's rows from, when its columns were fixed before its first row was
   * read (issue #6659): kept open across Execute calls, so each one pulls only the rows it asks for instead of the whole
   * result being held before the first row goes out. Null before it is opened and once it is closed: after its last
   * row, or with the portal - a Close, a Bind of the same name, the end of its transaction block or of the connection.
   */
  public ResultSet                 cursor;
  /** The registry entry of the statement {@link #cursor} runs (issue #9689): listed, cancellable and terminable until it is closed. */
  public RunningQuery              cursorStatement;
  /** True once this portal's rows come from {@link #cursor}, and still once it is drained: a drained portal sends no row again. */
  public boolean                   streamed             = false;
  /**
   * How many rows {@link #cursor} has sent across every Execute so far, the count its CommandComplete is tagged with. A
   * long, unlike {@link #resultCursor}: nothing caps a stream at what a list can index.
   */
  public long                      cursorRows           = 0;
  /**
   * How many rows of {@link #fullResultSet} have already been handed to the client across every Execute so
   * far (issue #6458). The next Execute's slice starts here.
   */
  public int                       resultCursor         = 0;
  /**
   * True when the most recently computed slice of {@link #fullResultSet} stopped because Execute's row-limit
   * was hit while rows remained - i.e. the wire must send PortalSuspended for that slice, not CommandComplete.
   * The protocol allows exactly one of the two (issue #6458).
   */
  public boolean                   suspended            = false;

  /**
   * True once the last row of {@link #fullResultSet} was sent and the rows were let go: the portal has nothing more to give, and
   * {@link #resultCursor} still says how many it sent.
   */
  public boolean                   drained              = false;
  /** The records a write with no RETURN changed, kept for its command tag once its rows were let go; -1 until it answered. */
  public int                       affectedRecords      = -1;
  /** What a prepared statement holds (its text, its parsed form, an answer fixed at Parse), shared by the portals bound from it. */
  PostgresSessionHeap.Charge       statementCharge;
  /** What this portal holds besides its rows: its bound values. */
  PostgresSessionHeap.Charge       portalCharge;
  /** What the rows this portal materialized itself hold, null for the ones its statement holds. */
  PostgresSessionHeap.Charge       rowsCharge;
  /** What the portal is to the other queries while it waits for its next Execute with rows left, null until it first does. */
  private Suspension               suspension;

  /**
   * The rows of the portal - {@link #cursor}, or {@link #fullResultSet} and its charge - while no message is using them (see
   * {@link SuspendedCursor}). Only these change hands: everything else of the portal is the connection's at any time.
   */
  private final class Suspension extends SuspendedCursor {
    private final    RunningQuery statement = cursorStatement;
    private volatile long         rowsBytes;

    @Override
    protected long getReservedBytes() {
      return rowsBytes + (statement != null ? statement.getReservedHeap() : 0L);
    }

    @Override
    protected void closeResources(final boolean terminated) {
      if (terminated)
        try {
          // The statement ends here for the request to stop: said to whoever asked
          statement.checkNotTerminated("the fetch");
        } catch (final QueryTerminatedException e) {
          // What the next Execute is answered, see closedFailure()
        }
      try {
        PostgresNetworkExecutor.closePortalCursor(PostgresPortal.this);
      } finally {
        releaseRows();
      }
    }
  }

  public PostgresPortal(final String query, String language) {
    this.query = query;
    this.language = language;
    this.isExpectingResult = true;
  }

  /**
   * Creates a fresh, independent portal for one Bind of the prepared statement {@code template} (issue
   * #6660 / CodeRabbit review on #6658). PARSE builds one {@code PostgresPortal} per prepared statement and
   * it must stay a read-only template from then on: two portal names bound from the same statement, or the
   * same portal name re-bound without a new Parse (asyncpg's/pgjdbc's statement caching, both), are logically
   * independent portals and must never share mutable per-execution state - sharing it let a Bind on one
   * portal name silently reset or overwrite another already-bound (possibly suspended) portal from the same
   * statement, since both names pointed at the same object.
   * <p>
   * This copies only what PARSE already fixed for the statement for good: the query text/language/parameter types, the
   * parsed {@code sqlStatement}, the {@code ignoreExecution}/{@code transactionControl}/{@code setting} markers, and -
   * for a resolved catalog answer, SHOW and the system queries - the response PARSE precomputed into
   * {@code executed}/{@code fullResultSet}/{@code cachedResultSet}/{@code columns}. Every portal bound from the template
   * therefore starts from the SAME precomputed answer: an Execute only slices it or replaces the field with a list of its
   * own, and the inherited lists are handed out read-only, so a portal that ever wrote into one in place would fail
   * instead of changing the answer of every other portal of the statement (issue #10934). The per-Bind state (parameter
   * formats and values, result formats, {@code resultCursor}, {@code cursor}, {@code suspended}, {@code rowsDescribed},
   * ...) is left at its fresh default, so each returned portal starts its own independent lifecycle.
   */
  public static PostgresPortal bindFrom(final PostgresPortal template) {
    final PostgresPortal portal = new PostgresPortal(template.query, template.language);
    portal.standardConformingStrings = template.standardConformingStrings;
    portal.sqlStatement = template.sqlStatement;
    portal.parameterTypes = template.parameterTypes;
    portal.ignoreExecution = template.ignoreExecution;
    portal.emptyQuery = template.emptyQuery;
    portal.isExpectingResult = template.isExpectingResult;
    portal.catalogQuery = template.catalogQuery;
    portal.catalogAnsweredAtParse = template.catalogAnsweredAtParse;
    portal.transactionControl = template.transactionControl;
    portal.isolationLevel = template.isolationLevel;
    portal.setting = template.setting;
    portal.sessionCommand = template.sessionCommand;
    portal.copyStatement = template.copyStatement;
    portal.showName = template.showName;
    portal.executed = template.executed;
    // The answer PARSE materialized (SHOW, system and catalog queries), shared by every portal of the statement:
    // read-only, a slice is copied out of it
    portal.cachedResultSet = readOnly(template.cachedResultSet);
    portal.fullResultSet = readOnly(template.fullResultSet);
    portal.columns = template.columns;
    portal.columnsDescribed = template.columnsDescribed;
    portal.statement = template;
    portal.queryTargetType = template.queryTargetType;
    portal.queryTargetTypeResolved = template.queryTargetTypeResolved;
    portal.aliasToSourceProperty = template.aliasToSourceProperty;
    portal.aliasToSourcePropertyResolved = template.aliasToSourcePropertyResolved;
    return portal;
  }

  /**
   * True when this portal's statement promised, through a {@code Describe('S')} answered with {@code NoData}, that no
   * result set follows, and no {@code Describe('P')} of the portal itself has announced one since (issue #8379).
   */
  public boolean promisedNoData() {
    return !rowsDescribed && (describedNoData || statement != null && statement.describedNoData);
  }

  /**
   * Holds {@code rows} as the answer of this portal, in place of the one it held.
   *
   * @param charge what the rows were charged, given back with them
   */
  void holdRows(final List<Result> rows, final PostgresSessionHeap.Charge charge) {
    releaseRows();
    fullResultSet = rows;
    rowsCharge = charge;
    drained = false;
  }

  /** The last row was sent: the rows go, and a further Execute answers none. */
  void drain() {
    releaseRows();
    drained = true;
  }

  /** The rows from {@code start} to {@code end}, in a list of their own. The portal lets go of the ones it alone holds. */
  List<Result> takeRows(final int start, final int end) {
    if (start >= end)
      return Collections.emptyList();
    final List<Result> slice = fullResultSet.subList(start, end);
    final List<Result> rows = new ArrayList<>(slice);
    if (ownsRows)
      Collections.fill(slice, null);
    return rows;
  }

  /** The message that used the portal is answered: the rows it still holds may be closed until {@link #resume()} takes them back. */
  void suspend() {
    if (cursorStatement == null && rowsCharge == null)
      return;
    if (suspension == null) {
      suspension = new Suspension();
      if (cursorStatement != null)
        cursorStatement.onTerminate(suspension::terminate);
    }
    // Read before the rows can change hands
    final RunningQuery statement = cursorStatement;
    suspension.rowsBytes = rowsCharge != null ? rowsCharge.getReservedBytes() : 0L;
    suspension.suspend(Thread.currentThread());
    if (statement != null && statement.isTerminated())
      // Asked to stop while the portal was in use: nobody told the suspension
      suspension.terminate();
  }

  /** Takes the rows back for a message, or answers false when they were closed meanwhile and must not be touched. */
  boolean resume() {
    return suspension == null || suspension.resume();
  }

  /** Whether the rows were closed because their statement was asked to stop. */
  boolean wasTerminated() {
    return suspension != null && suspension.isTerminated();
  }

  /** What an Execute of a portal {@link #resume()} did not take back is answered. */
  RuntimeException closedFailure() {
    if (wasTerminated())
      return new QueryTerminatedException("the fetch has been terminated (query " + suspension.statement.getId() + ", terminated by "
          + suspension.statement.getTerminatedBy() + ")");
    return new PostgresSessionHeap.NoRoomException(
        "The cursor was closed while it waited for its next fetch, as the queries running then needed the heap its rows held. Run its "
            + "statement again. Set " + GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey() + " to increase the budget the queries share");
  }

  private void releaseRows() {
    cachedResultSet = null;
    if (fullResultSet != null)
      fullResultSet = Collections.emptyList();
    if (rowsCharge != null) {
      rowsCharge.release();
      rowsCharge = null;
    }
  }

  /**
   * The portal is gone: gives back everything it was charged. Idempotent.
   *
   * @param withRows false when {@link #resume()} answered that the rows were closed already
   */
  void releaseHeap(final boolean withRows) {
    if (withRows)
      releaseRows();
    if (portalCharge != null) {
      portalCharge.release();
      portalCharge = null;
    }
    if (statementCharge != null) {
      statementCharge.release();
      statementCharge = null;
    }
  }

  /** A read-only view of a list portals share, without copying it (the JDK hands back a list that already is one as is). */
  private static List<Result> readOnly(final List<Result> list) {
    return list != null ? Collections.unmodifiableList(list) : null;
  }

  @Override
  public String toString() {
    return query;
  }
}
