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
package com.arcadedb.database;

import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.Property;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

/**
 * Holds the existence constraints ({@code MANDATORY}, {@code NOTNULL}) of the records a statement is still in the
 * middle of writing, so that they are enforced once the statement has finished rather than at the instant the
 * record first reaches the bucket.
 * <p>
 * The motivating shape is issue #7945, and it is the standard openCypher upsert:
 * <pre>
 *   CREATE CONSTRAINT rec_org_exists IF NOT EXISTS FOR (n:Record) REQUIRE n.orgId IS NOT NULL;
 *   MERGE (n:Record {id: $id}) SET n.orgId = $orgId RETURN n;
 * </pre>
 * {@code MERGE} creates the node from the pattern alone - {@code id} and nothing else - and the {@code SET} that
 * supplies {@code orgId} is a separate step of the same statement, which runs right after. Validating the record
 * at creation asks a question the statement has not finished answering, so the write failed outright and the
 * constraint became unusable with the one write pattern it exists to protect. Neo4j, the openCypher reference
 * implementation, checks existence constraints once the write has fully applied, and so do we now.
 * <p>
 * A record created inside an open scope whose existence constraints are not yet met is <i>provisional</i>: the
 * creation goes through, the record is registered here, and further updates to it inside the same scope skip the
 * same checks - {@code SET n.name = 'x' SET n.orgId = 'y'} must not fail on the first of the two. Nothing else is
 * relaxed: every other constraint (type, min/max, regexp, readonly) is still enforced at the instant of the write,
 * where the value that breaks it is in hand and the error can name it, and a record this scope never created is
 * validated exactly as before.
 * <p>
 * When the statement ends, {@link #check()} re-reads every record still registered. One that has since been
 * completed is simply forgotten. One that has not is <b>deleted</b> and the statement fails: the creation was
 * provisional, so taking it back is what the eager validation this replaces used to achieve by refusing it up
 * front. Leaving it would be worse than the bug being fixed - a record that violates its own type's constraints
 * cannot be updated afterwards either, so it would be stuck in the database with no way to repair it through the
 * normal write paths.
 * <p>
 * What this costs, stated plainly: a provisional record is committed by the write step that created it - the
 * openCypher pipeline auto-commits per step - so between that commit and the end of the statement a concurrent
 * reader can observe a record that does not satisfy its own type's existence constraints, which eager validation
 * made structurally impossible. And because the bookkeeping is this in-memory scope and nothing else, a crash or a
 * killed connection between the creation and {@link #check()} leaves the provisional record behind. Both follow from
 * the per-step auto-commit model rather than from the deferral itself - that model already leaves the earlier
 * clauses of a failed statement committed - but the deferral widens the window from "a valid record" to "a record
 * that is not valid yet".
 * <p>
 * The record left behind is not undiscoverable, which is what issue #7952 settled, and it needed no bookkeeping of
 * its own to make it so: such a record is BY DEFINITION one that does not satisfy its own type's existence
 * constraints, and {@code CHECK DATABASE} now asks exactly that question of every record it scans, reporting what it
 * finds under {@code constraintViolatingRecords} and removing it on request under
 * {@code FIX DELETE INVALID RECORDS}. The database is its own durable trace. The same scan answers for the routes to
 * that state that do not involve this class at all - {@code ALTER PROPERTY ... MANDATORY TRUE} on a populated type,
 * and the {@code RESTORE} of #6127 - which is why it lives in the checker rather than here.
 * <p>
 * A statement that commits partway - {@code CALL { ... } IN TRANSACTIONS}, which commits what the statement wrote before the
 * CALL and then each batch on its own - has a check at each of those commits as well ({@link #checkBeforeCommit}, issue #13221):
 * a record committed incomplete could not be taken back by the check at the end, whose delete the failed statement rolls back.
 * <p>
 * Scopes nest: only the outermost {@link #open} returns a scope, so a nested plan (a {@code CALL} subquery, a
 * {@code FOREACH} body, a UNION branch) contributes its provisional records to the enclosing statement's scope and
 * never checks or closes it. That nesting is thread-bound, being keyed on {@link DatabaseContext}: it holds because
 * a nested plan runs on the thread of the statement that drove it, as every openCypher plan does today. A nested
 * plan moved onto another thread would find no scope and validate eagerly - the pre-#7945 behaviour, not a
 * corruption - so this is a load-bearing assumption worth re-checking before any of these steps is parallelised.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class DeferredExistenceChecks {
  /**
   * Above this many pending records the next registration first re-reads what is pending and forgets whatever has
   * been completed in the meantime. Without it a bulk upsert - {@code UNWIND $rows AS r CREATE (n:R {id: r.id}) SET
   * n.orgId = r.org} - would accumulate one entry per row for the whole statement, even though each row's record is
   * completed by the {@code SET} a few steps later. With it the pending set tracks the write pipeline's own window
   * instead of the statement's total row count.
   */
  private static final int SWEEP_THRESHOLD = 1_000;

  /**
   * How many scopes across the whole JVM are holding at least one provisional record right now.
   * <p>
   * The ordinary write path asks this - one volatile read - before looking anything up, and it counts ARMED scopes
   * rather than open ones on purpose: a scope is open for the length of every openCypher write statement, which on a
   * busy server is always, while it is armed only between a creation that could not be validated yet and the write
   * that completes it. So a database that never leaves a record incomplete pays a single read for this class no
   * matter how much Cypher is running against it.
   * <p>
   * JVM-wide rather than per database, deliberately: one counter is one volatile read, where a per-database one
   * would be a lookup before the read it is meant to avoid. The cost of that choice is that a single database
   * holding a provisional record makes every other database's writes attempt the {@link #completed} lookup too -
   * a thread-local get that finds nothing.
   */
  private static final AtomicInteger ARMED_SCOPES = new AtomicInteger();

  private final DatabaseInternal database;

  /**
   * Records registered before their RID was assigned: {@link LocalDatabase#createRecordNoLock} validates the record
   * before it has an identity, so the instance is what there is to hold on to at that point. Resolved into
   * {@link #pending} at the next registration, by which time the creation that triggered it has returned.
   */
  private final List<MutableDocument> unresolved = new ArrayList<>();

  /**
   * The transaction level ({@link #depth}) each entry of {@link #unresolved} was registered at, by position. Invariant: the two are
   * kept in lockstep, position {@code i} of this array belongs to entry {@code i} of {@link #unresolved} for every
   * {@code i < unresolved.size()} (what lies beyond is garbage). Every write of {@link #unresolved} - {@link #register} appending,
   * {@link #resolve} and {@link #rolledBack} compacting in place - moves the level with its entry, and {@link #close()} clearing the
   * list leaves nothing to match.
   */
  private int[] unresolvedLevels = new int[4];

  /**
   * Provisional records by RID, in creation order so the failure reports them in the order they were written, each with the
   * transaction level ({@link #depth}) it was created at. A commit point inside the statement checks, and a rollback forgets, only
   * the records of the levels it ends (issue #13221): a nested {@code CALL { ... } IN TRANSACTIONS} commits its batches in a
   * transaction nested in the enclosing batch's, which cannot read what the enclosing batch wrote.
   */
  private final Map<RID, Integer> pending = new LinkedHashMap<>();

  /**
   * The size {@link #pending} has to reach before the next {@link #sweep(int)}. It starts at {@link #SWEEP_THRESHOLD}
   * and is set to twice whatever survives a sweep, so a statement whose records never complete - the "forgot the
   * SET" mistake, where a sweep frees nothing - sweeps at 1000, 2000, 4000 rows rather than on every registration
   * past the first thousand. Without the doubling that case costs a full re-read of the pending set per row, which
   * is quadratic in the number of rows written; with it the total sweep work stays linear.
   */
  private int sweepAt = SWEEP_THRESHOLD;

  /**
   * For a record still in {@link #pending}, how many updates it took while it was provisional, which are writes the transaction
   * counted ({@link TransactionContext#countCompletedRecordWrite}) and which taking the record back retracts again. Tallied by
   * {@link #updateCounted} at the moment the write is counted, never earlier: validation runs before a listener can veto the update
   * or an index can refuse it, and a count given back for a write that was not made cancels one that stands. Created on the first
   * such update, so the usual statement that never updates a record before completing it pays nothing.
   */
  private Map<RID, Integer> deferredUpdates;

  /**
   * Most records {@link #journal} follows. A statement that writes more than this beside a provisional record is not the shape this
   * exists for (a pattern that connects it); the journal gives up and the take-back gives back only what the provisional records
   * themselves counted, which keeps the commit refused rather than risk giving back a write that stands.
   */
  private static final int JOURNAL_LIMIT = 4_096;

  /**
   * What the statement did, since a provisional record is pending, to the records that are not provisional themselves: the edges it
   * connected to it, the segments that hold them, the records at the other end. Taking the provisional records back deletes those of
   * them the statement created, and {@link #retractJournaledWrites} gives their writes back with the provisional ones. Created on the
   * first such write, so the statement that never leaves a record provisional pays nothing.
   */
  private Map<RID, WriteTally> journal;

  /**
   * True once {@link #journal} reached {@link #JOURNAL_LIMIT}: it was dropped, nothing more is journaled, and
   * {@link #retractJournaledWrites} gives nothing back. It holds for as long as a provisional record is pending, not for the whole
   * scope: {@link #completed} clears it with the journal once the last provisional record is complete (issue #11037), since what
   * the statement wrote until then stands and a later provisional record has no claim on it, and {@link #close()} clears it at the end
   * of the statement.
   */
  private boolean journalOverflowed;

  /**
   * True once the statement connected a lightweight edge while a provisional record was pending. Such an edge is an entry in the edge
   * lists of its two vertices and no record, so nothing in {@link #journal} says whether it stands or was removed with the provisional
   * record: the property-less updates of the vertices are then never given back (see {@link #retractJournaledWrites}).
   */
  private boolean lightEdgeConnected;

  /** The transaction the statement ran in when this scope was opened, and what it had counted by then: see {@link #deleteProvisionalRecord}. */
  private TransactionContext txAtOpen;
  private long               writesAtOpen;

  /** False between {@link #close()} and the next {@link #open}, so a stale reference cannot defer anything. */
  private boolean active = false;

  /** True while this scope is counted in {@link #ARMED_SCOPES}, so it is counted in and out exactly once. */
  private boolean armed = false;

  /** Nesting depth of {@link #patternCreate}: greater than zero while a pattern clause is writing its elements. */
  private int patternCreateDepth = 0;

  /** Handed to every {@link #patternCreate} caller, so entering a pattern region allocates nothing. */
  private final PatternCreate patternCreateToken = () -> patternCreateDepth--;

  /** The end of a {@link #patternCreate} region. */
  public interface PatternCreate extends AutoCloseable {
    @Override
    void close();
  }

  private DeferredExistenceChecks(final DatabaseInternal database) {
    this.database = database;
  }

  /**
   * Opens a scope for the statement about to run on this thread, or returns {@code null} when one is already open -
   * in which case the caller is a nested plan and must neither check nor close it.
   * <p>
   * The scope is created once per thread and database and then reused, rather than allocated per statement: it is
   * opened for every openCypher write statement, whether or not the database defines a single existence constraint,
   * so an allocation here would be one more object per write on a path whose whole point is not to cost anything.
   * What a reused scope carries between statements is two empty collections.
   */
  public static DeferredExistenceChecks open(final DatabaseInternal database) {
    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    if (context == null)
      return null;

    DeferredExistenceChecks scope = context.getDeferredExistenceChecks();
    if (scope == null) {
      scope = new DeferredExistenceChecks(database);
      context.setDeferredExistenceChecks(scope);
    } else if (scope.active)
      // A nested plan: it contributes to the statement's scope and neither checks nor closes it.
      return null;

    scope.active = true;
    scope.txAtOpen = database.getTransactionIfExists();
    scope.writesAtOpen = scope.txAtOpen != null ? scope.txAtOpen.getCompletedRecordWrites() : 0L;
    return scope;
  }

  /** Whether any scope in this JVM is currently holding a provisional record. See {@link #ARMED_SCOPES}. */
  static boolean anyScopeArmed() {
    return ARMED_SCOPES.get() > 0;
  }

  /**
   * Detaches this scope from the thread. Always called in a {@code finally}: a statement that failed for any other
   * reason must not leave the relaxation in place for whatever runs next on this thread.
   */
  public void close() {
    active = false;
    unresolved.clear();
    pending.clear();
    deferredUpdates = null;
    journal = null;
    journalOverflowed = false;
    lightEdgeConnected = false;
    txAtOpen = null;
    patternCreateDepth = 0;
    sweepAt = SWEEP_THRESHOLD;
    disarm();
  }

  /**
   * Marks the region in which a {@code CREATE}/{@code MERGE} pattern writes its own nodes and relationships - the
   * only records a later clause of the same statement can still complete, and therefore the only ones this scope
   * ever takes responsibility for.
   * <p>
   * Everything else a statement writes is validated exactly when it always was, which matters beyond keeping the
   * change small: a {@code CALL} procedure that writes a record and reports the refusal itself (as
   * {@code apoc.refactor.cloneNodesWithRelationships} does, in its {@code error} yield field) needs that refusal
   * to reach it at the write, where it can still be caught and attributed to the one input row it belongs to.
   *
   * @return a token to close when the pattern is done, or null when no scope is open on this thread - callers use
   * it as a try-with-resources resource, which skips a null
   */
  public static PatternCreate patternCreate(final DatabaseInternal database) {
    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    if (context == null)
      return null;

    final DeferredExistenceChecks scope = context.getDeferredExistenceChecks();
    if (scope == null || !scope.active)
      return null;

    scope.patternCreateDepth++;
    return scope.patternCreateToken;
  }

  /**
   * Asks the scope open on this thread, if any, to take responsibility for an existence constraint the document
   * does not satisfy.
   *
   * @return true when the check has been deferred to the end of the statement and the caller must not raise
   */
  static boolean defer(final MutableDocument document) {
    final DatabaseInternal database = databaseOf(document);
    if (database == null)
      return false;

    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    if (context == null)
      return false;

    final DeferredExistenceChecks scope = context.getDeferredExistenceChecks();
    if (scope == null || !scope.active)
      return false;

    // An embedded document has no identity of its own and never will: it is part of the record that holds it, not
    // a record. It is validated from inside its owner's validate(), which for a pattern element runs inside the
    // pattern-create region, so without this it would be deferred like any other identity-less document - and then
    // never resolved, never completed and never checked, which is a constraint silently dropped rather than
    // deferred. Nothing a later clause does could complete it either, since there is no RID to address it by.
    if (document instanceof EmbeddedDocument)
      return false;

    final RID rid = document.getIdentity();
    if (rid == null) {
      // A creation: provisional from here until the statement ends, but only when it is a pattern clause writing
      // its own elements - see patternCreate. Any other creation is validated where it is written.
      if (scope.patternCreateDepth == 0)
        return false;

      scope.register(document, depth(context));
      return true;
    }

    // An update: deferred only while this very record is still provisional. An update to any other record is a
    // complete write of its own and is validated as it always was.
    return scope.isPending(rid);
  }

  /**
   * Tallies an update of a record that is still provisional, called by the update path right after it counted the write
   * ({@link TransactionContext#countCompletedRecordWrite}): the retraction of {@link #deleteProvisionalRecord} gives back what was
   * counted for the record, no more. An update that completed the record is not tallied, as the record and that write stay.
   * <p>
   * An update of any other record is journaled (see {@link #journal}): taking the provisional records back can take back records the
   * statement wrote beside them, and the writes counted for those are given back with them.
   *
   * @param structural whether the update touched the record's edge lists only (no property was assigned or removed)
   */
  static void updateCounted(final DatabaseInternal database, final RID rid, final boolean structural) {
    final DeferredExistenceChecks scope = scopeOf(database, rid);
    if (scope == null)
      return;

    if (scope.isPending(rid)) {
      if (scope.deferredUpdates == null)
        scope.deferredUpdates = new HashMap<>();
      scope.deferredUpdates.merge(rid, 1, Integer::sum);
    } else
      scope.journalWrite(rid, false, false, structural);
  }

  /** Journals the creation of a record while a provisional one is pending, called by the create path right after it counted the write. */
  static void createCounted(final DatabaseInternal database, final RID rid) {
    final DeferredExistenceChecks scope = scopeOf(database, rid);
    if (scope != null && !scope.isPending(rid))
      scope.journalWrite(rid, true, false, false);
  }

  /** Journals the deletion of a record while a provisional one is pending, called by the delete path right after it counted the write. */
  static void deleteCounted(final DatabaseInternal database, final RID rid) {
    final DeferredExistenceChecks scope = scopeOf(database, rid);
    if (scope != null && !scope.isPending(rid))
      scope.journalWrite(rid, false, true, false);
  }

  /**
   * Notes that the statement connected a lightweight edge, called by the graph engine for every one of them. A statement with no
   * provisional record pending pays one volatile read.
   */
  public static void lightEdgeConnected(final DatabaseInternal database) {
    if (!anyScopeArmed())
      return;

    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final DeferredExistenceChecks scope = context != null ? context.getDeferredExistenceChecks() : null;
    if (scope != null && scope.active && scope.armed)
      scope.lightEdgeConnected = true;
  }

  private static DeferredExistenceChecks scopeOf(final DatabaseInternal database, final RID rid) {
    if (rid == null)
      return null;

    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    if (context == null)
      return null;

    final DeferredExistenceChecks scope = context.getDeferredExistenceChecks();
    return scope != null && scope.active ? scope : null;
  }

  /**
   * Records one counted write of a record that is not provisional, while the scope holds a provisional one. Past
   * {@link #JOURNAL_LIMIT} records the journal gives up and takes nothing back (see {@link #journalOverflowed}).
   */
  private void journalWrite(final RID rid, final boolean creation, final boolean deletion, final boolean structural) {
    if (!armed || journalOverflowed)
      return;
    if (journal == null)
      journal = new HashMap<>();

    WriteTally tally = journal.get(rid);
    if (tally == null) {
      if (journal.size() >= JOURNAL_LIMIT) {
        journalOverflowed = true;
        journal = null;
        return;
      }
      tally = new WriteTally();
      journal.put(rid, tally);
    }
    tally.writes++;
    tally.created |= creation;
    tally.deleted |= deletion;
    tally.content |= !creation && !deletion && !structural;
  }

  /**
   * Gives back the writes counted for the records the statement wrote beside its provisional ones and that went with them (issue
   * #10482). A pattern that connects a provisional record writes more than the record: the edge, the edge segments that hold it, the
   * records it touches at the other end. Deleting the provisional record deletes those it created, and every write counted for a
   * record the statement created and that is gone is given back: nothing of it stands.
   * <p>
   * What the statement did to a record that EXISTED before it is given back only when it is the other end of such an edge: updates
   * that assigned no property (the edge list of the vertex grew, then shrank again with the edge), and only when no record the
   * statement created is left and it connected no lightweight edge, since an edge that stands is what those updates were for (a
   * lightweight edge is no record, so nothing says whether it was removed with the provisional one). Anything else the statement wrote -
   * a property set, a record deleted, an edge between existing vertices - keeps its count, and the commit stays refused.
   * <p>
   * Called once the provisional records are deleted, in the transaction the statement ran in; the counter never goes below what it
   * held when the statement started.
   * <p>
   * What has to hold for a give-back to be right, in one place: every lightweight edge the statement connects while a provisional
   * record is pending is reported ({@link #lightEdgeConnected}); a write is classified property-less only when it is KNOWN to be an
   * edge-list write: a record that holds no properties (an edge segment), or a vertex whose edge-list head was set and to which no
   * property was assigned, both read when the update STARTED, before it wrote anything (a page write that keeps the instance resets
   * the flags, and the write-now arm of {@code LocalDatabase.applyUpdate} makes it before it counts), and never inferred from the
   * absence of an assignment, which a list or map changed in place shares (issue #11024,
   * {@code StatementGuardTest.PropertyWriteClassification}); a record created
   * by the statement is given back only when it is deleted in the transaction or is an edge segment with no edge; and whatever
   * cannot be shown is kept, which only ever refuses a commit that could have been allowed.
   */
  private void retractJournaledWrites() {
    if (journal == null || journalOverflowed || journal.isEmpty())
      return;

    final TransactionContext tx = database.getTransaction();
    if (tx != txAtOpen)
      return;

    long given = 0L;
    boolean createdRecordStands = false;
    for (final Map.Entry<RID, WriteTally> entry : journal.entrySet()) {
      final WriteTally tally = entry.getValue();
      if (!tally.created)
        continue;
      if (tally.deleted || tx.isDeletedInTransaction(entry.getKey()) || isEmptyEdgeSegment(entry.getKey()))
        given += tally.writes;
      else
        createdRecordStands = true;
    }

    if (!createdRecordStands && !lightEdgeConnected)
      for (final WriteTally tally : journal.values())
        if (!tally.created && !tally.deleted && !tally.content)
          given += tally.writes;

    if (given > 0L)
      tx.retractCompletedRecordWrites(given, writesAtOpen);
    journal = null;
  }

  /**
   * Whether {@code rid} is an edge segment holding no edge. Deleting the provisional record removes the edges it held, but the segment
   * that held them survives on a vertex that existed before the statement, as the empty list that vertex now points to: the same
   * thing a delete of its only edge leaves. It is the statement's creation, and nothing of it stands.
   */
  private boolean isEmptyEdgeSegment(final RID rid) {
    try {
      return database.lookupByRID(rid, true) instanceof EdgeSegment segment && segment.isEmpty();
    } catch (final RecordNotFoundException e) {
      // A record that cannot be read is not shown to be gone (a delete in this transaction was asked before): the guard refuses
      return false;
    }
  }

  /** What the statement did to one record that was not provisional, while a provisional one was pending. */
  private static final class WriteTally {
    int     writes;
    boolean created;
    boolean deleted;
    /** True once a write of this record was not the maintenance of an edge list: a property assigned or removed. */
    boolean content;
  }

  /**
   * Forgets a record that has just validated cleanly, so the pending set holds only what is still incomplete.
   * Called on the ordinary update path, where the {@code SET} that completes a provisional record runs.
   */
  static void completed(final MutableDocument document) {
    final RID rid = document.getIdentity();
    if (rid == null)
      return;

    final DatabaseInternal database = databaseOf(document);
    if (database == null)
      return;

    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    if (context == null)
      return;

    final DeferredExistenceChecks scope = context.getDeferredExistenceChecks();
    if (scope != null && scope.active) {
      // Resolved first: a record completed by the very next write after its creation - the common
      // MERGE ... SET shape - is still waiting for its RID to be picked up, and forgetting it here rather than at
      // the next sweep is what keeps the pending set at the size of the write pipeline's window instead of the
      // statement's row count.
      scope.resolve();
      scope.pending.remove(rid);
      if (scope.deferredUpdates != null)
        // Completed, so it stays: its writes are the statement's to keep
        scope.deferredUpdates.remove(rid);

      // Nothing incomplete left, so this scope stops making every other write in the JVM look for it. Without this
      // the counter would stay up for the rest of the statement, and a bulk upsert - which holds a provisional
      // record for a moment per row, for as long as the import runs - would tax every other database's writes for
      // its whole duration, which is the opposite of what the counter is for. The atomic is paid only when the
      // state actually changes, and the write pipeline batches, so it is one disarm per batch rather than per row.
      if (scope.isEmpty()) {
        scope.disarm();
        // What the statement wrote so far stands, so a later provisional record has no claim on it
        scope.journal = null;
        scope.journalOverflowed = false;
        scope.lightEdgeConnected = false;
      }
    }
  }

  /**
   * Whether anything at all was deferred. The caller skips {@link #check()} when nothing was, which is the normal
   * case for a statement that writes no provisional record.
   */
  public boolean isEmpty() {
    return pending.isEmpty() && unresolved.isEmpty();
  }

  /**
   * Enforces, now that the statement has finished, every existence constraint that was deferred during it.
   * <p>
   * A record that has been completed in the meantime is forgotten. A record that has not is deleted - it was
   * created by this statement and this statement never completed it - and a {@link ValidationException} naming
   * every offending property is raised.
   */
  public void check() {
    checkFrom(0);
  }

  /**
   * {@link #check()} restricted to the records created at transaction level {@code fromLevel} or deeper: the others stay pending,
   * for the commit point of their own transaction or the end of the statement.
   */
  private void checkFrom(final int fromLevel) {
    // Unlike discard(), takeIncomplete() is not wrapped here, and deliberately: this runs on the success path,
    // where there is no earlier exception for a failure to displace, and a database that cannot even re-read the
    // records it just wrote should say so rather than have it logged and swallowed. If it does throw, the caller's
    // catch hands it to discard() - the guarded one - and close() clears this scope in its finally either way.
    final StringJoiner violations = new StringJoiner("; ");
    final List<RID> incomplete = takeIncomplete(violations, fromLevel);
    if (incomplete.isEmpty()) {
      if (isEmpty())
        disarm();
      return;
    }

    // Best effort, like discard()'s: the ValidationException below names the constraint the statement actually
    // broke, and a failure to tidy up after it must not take its place.
    int removed = 0;
    try {
      removed = deleteProvisionalRecords(incomplete);
    } catch (final RuntimeException | Error e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not take back the incomplete records of a statement that failed its existence constraints", e);
    } finally {
      if (isEmpty())
        disarm();
    }

    // What the message claims is what actually happened. Taking the records back is best effort - a delete can
    // fail, and the whole cleanup transaction can - so an exception that always said they were gone would send an
    // operator looking for records that are still there.
    final String outcome;
    if (removed == incomplete.size())
      outcome = incomplete.size() == 1 ? ". The record has been removed" : ". They have been removed";
    else if (removed == 0)
      outcome = incomplete.size() == 1 ?
          ". The record could not be removed and is still in the database" :
          ". They could not be removed and are still in the database";
    else
      outcome = ". " + removed + " of them have been removed; the rest are still in the database";

    // MANDATORY for the pair of existence constraints a record left incomplete fails, NOTNULL among them: every protocol that
    // tells constraints apart answers the two alike (issue #11314)
    throw new ValidationException(ValidationException.Kind.MANDATORY,
        (incomplete.size() == 1 ?
            "A record created by this statement was left incomplete: " :
            incomplete.size() + " records created by this statement were left incomplete: ") + violations + outcome);
  }

  /**
   * Enforces the deferred existence constraints at a commit point INSIDE the statement, called right before that commit
   * (issue #13221). {@code CALL { ... } IN TRANSACTIONS} commits what the statement wrote before the CALL, then each batch on its
   * own: a provisional record still pending at one of those commits would be committed incomplete, and {@link #check()} at the end
   * of the statement could no longer take it back, its delete being rolled back with the failed statement. So every record the
   * transaction about to commit created - the ones written since its previous commit point, as each commit point takes them out of
   * the set - must be complete now, as Neo4j validates existence constraints when an inner transaction commits. A record an
   * enclosing transaction created (a nested {@code CALL { ... } IN TRANSACTIONS}) is not judged here: this transaction cannot read it,
   * and it stays pending for the commit point of its own transaction.
   * <p>
   * A record still incomplete is deleted in the transaction about to commit and a {@link ValidationException} is raised, exactly as
   * {@link #check()} does: the caller then rolls that transaction back (the statement fails, or under ON ERROR CONTINUE/BREAK only
   * the batch is undone), so nothing of the record is committed. Either way the writes of the transaction are done with as far as
   * this scope is concerned: the journal of what was written beside the provisional records is dropped.
   * <p>
   * A no-op when no scope is open on this thread (the statement runs no deferral) or nothing is pending.
   */
  public static void checkBeforeCommit(final DatabaseInternal database) {
    // A scope holding anything is armed (register arms it), and a disarmed one holds no journal or tally either: the usual batch,
    // which left no record provisional, pays one volatile read
    if (!anyScopeArmed())
      return;

    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final DeferredExistenceChecks scope = context != null ? context.getDeferredExistenceChecks() : null;
    if (scope == null || !scope.active)
      return;

    try {
      if (!scope.isEmpty())
        // Only the records of the transaction about to commit: one an enclosing transaction created is not visible from this one,
        // and is checked when its own transaction commits (a nested CALL { ... } IN TRANSACTIONS)
        scope.checkFrom(depth(context));
    } finally {
      scope.endOfTransaction();
    }
  }

  /**
   * Forgets the provisional records of the transactions just rolled back inside the statement (a batch of
   * {@code CALL { ... } IN TRANSACTIONS} under ON ERROR CONTINUE or BREAK, or every level under ON ERROR FAIL, issue #13221): nothing
   * of them is left to check, and a RID the rollback freed can be taken by a record of a later batch. The records of the
   * transactions still open below are kept, for their own commit point or the end of the statement.
   */
  public static void rolledBack(final DatabaseInternal database) {
    // Nothing to forget in a scope that holds nothing: see checkBeforeCommit
    if (!anyScopeArmed())
      return;

    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final DeferredExistenceChecks scope = context != null ? context.getDeferredExistenceChecks() : null;
    if (scope == null || !scope.active)
      return;

    final int surviving = depth(context);
    int kept = 0;
    for (int i = 0; i < scope.unresolved.size(); ++i)
      if (scope.unresolvedLevels[i] <= surviving) {
        scope.unresolved.set(kept, scope.unresolved.get(i));
        scope.unresolvedLevels[kept++] = scope.unresolvedLevels[i];
      }
    while (scope.unresolved.size() > kept)
      scope.unresolved.remove(scope.unresolved.size() - 1);

    for (final Iterator<Map.Entry<RID, Integer>> it = scope.pending.entrySet().iterator(); it.hasNext(); ) {
      final Map.Entry<RID, Integer> entry = it.next();
      if (entry.getValue() > surviving) {
        scope.forgetTally(entry.getKey());
        it.remove();
      }
    }
    scope.endOfTransaction();
  }

  /**
   * What a commit point or a rollback inside the statement leaves of this scope. With nothing pending any more, nothing of the
   * writes before it: no tally, no journal. With records of an enclosing transaction still pending, the journal is given up
   * ({@link #journalOverflowed}): it mixes the writes of the transaction that ended with those of the one still open, so a later
   * take-back could give back a write that stands, and giving back nothing only keeps a commit refused.
   */
  private void endOfTransaction() {
    journal = null;
    if (isEmpty()) {
      deferredUpdates = null;
      journalOverflowed = false;
      lightEdgeConnected = false;
      disarm();
    } else
      journalOverflowed = true;
  }

  /**
   * How many transactions are open on this thread, up to the innermost active one: the level a record created now belongs to, and
   * the level a commit about to run ends. An inactive context left on top of the stack is not counted.
   */
  private static int depth(final DatabaseContext.DatabaseContextTL context) {
    final List<TransactionContext> transactions = context.transactions;
    for (int i = transactions.size() - 1; i > -1; --i)
      if (transactions.get(i).isActive())
        return i + 1;
    return 0;
  }

  /**
   * Takes back the provisional records of a statement that failed for some other reason, quietly: the exception
   * already on its way out is the one the caller has to see, and it is more informative than a second one saying
   * the record the failed statement never finished writing is indeed unfinished. Called on the failure path so the
   * invariant is the same on both - a record that never satisfied its existence constraints does not survive the
   * statement that created it.
   */
  public void discard() {
    // Nothing thrown in here may leave this method. The caller is inside a catch block, on its way to rethrowing
    // the failure the statement actually hit, and everything below touches a database that failure may just have
    // left in a state where a read or a transaction raises something of its own: takeIncomplete() reads each
    // pending record back, and the delete joins the current transaction. Letting one of those escape would replace
    // the real cause with an unrelated one - the exact opposite of what this method is for.
    try {
      deleteProvisionalRecords(takeIncomplete(new StringJoiner("; "), 0));
    } catch (final RuntimeException | Error e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not take back the incomplete records of a statement that failed for another reason", e);
    } finally {
      pending.clear();
      disarm();
    }
  }

  /**
   * Takes out of the pending set the records created at transaction level {@code fromLevel} or deeper (0: all of them), returning
   * those still not satisfying their existence constraints and describing each of them into {@code violations}.
   */
  private List<RID> takeIncomplete(final StringJoiner violations, final int fromLevel) {
    resolve();
    if (pending.isEmpty())
      return List.of();

    final List<RID> incomplete = new ArrayList<>();
    for (final Iterator<Map.Entry<RID, Integer>> it = pending.entrySet().iterator(); it.hasNext(); ) {
      final Map.Entry<RID, Integer> entry = it.next();
      if (entry.getValue() < fromLevel)
        // Created by an enclosing transaction, which this one cannot read: checked at its own commit point
        continue;

      final RID rid = entry.getKey();
      it.remove();

      final Document record;
      try {
        record = (Document) database.lookupByRID(rid, true);
      } catch (final RecordNotFoundException | ClassCastException e) {
        // Rolled back, or deleted later in the same statement: there is nothing left to constrain.
        forgetTally(rid);
        continue;
      }

      final String violation = firstUnmetExistenceConstraint(record);
      if (violation == null) {
        forgetTally(rid);
        continue;
      }

      violations.add(violation);
      incomplete.add(rid);
    }

    // Still armed: the deletion that follows is journaled like the writes that came before it (retractJournaledWrites)
    return incomplete;
  }

  /**
   * The first existence constraint the record does not satisfy, phrased for the end of the statement, or
   * {@code null} when it satisfies all of them. The rule itself is
   * {@link DocumentValidator#unmetExistenceConstraint}, shared with the write path so the question asked here is
   * the same one that was deferred there.
   */
  private static String firstUnmetExistenceConstraint(final Document record) {
    return record.getType().getPolymorphicProperties().stream()
        .map(property -> describeUnmetExistenceConstraint(record, property))
        .filter(Objects::nonNull)
        .findFirst()
        .orElse(null);
  }

  /**
   * How one unsatisfied existence constraint reads at the end of the statement, or null when it is satisfied. The
   * sentence itself is {@link DocumentValidator#describeUnmetExistenceConstraint}, shared with the
   * {@code CHECK DATABASE} scan that meets the same record later (#7952); only the RID is appended here, because
   * that scan reports the RID in a column of its own.
   */
  private static String describeUnmetExistenceConstraint(final Document record, final Property property) {
    final String described = DocumentValidator.describeUnmetExistenceConstraint(record, property);
    return described == null ? null : described + " (record " + record.getIdentity() + ")";
  }

  /**
   * Takes back the creations this scope allowed through. Best effort per record and never masks the validation
   * error that is on its way out: a record that cannot be deleted is logged, because the exception the caller is
   * about to see is the more useful of the two.
   */
  private int deleteProvisionalRecords(final List<RID> rids) {
    if (rids.isEmpty())
      return 0;

    // One transaction for the whole set rather than one per record: a statement that wrote thousands of records it
    // never completed would otherwise pay thousands of commits on its way out.
    //
    // joinCurrentTx is true because it has to be: inside an explicit transaction the provisional records are not
    // committed yet, so a private transaction could not even see them. Since #10135 a joined transaction() no longer
    // rolls the caller's transaction back when its block throws, but a delete failure must still not escape: it
    // would replace the validation error on its way out and stop the sweep halfway, so each delete swallows and logs
    // its own failure and the sweep continues.
    final int[] removed = { 0 };
    database.transaction(() -> {
      removed[0] = 0;
      for (final RID rid : rids)
        if (deleteProvisionalRecord(rid))
          removed[0]++;
    }, true);

    retractJournaledWrites();
    return removed[0];
  }

  /**
   * Deletes one provisional record, best effort: see {@link #deleteProvisionalRecords} for why it cannot throw.
   *
   * @return whether the record is gone, which a record that was already gone also satisfies
   */
  private boolean deleteProvisionalRecord(final RID rid) {
    try {
      final Record record = database.lookupByRID(rid, false);
      if (record != null) {
        database.deleteRecord(record);
        // The statement created this record and now takes it back, with every update it took meanwhile: nothing of it stands, so the
        // writes the transaction counted for it (the creation, those updates, this delete) are given back, and a caller that goes on
        // after the ValidationException is not told that part of the statement is left behind (issue #10379)
        final Integer updates = deferredUpdates != null ? deferredUpdates.remove(rid) : null;
        // The two writes every provisional record counted besides its tallied updates: its creation, counted when LocalDatabase
        // created it (createRecordNoLock), and the delete just made, counted by deleteRecordInternal. The test
        // StatementGuardTest.FailedStatementInCallerTransaction pins that the counter is where it was after the take-back.
        // Never below what the transaction had counted when the statement started. In another transaction than the statement started
        // in nothing is given back: the commit is refused, as for any half-applied statement
        final TransactionContext tx = database.getTransaction();
        if (tx == txAtOpen)
          tx.retractCompletedRecordWrites(2L + (updates != null ? updates : 0), writesAtOpen);
      }
      return true;
    } catch (final RecordNotFoundException e) {
      // Already gone - rolled back with the transaction that created it, or deleted by the statement itself.
      return true;
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not remove the incomplete record %s left by a statement that failed its existence constraints", e, rid);
      return false;
    }
  }

  private void register(final MutableDocument document, final int level) {
    // One document, one registration: validate() walks the properties, so a record missing two mandatory ones
    // defers twice in a row for the same instance.
    if (!unresolved.isEmpty() && unresolved.get(unresolved.size() - 1) == document)
      return;

    resolve();
    if (pending.size() >= sweepAt) {
      sweep(level);
      sweepAt = Math.max(SWEEP_THRESHOLD, pending.size() * 2);
    }
    if (unresolved.size() == unresolvedLevels.length)
      unresolvedLevels = Arrays.copyOf(unresolvedLevels, unresolvedLevels.length * 2);
    unresolvedLevels[unresolved.size()] = level;
    unresolved.add(document);

    if (!armed) {
      armed = true;
      ARMED_SCOPES.incrementAndGet();
    }
  }

  private void disarm() {
    if (armed) {
      armed = false;
      ARMED_SCOPES.decrementAndGet();
    }
  }

  private boolean isPending(final RID rid) {
    resolve();
    return pending.containsKey(rid);
  }

  /**
   * Moves into {@link #pending} the records whose creation has since assigned them a RID. One that still has none
   * is kept: its creation is on the stack right now (a create fired from inside another record's validation, for
   * instance), and dropping it here would lose the only reference to it.
   */
  private void resolve() {
    if (unresolved.isEmpty())
      return;

    int kept = 0;
    for (int i = 0; i < unresolved.size(); ++i) {
      final MutableDocument document = unresolved.get(i);
      final RID rid = document.getIdentity();
      if (rid != null)
        pending.put(rid, unresolvedLevels[i]);
      else {
        unresolved.set(kept, document);
        unresolvedLevels[kept++] = unresolvedLevels[i];
      }
    }
    while (unresolved.size() > kept)
      unresolved.remove(unresolved.size() - 1);
  }

  /** A record that leaves {@link #pending} without being taken back keeps no tally of updates, so a RID reused later starts from none. */
  private void forgetTally(final RID rid) {
    if (deferredUpdates != null)
      deferredUpdates.remove(rid);
  }

  /**
   * Drops from {@link #pending} every record the statement has completed since it was registered, among those created at transaction
   * level {@code fromLevel} or deeper: a record of an enclosing transaction cannot be read from this one, and would be dropped unchecked.
   */
  private void sweep(final int fromLevel) {
    for (final Iterator<Map.Entry<RID, Integer>> it = pending.entrySet().iterator(); it.hasNext(); ) {
      final Map.Entry<RID, Integer> entry = it.next();
      if (entry.getValue() < fromLevel)
        continue;
      final RID rid = entry.getKey();
      try {
        if (firstUnmetExistenceConstraint((Document) database.lookupByRID(rid, true)) == null) {
          it.remove();
          if (deferredUpdates != null)
            deferredUpdates.remove(rid);
        }
      } catch (final RecordNotFoundException | ClassCastException e) {
        it.remove();
        if (deferredUpdates != null)
          deferredUpdates.remove(rid);
      }
    }
  }

  private static DatabaseInternal databaseOf(final MutableDocument document) {
    final Database database = document.getDatabase();
    return database instanceof DatabaseInternal internal ? internal : null;
  }

  private static DatabaseContext.DatabaseContextTL contextOf(final DatabaseInternal database) {
    return DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
  }
}
