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

import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeLinkedList;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.Pair;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.BiPredicate;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * The commit of a transaction that changes edges between two databases (issue #15819). An edge of a bidirectional type is a record in the
 * database of its source vertex and a pointer in the incoming list of its destination, which can be in a linked database. The transaction
 * keeps the changes the linked databases need ({@link Change}) and its commit applies them there, in a transaction per database.
 * <p>
 * The commit runs the first phase on every database, in the order of their paths, so a conflict or a refusal in any of them rolls all of them
 * back. Then it runs the second phase, on the database of the transaction first: from there on the commit is done. A process that ends
 * before the other databases are written leaves a <i>note</i> behind, an ordinary record of the type {@link #PENDING_TYPE} the
 * transaction wrote in its own database with the edges it touched. When both databases are open again, {@link #settle} reads the notes and
 * makes the pointers agree with the edges. It compares states and repeats nothing, so a note that outlived a complete commit is harmless:
 * the notes of complete commits are deleted by the commits that follow.
 * <p>
 * In a cluster only the leader runs such a commit ({@link #commitReplicated}). Each database publishes an entry of its own in the replicated
 * log, the one of the database of the transaction first, with the note in it: no node can have the other entries without the first one. When
 * the leader fails between them, the next one finds the note, as an ordinary replicated record, and settles it ({@link #settleInterrupted}).
 */
public final class LinkedCommit {
  public static final String PENDING_TYPE = "DatabaseLinkPending";

  private static final String DATABASE = "database";
  private static final String TIME     = "time";
  private static final String CHANGES  = "changes";

  /** How many notes of complete commits a commit deletes. */
  private static final int  MAX_NOTES_DELETED = 100;
  private static final long RETRY_SETTLE_MS   = 10_000L;
  private static final int  SETTLE_ATTEMPTS   = 10;
  /** Each one waits a millisecond per file */
  private static final int  NOTES_LOCK_ATTEMPTS = 500;

  /** Held in read by a commit over two databases, and in write to settle what an interrupted one left: a commit under way looks like one. */
  private static final ReentrantReadWriteLock COMMITS = new ReentrantReadWriteLock();

  private LinkedCommit() {
  }

  /**
   * The phases of a commit on a replicated database, for {@link #commitReplicated}. All of them act on the transaction the calling thread has
   * on the database.
   */
  public interface Replication {
    /** Refuses, before anything is written, on a node that cannot commit: one that is not the leader, or whose copy is being replaced. */
    void checkCanCommit();

    /** Waits for the schema changes in progress, and makes the next ones wait until {@link #leave()}. */
    void enter();

    void leave();

    /**
     * The first phase. Ends the transaction, rolled back, when it fails.
     *
     * @return what {@link #publish} takes, or null when there was nothing to write and the transaction is ended
     */
    Object prepare();

    /**
     * Replicates what was prepared, and ends the transaction whatever happens. An exception means the cluster did not commit it, as far as
     * this node knows.
     *
     * @return null, or the error to report for a transaction the cluster did commit
     */
    RuntimeException publish(Object prepared);

    /** Rolls back what was prepared and not published. */
    void abandon(Object prepared);
  }

  enum Operation {
    /** The linked vertex gets a pointer to a new edge of this database */
    ADD,
    /** The linked vertex loses its pointer to a deleted edge of this database */
    REMOVE,
    /** A vertex of this database was deleted: the linked edge that ended in it goes too */
    DELETE_EDGE
  }

  /**
   * A change the transaction owes to a linked database.
   *
   * @param edge   the edge, as this database sees it
   * @param vertex the destination of the edge, as this database sees it
   * @param source the source of the edge, only for {@link Operation#ADD}
   * @param target the linked database, as it was opened when the grants of the caller were checked there
   */
  public record Change(Operation operation, RID edge, RID vertex, RID source, DatabaseInternal target) {
    int link() {
      return RID.linkOf((operation == Operation.DELETE_EDGE ? edge : vertex).getBucketId());
    }
  }

  /** What a database knows of its linked ones while it is open. */
  static final class State {
    // BY PATH, WITH THE INSTANCE: THE SAME DATABASE OPENED AGAIN HAS TO BE SETTLED AGAIN
    private final Map<String, Settled>       settled = new ConcurrentHashMap<>();
    // THE NOTES THAT COULD NOT BE SETTLED AND WERE SAID TO THE LOG: THE LEADER OF A CLUSTER MEETS THEM AT EVERY PASS
    private final Set<RID>                   waiting = ConcurrentHashMap.newKeySet();
    // THE NOTES OF COMPLETE COMMITS, FOR THE NEXT ONES TO DELETE
    private final ConcurrentLinkedQueue<RID> done    = new ConcurrentLinkedQueue<>();
    // IN A CLUSTER, THE LEADERSHIP THEY WERE WRITTEN IN: ANOTHER LEADER CAN DELETE THEM, AND GIVE THEIR RIDS TO OTHER NOTES
    private       long                       doneTerm;

    private synchronized void enterTerm(final long term) {
      if (doneTerm != term) {
        doneTerm = term;
        done.clear();
      }
    }

    private synchronized void completed(final long term, final List<RID> notes) {
      if (doneTerm == term)
        done.addAll(notes);
    }

    private boolean isSettled(final DatabaseInternal other) {
      final Settled known = settled.get(other.getDatabasePath());
      return known != null && known.database.refersTo(other.getEmbedded()) && (known.until == Long.MAX_VALUE
          || System.currentTimeMillis() < known.until);
    }

    private void settled(final DatabaseInternal other, final long until) {
      settled.put(other.getDatabasePath(), new Settled(new WeakReference<>(other.getEmbedded()), until));
    }
  }

  private record Settled(WeakReference<DatabaseInternal> database, long until) {
  }

  private static State stateOf(final DatabaseInternal database) {
    return ((LocalDatabase) database.getEmbedded()).getLinkedCommitState();
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // WHAT A TRANSACTION OWES
  // ------------------------------------------------------------------------------------------------------------------------------

  /** Refuses an edge of a bidirectional type whose linked destination cannot hold a pointer to it. To ask before anything is stored. */
  public static void checkDestination(final DatabaseInternal source, final RID vertex) {
    checkedDestination(source, vertex);
  }

  private static DatabaseInternal checkedDestination(final DatabaseInternal source, final RID vertex) {
    final DatabaseInternal target = DatabaseLinks.target(source, RID.linkOf(vertex.getBucketId()));
    if (DatabaseLinks.linkTo(target, source.getName()) == 0)
      throw DatabaseLinks.noLinkBack(source, target);
    checkAccess(source, target, RID.localBucketOf(vertex.getBucketId()), SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
    return target;
  }

  public static void edgeCreated(final DatabaseInternal database, final RID edge, final RID vertex, final RID source) {
    register(database, new Change(Operation.ADD, edge, vertex, source, checkedDestination(database, vertex).getEmbedded()));
  }

  public static void edgeDeleted(final DatabaseInternal database, final RID edge, final RID vertex) {
    if (database.getTransactionIfExists() instanceof TransactionContext tx && tx.isApplyingLinkedChanges())
      return;
    final DatabaseInternal target = DatabaseLinks.targetOfDelete(database, RID.linkOf(vertex.getBucketId()));
    if (target == null)
      return;
    checkAccess(database, target, RID.localBucketOf(vertex.getBucketId()), SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
    register(database, new Change(Operation.REMOVE, edge, vertex, null, target.getEmbedded()));
  }

  /** {@code vertex} is being deleted, and {@code edge}, stored in a linked database, ends in it. */
  public static void destinationDeleted(final DatabaseInternal database, final RID edge, final RID vertex) {
    final DatabaseInternal target = DatabaseLinks.targetOfDelete(database, RID.linkOf(edge.getBucketId()));
    if (target == null)
      return;
    checkAccess(database, target, RID.localBucketOf(edge.getBucketId()), SecurityDatabaseUser.ACCESS.DELETE_RECORD);
    register(database, new Change(Operation.DELETE_EDGE, edge, vertex, null, target.getEmbedded()));
  }

  private static void checkAccess(final DatabaseInternal source, final DatabaseInternal target, final int bucketId,
      final SecurityDatabaseUser.ACCESS access) {
    DatabaseLinks.readAsCaller(source, target, () -> {
      ((LocalDatabase) target.getEmbedded()).checkPermissionsOnFile(bucketId, access);
      return null;
    });
  }

  private static void register(final DatabaseInternal database, final Change change) {
    if (!(database.getTransactionIfExists() instanceof TransactionContext tx) || !tx.isActive())
      throw new TransactionException("An edge into a linked database can be changed only in a transaction");
    final Replication replication = replicationOf(database);
    if (replication != null)
      // SAID NOW, NOT AT THE COMMIT: THE CLIENT CAN STILL TAKE THE WHOLE TRANSACTION TO THE LEADER
      replication.checkCanCommit();
    if (!database.getSchema().existsType(PENDING_TYPE))
      // DROPPED BY HAND
      createPendingType(database);
    tx.addLinkedChange(change);
  }

  private static Replication replicationOf(final DatabaseInternal database) {
    return served(database).getLinkedCommitReplication();
  }

  /** The instance whose commits are replicated, when they are. */
  private static DatabaseInternal served(final DatabaseInternal database) {
    return database.getEmbedded().getWrappedDatabaseInstance();
  }

  /**
   * Refuses to a user, whatever its grants, what would let it write the notes: {@link #settle} acts on what they say with the rights of the
   * engine, in the linked databases too. The engine writes them with no user bound (see {@link #asEngine}). The type cannot be dropped either:
   * the delete of an edge needs it, and runs where it cannot be created again.
   *
   * @param typeName the name a type is about to get, or the type that is about to be changed
   */
  public static void checkNotPendingType(final Database database, final String typeName) {
    if (PENDING_TYPE.equals(typeName) && DatabaseLinks.currentUser((DatabaseInternal) database) != null)
      throw new SecurityException("Type '" + PENDING_TYPE + "' is reserved: only the engine writes it, to complete the commits over linked databases");
  }

  /**
   * As {@link #checkNotPendingType}, for a change that takes the type {@code typeName} away: a database that never had a link has no notes, so a
   * type of that name is the user's, who has to be able to rename or drop it to create a link (see {@link #checkPendingTypeIsTheEngines}).
   */
  public static void checkNotPendingTypeInUse(final Database database, final String typeName) {
    if (PENDING_TYPE.equals(typeName) && DatabaseLinks.hasLinks(database))
      checkNotPendingType(database, typeName);
  }

  /** Refuses the first link of a database that has a type of the user with the name of the notes: its records would be read as notes. */
  static void checkPendingTypeIsTheEngines(final DatabaseInternal database) {
    final DocumentType type = database.getSchema().getTypeOrNull(PENDING_TYPE);
    if (type == null)
      return;
    if (PENDING_TYPE.equals(type.getName()) && type.getClass() == LocalDocumentType.class && type.getSuperTypes().isEmpty()
        && type.getPropertyNames().isEmpty() && (DatabaseLinks.hasLinks(database) || asEngine(database, () -> database.countType(PENDING_TYPE, false)) == 0L))
      return;
    throw new SchemaException("Database '" + database.getName() + "' cannot be linked because it has a type '" + type.getName() + "' that answers to the name '"
        + PENDING_TYPE + "', reserved to the engine to complete the commits over linked databases. Rename or drop the type first");
  }

  static void createPendingType(final Database database) {
    if (!database.getSchema().existsType(PENDING_TYPE))
      asEngine((DatabaseInternal) database, () -> {
        database.getSchema().buildDocumentType().withName(PENDING_TYPE).withIgnoreIfExists(true).create();
        return null;
      });
  }

  /**
   * What the transaction of {@code database} changed in the incoming edges of the linked {@code vertex} and did not commit yet: the edges
   * added to it, and the ones removed from it. Null when there is nothing.
   */
  public static Pair<Collection<Change>, Collection<RID>> pendingOf(final DatabaseInternal database, final RID vertex) {
    if (!(database.getTransactionIfExists() instanceof TransactionContext tx) || tx.getLinkedChanges() == null)
      return null;
    Map<RID, Change> added = null;
    Map<RID, RID> removed = null;
    for (final Change change : tx.getLinkedChanges())
      if (change.vertex().equals(vertex)) {
        if (added == null) {
          added = new LinkedHashMap<>();
          removed = new LinkedHashMap<>();
        }
        if (change.operation() == Operation.ADD)
          added.put(change.edge(), change);
        else if (added.remove(change.edge()) == null)
          removed.put(change.edge(), change.edge());
      }
    return added == null ? null : new Pair<>(added.values(), removed.values());
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // COMMIT
  // ------------------------------------------------------------------------------------------------------------------------------

  /**
   * Runs {@code commit} with the read lock of every database the transaction writes to, taken in the same order by everyone: taken one by one
   * as the commit goes, they would let two commits and two schema changes wait for each other.
   */
  static void underLocks(final DatabaseInternal database, final TransactionContext tx, final Runnable commit) {
    // SETTLES WHAT AN EARLIER COMMIT LEFT, WHICH CANNOT BE DONE UNDER THE LOCK BELOW
    final List<DatabaseInternal> databases = new ArrayList<>(changesPerDatabase(database, tx).keySet());
    databases.add(database);
    underReadLocks(databases, () -> {
      COMMITS.readLock().lock();
      try {
        commit.run();
      } finally {
        COMMITS.readLock().unlock();
      }
      return null;
    });
  }

  private static <T> T underReadLocks(final List<DatabaseInternal> databases, final Callable<T> callable) {
    databases.sort(Comparator.comparing(DatabaseInternal::getDatabasePath));
    return underReadLocks(databases, 0, callable);
  }

  private static <T> T underReadLocks(final List<DatabaseInternal> databases, final int next, final Callable<T> callable) {
    return databases.get(next)
        .executeInReadLock(next == databases.size() - 1 ? callable : () -> underReadLocks(databases, next + 1, callable));
  }

  private static Map<DatabaseInternal, List<Change>> changesPerDatabase(final DatabaseInternal database, final TransactionContext tx) {
    final Map<DatabaseInternal, List<Change>> result = new LinkedHashMap<>();
    for (final Change change : tx.getLinkedChanges()) {
      final DatabaseInternal target = DatabaseLinks.targetOfDelete(database, change.link());
      if (target == null)
        throw new DatabaseLinkException("The database of the link " + change.link() + " of '" + database.getName()
            + "' was closed while the transaction was changing its edges");
      if (target.getEmbedded() != change.target())
        // THE RIGHTS OF THE CALLER, AND THE VERTICES, WERE THE ONES OF THE OTHER COPY: THE STATEMENT ASKS AGAIN
        throw new ConcurrentModificationException("The database '" + target.getName() + "', linked from '" + database.getName()
            + "', was opened again while the transaction was changing its edges. Please retry the operation");
      result.computeIfAbsent(target, k -> new ArrayList<>()).add(change);
    }
    return result;
  }

  /** Whether the commit of {@code tx} has to write in linked databases too. */
  public static boolean isNeededBy(final TransactionContext tx) {
    return tx != null && tx.getLinkedChanges() != null;
  }

  /**
   * Commits {@code tx}, of the replicated {@code database}, and what it owes to the linked databases. No lock of a database is held while
   * an entry is replicated: the transactions keep the locks of their files, as any replicated commit does.
   */
  public static void commitReplicated(final DatabaseInternal database, final TransactionContext tx) {
    final Set<DatabaseInternal> others = changesPerDatabase(database, tx).keySet();
    final List<DatabaseInternal> participants = new ArrayList<>(others);
    participants.add(database);
    participants.sort(Comparator.comparing(DatabaseInternal::getDatabasePath));
    final List<Replication> replications = new ArrayList<>(participants.size());
    for (final DatabaseInternal participant : participants) {
      final Replication replication = replicationOf(participant);
      if (replication == null)
        throw new DatabaseLinkException("Database '" + participant.getName() + "' is not replicated, so its edges cannot be changed together with "
            + "the ones of a replicated database");
      replication.checkCanCommit();
      replications.add(replication);
    }

    // What the transactions of the linked databases owe to a refresh, a view or a listener is work with a commit of its own, that waits at the
    // gates of this one: it runs once they are left, as what the transaction of the database owes does (issue #12251)
    final List<Runnable> owed = new ArrayList<>(0);
    int entered = 0;
    COMMITS.readLock().lock();
    try {
      for (final Replication replication : replications) {
        replication.enter();
        ++entered;
      }
      // WHAT FAILS AFTER THE COMMIT POINT IS SETTLED BY A THREAD OF THE LEADER, NOT BY THIS ONE: SEE settleInterrupted
      commit(database, tx, true, owed);
    } finally {
      while (entered > 0)
        replications.get(--entered).leave();
      COMMITS.readLock().unlock();
      runOwed(database, owed);
    }
  }

  /**
   * Commits {@code tx}, of {@code database}, and what it owes to the linked databases.
   *
   * @param owed gets the callbacks of all the transactions, for {@link #runOwed} once they have ended and the locks are released: an error of
   *             one stops none of them half way, and one that changes a schema finds no lock of this commit
   */
  static Binary commit(final DatabaseInternal database, final TransactionContext tx, final List<Runnable> owed) {
    tx.deferCallbacks();
    try {
      return commit(database, tx, false, owed);
    } finally {
      final Runnable own = tx.takeDeferredCallbacks();
      if (own != null)
        owed.addFirst(own);
    }
  }

  static void runOwed(final DatabaseInternal database, final List<Runnable> owed) {
    Error error = null;
    for (final Runnable callbacks : owed)
      try {
        callbacks.run();
      } catch (final RuntimeException e) {
        // THE OUTCOME OF THE COMMIT IS DECIDED
        LogManager.instance().log(LinkedCommit.class, Level.WARNING, "Error on the callbacks of a commit over the databases linked to '%s'", e,
            database.getName());
      } catch (final Error e) {
        if (error == null)
          error = e;
        else if (error != e)
          error.addSuppressed(e);
      }
    if (error != null)
      throw error;
  }

  /** @param owed gets the callbacks the transactions of the linked databases owe */
  private static Binary commit(final DatabaseInternal database, final TransactionContext tx, final boolean replicated,
      final List<Runnable> owed) {
    final int size = tx.getLinkedChanges().size();
    final Map<DatabaseInternal, List<Change>> changes = changesPerDatabase(database, tx);
    final State state = stateOf(database);
    final List<RID> deletedNotes = new ArrayList<>();
    final List<RID> notes = new ArrayList<>(changes.size());
    final Map<DatabaseInternal, TransactionContext> others = new LinkedHashMap<>();
    final Map<DatabaseInternal, Object> prepared = new LinkedHashMap<>();
    final TriggerUser user = triggerUserOn(database, database);
    final Map<DatabaseInternal, TriggerUser> users = new HashMap<>();
    for (final DatabaseInternal target : changes.keySet())
      users.put(target, triggerUserOn(database, target));
    final long term = served(database).getLeadershipTerm();
    state.enterTerm(term);
    boolean committed = false;
    try {
      lockNotes(database, tx);
      asEngine(database, user, () -> {
        for (final Map.Entry<DatabaseInternal, List<Change>> entry : changes.entrySet())
          notes.add(writeNote(database, entry.getKey(), entry.getValue()));
        for (RID note; deletedNotes.size() < MAX_NOTES_DELETED && (note = state.done.poll()) != null; ) {
          deletedNotes.add(note);
          deleteNote(database, note);
        }
        return null;
      });

      for (final Map.Entry<DatabaseInternal, List<Change>> entry : changes.entrySet())
        others.put(entry.getKey(), apply(database, entry.getKey(), entry.getValue(), users.get(entry.getKey()), owed));

      final List<DatabaseInternal> all = new ArrayList<>(others.keySet());
      all.add(database);
      all.sort(Comparator.comparing(DatabaseInternal::getDatabasePath));
      tx.setLinkedChangesCoordinated(true);
      for (final DatabaseInternal participant : all)
        prepared.put(participant, participant == database ?
            prepare(database, tx, replicated) :
            asEngine(participant, users.get(participant), () -> prepare(participant, others.get(participant), replicated)));

      if (tx.getLinkedChanges() == null || tx.getLinkedChanges().size() != size)
        throw new TransactionException("An edge into a linked database was changed while the transaction was being committed");

      // THE COMMIT POINT: AFTER IT THE NOTE IS THERE, AND WHAT IS MISSING IN THE OTHER DATABASES CAN BE COMPLETED
      final Object own = prepared.remove(database);
      RuntimeException failure = null;
      try {
        if (replicated)
          failure = replicationOf(database).publish(own);
        else
          tx.commit2ndPhaseAsConfigured((TransactionContext.TransactionPhase1) own);
        committed = true;
      } finally {
        if (!committed)
          // IT CAN HAVE REACHED THE WAL, AND THEN THE NEXT OPEN REPLAYS IT: WHATEVER THE NOTE SAYS THEN IS SETTLED THEN
          unsettle(database, changes.keySet());
      }

      LinkedCommitIncompleteException incomplete = null;
      for (final Map.Entry<DatabaseInternal, TransactionContext> other : others.entrySet()) {
        final RuntimeException missed = commitOther(database, other.getKey(), other.getValue(), prepared.remove(other.getKey()), replicated,
            users.get(other.getKey()), owed);
        if (missed != null) {
          if (incomplete == null)
            incomplete = incomplete(database, other.getKey(), replicated);
          incomplete.addSuppressed(missed);
        }
      }
      if (incomplete == null)
        state.completed(term, notes);
      if (failure != null)
        throw failure;
      if (incomplete != null)
        throw incomplete;
      return replicated ? null : ((TransactionContext.TransactionPhase1) own).result;

    } finally {
      if (!committed) {
        if (!replicated)
          state.completed(term, deletedNotes);
        else
          // THE CLUSTER CAN HAVE COMMITTED IT ALL THE SAME, AND THE RIDS OF THE NOTES BE THE ONES OF OTHER NOTES BY NOW: THE NOTES STILL
          // THERE ARE LEFT TO settleInterrupted
          for (final Map.Entry<DatabaseInternal, Object> entry : prepared.entrySet())
            if (entry.getValue() != null)
              release(entry.getKey(), () -> replicationOf(entry.getKey()).abandon(entry.getValue()));
        for (final Map.Entry<DatabaseInternal, TransactionContext> other : others.entrySet())
          release(other.getKey(), () -> end(other.getKey(), other.getValue(), true, users.get(other.getKey()), owed));
        release(database, () -> rollback(tx));
      } else if (!prepared.isEmpty()) {
        // AN ERROR IN ONE DATABASE KEPT THE COMMIT FROM THE NEXT ONES: THEIR LOCKS ARE RELEASED, THE NOTES SAY WHAT IS MISSING THERE
        unsettle(database, prepared.keySet());
        for (final Map.Entry<DatabaseInternal, Object> entry : prepared.entrySet()) {
          if (replicated && entry.getValue() != null)
            release(entry.getKey(), () -> replicationOf(entry.getKey()).abandon(entry.getValue()));
          release(entry.getKey(), () -> end(entry.getKey(), others.get(entry.getKey()), true, users.get(entry.getKey()), owed));
        }
      }
    }
  }

  private static void rollback(final TransactionContext tx) {
    try {
      if (tx.isActive())
        tx.rollback();
    } finally {
      if (tx.isActive())
        // IT FAILED PART WAY, ONCE IT HAD TAKEN THE CHANGES BACK: THE LOCKS GO, AND THE THREAD DOES NOT GO ON IN IT
        tx.reset();
    }
  }

  /** Runs a step that gives up what a commit prepared in {@code database}. One that fails keeps no other database locked, nor hides why the commit failed. */
  private static void release(final DatabaseInternal database, final Runnable step) {
    try {
      step.run();
    } catch (final RuntimeException | Error e) {
      LogManager.instance().log(LinkedCommit.class, Level.SEVERE,
          "Error on giving up a commit over linked databases in database '%s'", e, database.getName());
    }
  }

  /**
   * A transaction that locked its files explicitly locks no other at commit, and the files of the notes are not ones its caller knows of. The
   * wait is bounded: the commit that holds one can be waiting for a file this transaction holds.
   */
  private static void lockNotes(final DatabaseInternal database, final TransactionContext tx) {
    if (!tx.holdsExplicitLocks())
      return;
    final int[] files = database.getSchema().getType(PENDING_TYPE).getBuckets(false).stream().mapToInt(Bucket::getFileId).toArray();
    for (int attempt = 0; !tx.tryExtendExplicitLock(files); ++attempt)
      if (attempt == NOTES_LOCK_ATTEMPTS)
        throw new ConcurrentModificationException(
            "Another transaction of database '" + database.getName() + "' is changing edges into a linked database. Please retry the operation");
  }

  private static Object prepare(final DatabaseInternal database, final TransactionContext tx, final boolean replicated) {
    return replicated ? replicationOf(database).prepare() : tx.commit1stPhase(true);
  }

  /** The outcome of a commit that is done, for which an ordinary error would make the caller write its edges again. */
  private static LinkedCommitIncompleteException incomplete(final DatabaseInternal database, final DatabaseInternal other,
      final boolean replicated) {
    return new LinkedCommitIncompleteException("The transaction is committed in database '" + database.getName()
        + "', but its changes to the edges of the linked database '" + other.getName() + "' failed: they are completed "
        + (replicated ? "by the leader in a moment" : "when the link is used again") + ". Do not retry the transaction, it would be applied twice");
  }

  /** @return why {@code other} misses its part of the transaction, null when it has it */
  private static RuntimeException commitOther(final DatabaseInternal database, final DatabaseInternal other, final TransactionContext tx,
      final Object prepared, final boolean replicated, final TriggerUser user, final List<Runnable> owed) {
    boolean done = false;
    try {
      final RuntimeException failure = asEngine(other, user, () -> {
        if (replicated)
          return prepared == null ? null : replicationOf(other).publish(prepared);
        tx.commit2ndPhaseAsConfigured((TransactionContext.TransactionPhase1) prepared);
        return null;
      });
      if (failure != null)
        // COMMITTED IN THE CLUSTER, WHICH IS WHAT COUNTS HERE
        LogManager.instance().log(LinkedCommit.class, Level.WARNING, "The changes to the edges of the linked database '%s' are committed, with an error",
            failure, other.getName());
      ((LocalDatabase) other.getEmbedded()).incrementStatsWriteTx();
      done = true;
      return null;
    } catch (final RuntimeException e) {
      LogManager.instance().log(LinkedCommit.class, Level.SEVERE,
          "The transaction is committed in database '%s', but its changes to the edges of the linked database '%s' failed: they are completed when "
              + "%s", e, database.getName(), other.getName(), replicated ? "by the leader in a moment" : "when the link is used again");
      return e;
    } finally {
      if (!done)
        unsettle(database, List.of(other));
      end(other, tx, false, user, owed);
    }
  }

  /** Applies the changes in a transaction of its own on {@code target}, and leaves it open. */
  private static TransactionContext apply(final DatabaseInternal database, final DatabaseInternal target, final List<Change> changes,
      final TriggerUser user, final List<Runnable> owed) {
    return asEngine(target, user, () -> {
      final TransactionContext tx = begin(target);
      tx.deferCallbacks();
      boolean applied = false;
      try {
        // A DELETE GOES THROUGH A DROPPED LINK TOO. WITH NONE EVER, NOTHING OF THIS DATABASE IS THERE
        final int linkBack = DatabaseLinks.linkEverTo(target, database.getName());
        final boolean canAdd = DatabaseLinks.linkTo(target, database.getName()) > 0;
        for (final Change change : changes) {
          if (change.operation() == Operation.ADD && !canAdd)
            throw DatabaseLinks.noLinkBack(database, target);
          if (linkBack == 0)
            continue;
          switch (change.operation()) {
          case ADD -> {
            if (!addPointer(target, local(target, change.vertex()), linked(target, linkBack, change.edge()), linked(target, linkBack, change.source())))
              // IT WAS THERE WHEN THE EDGE WAS CREATED: A RETRY GETS THE NOT-FOUND
              throw new ConcurrentModificationException("Vertex " + change.vertex() + ", the destination of the new edge " + change.edge()
                  + ", was deleted from the linked database '" + target.getName() + "' by another transaction");
          }
          case REMOVE -> removePointer(target, local(target, change.vertex()), linked(target, linkBack, change.edge()));
          case DELETE_EDGE -> deleteEdge(target, local(target, change.edge()), linked(target, linkBack, change.vertex()));
          }
        }
        applied = true;
        return tx;
      } finally {
        if (!applied)
          end(target, tx, true, user, owed);
      }
    });
  }

  private static TransactionContext begin(final DatabaseInternal database) {
    served(database).begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    final TransactionContext tx = (TransactionContext) database.getTransactionIfExists();
    tx.setApplyingLinkedChanges(true);
    return tx;
  }

  private static void end(final DatabaseInternal database, final TransactionContext tx, final boolean rollback) {
    end(database, tx, rollback, TriggerUser.UNKNOWN, null);
  }

  private static void end(final DatabaseInternal database, final TransactionContext tx, final boolean rollback, final TriggerUser user,
      final List<Runnable> owed) {
    try {
      if (rollback)
        rollback(tx);
    } finally {
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      if (context != null && context.getLastTransaction() == tx)
        context.popIfNotLastTransaction();
      final Runnable callbacks = owed != null && tx.isDeferringCallbacks() ? tx.takeDeferredCallbacks() : null;
      if (callbacks != null)
        owed.add(() -> asEngine(database, user, () -> {
          runCallbacks(database, tx, callbacks);
          return null;
        }));
    }
  }

  /**
   * Runs what the ended {@code tx} owes with it on top of the transactions of the thread, as any commit does: with one of the caller there,
   * the work would join it and be lost when it rolls back.
   */
  private static void runCallbacks(final DatabaseInternal database, final TransactionContext tx, final Runnable callbacks) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final boolean nested = context.getLastTransaction() != tx;
    if (nested)
      context.pushTransaction(tx);
    try {
      callbacks.run();
    } finally {
      if (nested && context.getLastTransaction() == tx)
        context.popIfNotLastTransaction();
    }
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // THE TWO SIDES OF AN EDGE
  // ------------------------------------------------------------------------------------------------------------------------------

  private static RID local(final DatabaseInternal database, final RID rid) {
    return new DatabaseRID(database, RID.localBucketOf(rid.getBucketId()), rid.getPosition());
  }

  private static RID linked(final DatabaseInternal database, final int link, final RID rid) {
    return new DatabaseRID(database, RID.linkedBucketId(link, RID.localBucketOf(rid.getBucketId())), rid.getPosition());
  }

  /**
   * The record, null when it does not exist. One a listener hides exists: taken for a missing one, the other side of its edges would be deleted.
   */
  private static Record recordOrNull(final DatabaseInternal database, final RID rid) {
    if (!database.existsRecord(rid))
      return null;
    try {
      final Record record = database.lookupByRID(rid, true);
      if (record != null)
        return record;
    } catch (final RecordNotFoundException e) {
      // HIDDEN, OR DELETED MEANWHILE
    }
    if (database.existsRecord(rid))
      throw new HiddenRecordException("Record " + rid + " of the linked database '" + database.getName()
          + "' exists but a listener does not let it be read: its edges between the two databases are left as they are");
    return null;
  }

  private static final class HiddenRecordException extends DatabaseLinkException {
    private HiddenRecordException(final String message) {
      super(message);
    }
  }

  private static Vertex vertexOrNull(final DatabaseInternal database, final RID rid) {
    return recordOrNull(database, rid) instanceof Vertex vertex ? vertex : null;
  }

  private static boolean addPointer(final DatabaseInternal database, final RID vertexRID, final RID edge, final RID source) {
    final Vertex vertex = vertexOrNull(database, vertexRID);
    if (vertex == null)
      return false;
    database.getGraphEngine().connectIncomingEdge(vertex, source, edge);
    return true;
  }

  private static void removePointer(final DatabaseInternal database, final RID vertexRID, final RID edge) {
    final Vertex vertex = vertexOrNull(database, vertexRID);
    if (vertex != null)
      database.getGraphEngine().disconnectIncomingEdge(vertex, edge);
  }

  private static EdgeLinkedList incomingOf(final DatabaseInternal database, final RID vertexRID) {
    final Vertex vertex = vertexOrNull(database, vertexRID);
    return vertex == null ? null : database.getGraphEngine().getEdgeHeadChunk((VertexInternal) vertex.getRecord(), Vertex.DIRECTION.IN);
  }

  /** The edge {@code rid} when it still ends in {@code destination}: its RID can be the one of a newer edge. */
  private static Edge edgeInto(final DatabaseInternal database, final RID rid, final RID destination) {
    return recordOrNull(database, rid) instanceof Edge edge && destination.equals(edge.getIn()) ? edge : null;
  }

  private static void deleteEdge(final DatabaseInternal database, final RID rid, final RID destination) {
    final Edge edge = edgeInto(database, rid, destination);
    if (edge != null && !database.deleteRecordReportingVeto(edge))
      // AS THE DELETE OF A VERTEX WITH A LOCAL EDGE A LISTENER REFUSES TO DELETE
      throw RecordVetoedException.ofDelete(edge.getIdentity());
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // NOTES
  // ------------------------------------------------------------------------------------------------------------------------------

  /** The bucket ids of a note are the ones each database gives to its own records, so it does not depend on the link numbers. */
  private static RID writeNote(final DatabaseInternal database, final DatabaseInternal target, final List<Change> changes) {
    final StringBuilder text = new StringBuilder(changes.size() * 24);
    for (final Change change : changes) {
      if (!text.isEmpty())
        text.append(' ');
      text.append(change.operation() == Operation.DELETE_EDGE ? '<' : '>');
      append(text, change.edge()).append('>');
      append(text, change.vertex()).append('>');
      if (change.source() != null)
        append(text, change.source());
    }
    final MutableDocument note = database.newDocument(PENDING_TYPE).set(DATABASE, target.getName()).set(TIME, System.currentTimeMillis())
        .set(CHANGES, text.toString());
    if (!note.saveReportingVeto())
      // WITHOUT THE NOTE NOTHING COMPLETES THE COMMIT AFTER A CRASH
      throw RecordVetoedException.ofCreate(PENDING_TYPE);
    return note.getIdentity();
  }

  private static StringBuilder append(final StringBuilder text, final RID rid) {
    return text.append(RID.localBucketOf(rid.getBucketId())).append(':').append(rid.getPosition());
  }

  private static RID parse(final String text) {
    final int separator = text.indexOf(':');
    return new RID(Integer.parseInt(text.substring(0, separator)), Long.parseLong(text.substring(separator + 1)));
  }

  private static void deleteNote(final DatabaseInternal database, final RID note) {
    try {
      if (database.existsRecord(note) && database.lookupByRID(note, true) instanceof Document document && PENDING_TYPE.equals(document.getTypeName()))
        document.delete();
    } catch (final RecordNotFoundException e) {
      // DELETED BY HAND
    }
  }

  /**
   * An edge between two databases, with the RIDs each one gives to its own records.
   *
   * @param holder        stores the edge
   * @param other         stores the vertex it ends in
   * @param bidirectional whether the vertex has to have a pointer to it. Always so for an edge a note names
   */
  public record CrossEdge(DatabaseInternal holder, DatabaseInternal other, RID edge, RID vertex, boolean bidirectional) {
  }

  /** @param fromHolder whether the note is of the database that stores the edge: it created or deleted the edge, the other the vertex */
  private record Noted(long time, boolean fromHolder, CrossEdge edge) {
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // SETTLING
  // ------------------------------------------------------------------------------------------------------------------------------

  /** To be called when {@code database} gets a link to {@code other}: the notes that waited for one can be settled at the next use. */
  static void linked(final DatabaseInternal database, final DatabaseInternal other) {
    unsettle(database, List.of(other));
  }

  private static void unsettle(final DatabaseInternal database, final Collection<DatabaseInternal> others) {
    for (final DatabaseInternal other : others) {
      stateOf(database).settled.remove(other.getDatabasePath());
      stateOf(other).settled.remove(database.getDatabasePath());
    }
  }

  /**
   * Completes the commits over the two databases that a crash, or a failure, interrupted. Done once for a pair of open databases: later calls
   * cost a lookup in a map.
   */
  static void settle(final DatabaseInternal database, final DatabaseInternal other) {
    if (served(database).isReplicated())
      // THE LEADER DOES IT, IN A THREAD OF ITS OWN: THE CALLER CAN HOLD LOCKS A REPLICATED COMMIT WAITS FOR
      return;
    final State state = stateOf(database);
    if (state.isSettled(other))
      return;
    if (COMMITS.getReadHoldCount() > 0 || COMMITS.isWriteLockedByCurrentThread())
      return;

    underReadLocks(new ArrayList<>(List.of(database, other)), () -> {
      COMMITS.writeLock().lock();
      try {
        if (!state.isSettled(other)) {
          long until = Long.MAX_VALUE;
          try {
            settleNotes(database, other);
          } catch (final RuntimeException e) {
            // THE RECORDS CAN BE READ ALL THE SAME
            until = System.currentTimeMillis() + RETRY_SETTLE_MS;
            LogManager.instance().log(LinkedCommit.class, Level.WARNING,
                "Cannot complete the interrupted commits over the linked databases '%s' and '%s': some edges between them can be missing from one side",
                e, database.getName(), other.getName());
          }
          state.settled(other, until);
          stateOf(other).settled(database, until);
        }
      } finally {
        COMMITS.writeLock().unlock();
      }
      return null;
    });
  }

  /**
   * Completes, on the leader of a cluster, the commits of {@code database} a previous leader, or a failure, interrupted. To be called with no
   * lock of a database held.
   *
   * @param minAgeMs the pairs of databases that have no note as old as this are left alone: the commits under way have notes too
   *
   * @return false when a linked database is not open here, or the leadership was lost, and there is more to do
   */
  public static boolean settleInterrupted(final DatabaseInternal database, final long minAgeMs) {
    if (!database.getSchema().existsType(PENDING_TYPE) || database.countType(PENDING_TYPE, false) == 0)
      return true;
    final long newest = System.currentTimeMillis() - minAgeMs;
    final Set<String> names = new LinkedHashSet<>();
    inTransaction(database, () -> {
      for (final Iterator<Record> it = database.iterateType(PENDING_TYPE, false); it.hasNext(); ) {
        final Document note = it.next().asDocument();
        if (note.getLong(TIME) <= newest)
          names.add(note.getString(DATABASE));
      }
      return null;
    });
    boolean complete = true;
    for (final String name : names) {
      final DatabaseInternal other = DatabaseLinks.openDatabase(database, name);
      complete &= other != null && settleNow(database, other);
    }
    return complete;
  }

  private static boolean settleNow(final DatabaseInternal database, final DatabaseInternal other) {
    if (COMMITS.getReadHoldCount() > 0)
      // NESTED IN ANOTHER COMMIT
      return false;
    COMMITS.writeLock().lock();
    try {
      if (served(database).getLeadershipTerm() < 0)
        return false;
      settleNotes(database, other);
      return true;
    } catch (final RuntimeException e) {
      LogManager.instance().log(LinkedCommit.class, Level.WARNING,
          "Cannot complete the interrupted commits over the linked databases '%s' and '%s' yet: some edges between them can be missing from one side",
          e, database.getName(), other.getName());
      return false;
    } finally {
      COMMITS.writeLock().unlock();
    }
  }

  private static void settleNotes(final DatabaseInternal database, final DatabaseInternal other) {
    final Map<RID, List<CrossEdge>> notesHere = new LinkedHashMap<>();
    final Map<RID, List<CrossEdge>> notesThere = new LinkedHashMap<>();
    final List<Noted> noted = new ArrayList<>();
    readNotes(database, other, notesHere, noted);
    readNotes(other, database, notesThere, noted);
    if (notesHere.isEmpty() && notesThere.isEmpty())
      return;
    if (database.getMode() != ComponentFile.MODE.READ_WRITE || other.getMode() != ComponentFile.MODE.READ_WRITE)
      return;

    // THE NEWEST NOTE OF AN EDGE SAYS WHICH OF THE TWO SIDES IS RIGHT
    noted.sort(Comparator.comparingLong(Noted::time));
    final Map<CrossEdge, Noted> edges = new LinkedHashMap<>();
    for (final Noted note : noted)
      edges.merge(note.edge(), note, LinkedCommit::lastOf);
    HiddenRecordException hidden = null;
    final Set<CrossEdge> unsettled = new HashSet<>();
    for (final Map.Entry<CrossEdge, Noted> entry : edges.entrySet())
      try {
        if (!settleEdge(entry.getKey(), entry.getValue().fromHolder()))
          unsettled.add(entry.getKey());
      } catch (final HiddenRecordException e) {
        // IT KEEPS NONE OF THE OTHERS FROM BEING SETTLED
        hidden = e;
      }
    if (hidden != null)
      // THE NOTES STAY, FOR WHEN IT CAN BE READ
      throw hidden;

    // LAST: INTERRUPTED HERE, THE NEXT TIME STARTS OVER
    deleteNotes(database, other, notesHere, unsettled);
    deleteNotes(other, database, notesThere, unsettled);
    LogManager.instance().log(LinkedCommit.class, Level.FINE, "Checked %d edge(s) between the linked databases '%s' and '%s'", null, edges.size(),
        database.getName(), other.getName());
  }

  /**
   * The note of the later commit, of two notes of one edge sorted by time. Two commits within one millisecond have the same time: when one
   * created the edge and the other deleted the vertex, the deletion was the last one if the vertex is not there.
   */
  private static Noted lastOf(final Noted previous, final Noted next) {
    if (previous.time() != next.time() || previous.fromHolder() == next.fromHolder())
      return next;
    final CrossEdge edge = next.edge();
    try {
      final boolean vertexExists = inTransaction(edge.other(), () -> vertexOrNull(edge.other(), edge.vertex()) != null);
      return next.fromHolder() == vertexExists ? next : previous;
    } catch (final HiddenRecordException e) {
      // settleEdge() MEETS IT AGAIN, AND LEAVES ONLY THIS EDGE AS IT IS
      return next;
    }
  }

  /**
   * @return false when the edge is left as it is, because the other database is not the one the note is about, as far as can be told: it has no
   * link back, or not the vertex the edge ends in. A copy older than the vertex looks the same as one where the vertex was deleted, and only
   * the second would allow to delete the edge: CHECK DATABASE FIX does, when it is asked to
   */
  private static boolean settleEdge(final CrossEdge noted, final boolean fromHolder) {
    final int linkToOther = DatabaseLinks.linkEverTo(noted.holder(), noted.other().getName());
    final int linkToHolder = DatabaseLinks.linkEverTo(noted.other(), noted.holder().getName());
    if (linkToOther == 0 || linkToHolder == 0)
      return false;
    final RID destination = linked(noted.holder(), linkToOther, noted.vertex());
    final RID pointer = linked(noted.other(), linkToHolder, noted.edge());

    final RID source = inTransaction(noted.holder(), () -> {
      final Edge edge = edgeInto(noted.holder(), noted.edge(), destination);
      return edge == null ? null : edge.getOut();
    });
    final Boolean present = inTransaction(noted.other(), () -> {
      if (vertexOrNull(noted.other(), noted.vertex()) == null)
        return null;
      final EdgeLinkedList list = incomingOf(noted.other(), noted.vertex());
      return list != null && list.containsEdge(pointer);
    });

    if (source == null) {
      if (Boolean.TRUE.equals(present))
        inTransaction(noted.other(), () -> {
          removePointer(noted.other(), noted.vertex(), pointer);
          return null;
        });
    } else if (!Boolean.TRUE.equals(present)) {
      if (fromHolder)
        return present != null && inTransaction(noted.other(),
            () -> addPointer(noted.other(), noted.vertex(), pointer, linked(noted.other(), linkToHolder, source)));
      // THE NOTE IS OF THE COMMIT THAT DELETED THE VERTEX
      inTransaction(noted.holder(), () -> {
        deleteEdge(noted.holder(), noted.edge(), destination);
        return null;
      });
    }
    return true;
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // CHECK DATABASE
  // ------------------------------------------------------------------------------------------------------------------------------

  /** What is missing of an edge between two databases. */
  public enum BrokenSide {
    /** The edge is there, the vertex it ends in is not */
    DESTINATION,
    /** The edge and the vertex are there, the vertex does not list the edge */
    POINTER,
    /** The vertex lists an edge that is not there, or that ends elsewhere */
    EDGE
  }

  /** Whether the database of the destination can name the edges of the other one: it has a link to it, or had one. */
  public static boolean canPointBack(final CrossEdge edge) {
    return DatabaseLinks.linkEverTo(edge.other, edge.holder.getName()) > 0 && DatabaseLinks.linkEverTo(edge.holder, edge.other.getName()) > 0;
  }

  /**
   * Whether the destination of a stored edge is there and, for a bidirectional one, lists it.
   *
   * @param lists answers whether the incoming list of a vertex has a pointer
   *
   * @return null when that cannot be told: the list cannot be read, or its database has no link to name the edge with
   */
  public static Boolean isPointedBack(final CrossEdge edge, final BiPredicate<VertexInternal, RID> lists) {
    return asEngine(edge.other, () -> {
      final Vertex vertex = vertexOrNull(edge.other, edge.vertex);
      if (vertex == null)
        return false;
      if (!edge.bidirectional)
        return true;
      if (!canPointBack(edge))
        return null;
      try {
        return lists.test((VertexInternal) vertex.getRecord(), pointerTo(edge));
      } catch (final RuntimeException e) {
        // THE CHECK OF THAT DATABASE REBUILDS IT
        return null;
      }
    });
  }

  public static boolean existsVertex(final DatabaseInternal database, final RID vertex) {
    return asEngine(database, () -> vertexOrNull(database, vertex) != null);
  }

  /** Whether the edge is there, and ends in the vertex. */
  public static boolean existsEdge(final CrossEdge edge) {
    return asEngine(edge.holder, () -> edgeInto(edge.holder, edge.edge, destinationOf(edge)) != null);
  }

  /** Calls {@code consumer} with the RIDs, in their own databases, of the edges of the type {@code holder} stores into {@code other} and of their destinations. */
  public static void forEachEdgeInto(final DatabaseInternal holder, final DatabaseInternal other, final String type,
      final BiConsumer<RID, RID> consumer) {
    final int link = DatabaseLinks.linkEverTo(holder, other.getName());
    if (link == 0)
      return;
    asEngine(holder, () -> {
      for (final Iterator<Record> it = holder.iterateType(type, false); it.hasNext(); )
        if (it.next() instanceof Edge edge && edge.getIn() != null && RID.linkOf(edge.getIn().getBucketId()) == link)
          consumer.accept(edge.getIdentity(), new RID(RID.localBucketOf(edge.getIn().getBucketId()), edge.getIn().getPosition()));
      return null;
    });
  }

  /** What is missing of the edge as the two databases are now, null when nothing is. */
  public static BrokenSide brokenSideOf(final CrossEdge edge) {
    final boolean exists = existsEdge(edge);
    final Boolean pointedBack = isPointedBack(edge, (vertex, pointer) -> {
      final EdgeLinkedList list = edge.other.getGraphEngine().getEdgeHeadChunk(vertex, Vertex.DIRECTION.IN);
      return list != null && list.containsEdge(pointer);
    });
    if (!exists)
      return edge.bidirectional && Boolean.TRUE.equals(pointedBack) ? BrokenSide.EDGE : null;
    if (!existsVertex(edge.other, edge.vertex))
      return BrokenSide.DESTINATION;
    return Boolean.FALSE.equals(pointedBack) ? BrokenSide.POINTER : null;
  }

  /**
   * Makes the two sides of an edge agree with the one that stores it: the vertex gets the pointer it misses or loses the one to an edge that
   * is not there, and an edge into a vertex that does not exist is deleted. No commit over linked databases runs meanwhile. To be called with
   * no transaction of these databases open, and no lock of theirs held.
   *
   * @param beforeWriting gets the database the repair is about to write in, and refuses it with an exception. Called under the lock, with what is
   *                      missing by then, which can be something else than what the caller found
   *
   * @return false when this node cannot do it now
   */
  public static boolean repair(final CrossEdge edge, final Consumer<DatabaseInternal> beforeWriting) {
    if (COMMITS.getReadHoldCount() > 0 || edge.holder.getMode() != ComponentFile.MODE.READ_WRITE || edge.other.getMode() != ComponentFile.MODE.READ_WRITE)
      return false;
    if (served(edge.holder).isReplicated())
      // AS settleInterrupted DOES
      return served(edge.holder).getLeadershipTerm() >= 0 && repairLocked(edge, beforeWriting);
    return underReadLocks(new ArrayList<>(List.of(edge.holder, edge.other)), () -> repairLocked(edge, beforeWriting));
  }

  private static boolean repairLocked(final CrossEdge edge, final Consumer<DatabaseInternal> beforeWriting) {
    COMMITS.writeLock().lock();
    try {
      final BrokenSide broken = brokenSideOf(edge);
      if (broken != null)
        beforeWriting.accept(broken == BrokenSide.DESTINATION ? edge.holder : edge.other);
      if (broken == BrokenSide.DESTINATION)
        inTransaction(edge.holder, () -> {
          deleteEdge(edge.holder, edge.edge, destinationOf(edge));
          return null;
        });
      else if (broken != null)
        settleEdge(edge, true);
      return brokenSideOf(edge) == null;
    } finally {
      COMMITS.writeLock().unlock();
    }
  }

  private static RID destinationOf(final CrossEdge edge) {
    return linked(edge.holder, DatabaseLinks.linkEverTo(edge.holder, edge.other.getName()), edge.vertex);
  }

  private static RID pointerTo(final CrossEdge edge) {
    return linked(edge.other, DatabaseLinks.linkEverTo(edge.other, edge.holder.getName()), edge.edge);
  }

  private static void readNotes(final DatabaseInternal database, final DatabaseInternal other, final Map<RID, List<CrossEdge>> notes,
      final List<Noted> noted) {
    if (!database.getSchema().existsType(PENDING_TYPE))
      return;
    inTransaction(database, () -> {
      for (final Iterator<Record> it = database.iterateType(PENDING_TYPE, false); it.hasNext(); ) {
        final Document note = it.next().asDocument();
        if (!other.getName().equals(note.getString(DATABASE)))
          continue;
        final List<CrossEdge> edges = new ArrayList<>();
        notes.put(note.getIdentity(), edges);
        for (final String change : note.getString(CHANGES).split(" ")) {
          final boolean fromHolder = change.charAt(0) == '>';
          final String[] rids = change.substring(1).split(">");
          final CrossEdge edge = new CrossEdge(fromHolder ? database : other, fromHolder ? other : database, parse(rids[0]), parse(rids[1]), true);
          edges.add(edge);
          noted.add(new Noted(note.getLong(TIME), fromHolder, edge));
        }
      }
      return null;
    });
  }

  /** Deletes the notes of {@code database} whose edges are all settled. The others wait for the database they are about. */
  private static void deleteNotes(final DatabaseInternal database, final DatabaseInternal other, final Map<RID, List<CrossEdge>> edgesOfNotes,
      final Set<CrossEdge> unsettled) {
    final State state = stateOf(database);
    final List<RID> notes = new ArrayList<>(edgesOfNotes.size());
    int waiting = 0;
    for (final Map.Entry<RID, List<CrossEdge>> note : edgesOfNotes.entrySet())
      if (Collections.disjoint(unsettled, note.getValue()))
        notes.add(note.getKey());
      else if (state.waiting.add(note.getKey()))
        ++waiting;
    if (waiting > 0)
      LogManager.instance().log(LinkedCommit.class, Level.WARNING,
          "%d commit(s) over the linked databases '%s' and '%s' cannot be completed: '%s' has no link back, or not the vertices of their edges, as when "
              + "it is another copy of the database. They are completed when the right one is open. If this one is, run CHECK DATABASE FIX on '%s'", null,
          waiting, database.getName(), other.getName(), other.getName(), database.getName());
    if (notes.isEmpty())
      return;
    // FIRST: A FREED RID IS GIVEN TO ANOTHER NOTE, AND A DELETE THAT FAILS CAN BE COMMITTED ALL THE SAME
    state.done.removeAll(notes);
    notes.forEach(state.waiting::remove);
    inTransaction(database, () -> {
      for (final RID note : notes)
        deleteNote(database, note);
      return null;
    });
  }

  /** Runs in a transaction of its own, with the rights of the engine, again after a conflict. */
  private static <T> T inTransaction(final DatabaseInternal database, final Supplier<T> block) {
    return asEngine(database, () -> {
      for (int attempt = 1; ; ++attempt) {
        final TransactionContext tx = begin(database);
        try {
          final T result = block.get();
          served(database).commit();
          return result;
        } catch (final NeedRetryException e) {
          if (attempt == SETTLE_ATTEMPTS)
            throw e;
        } finally {
          if (tx.isActive())
            end(database, tx, true);
        }
      }
    });
  }

  /**
   * Whose rights the triggers have that the writes of the engine fire: anyone who can change a schema can define an SQL one.
   *
   * @param user  the user, null for the embedded use of the database, with none
   * @param known false when the engine completes the commit of someone it does not know: no trigger runs then
   */
  public record TriggerUser(SecurityDatabaseUser user, boolean known) {
    private static final TriggerUser UNKNOWN = new TriggerUser(null, false);
    private static final TriggerUser NONE    = new TriggerUser(null, true);
  }

  /** The user of the thread on {@code source}, as the one it is on {@code target}. */
  private static TriggerUser triggerUserOn(final DatabaseInternal source, final DatabaseInternal target) {
    final SecurityDatabaseUser user = DatabaseLinks.currentUser(source);
    if (user == null)
      return TriggerUser.NONE;
    final SecurityDatabaseUser there = source == target ? user : user.onDatabase(target);
    if (there == null)
      throw new SecurityException("User '" + user.getName() + "' is not allowed to access database '" + target.getName() + "'");
    return new TriggerUser(there, true);
  }

  private static <T> T asEngine(final DatabaseInternal database, final Supplier<T> block) {
    return asEngine(database, TriggerUser.UNKNOWN, block);
  }

  /** Runs without the user the thread has on {@code database}, whose rights were checked when the change was asked for. */
  private static <T> T asEngine(final DatabaseInternal database, final TriggerUser triggers, final Supplier<T> block) {
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null)
      context = DatabaseContext.INSTANCE.init(database);
    final SecurityDatabaseUser user = context.getCurrentUser();
    final TriggerUser previous = context.getTriggerUser();
    context.setCurrentUser(null);
    context.setTriggerUser(triggers);
    try {
      return block.get();
    } finally {
      context.setCurrentUser(user);
      context.setTriggerUser(previous);
    }
  }
}
