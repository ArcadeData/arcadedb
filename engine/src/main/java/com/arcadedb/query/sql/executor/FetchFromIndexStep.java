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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.EqualNumberKeys.SoughtNumbers;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IndexKeyCheck;
import com.arcadedb.index.IntegralKeyBound;
import com.arcadedb.index.IntegralKeyBound.RangeBound;
import com.arcadedb.index.RangeIndex;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.FullTextKeyCheck;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.BetweenCondition;
import com.arcadedb.query.sql.parser.BinaryCompareOperator;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.ContainsAllCondition;
import com.arcadedb.query.sql.parser.ContainsCondition;
import com.arcadedb.query.sql.parser.ContainsTextCondition;
import com.arcadedb.query.sql.parser.ContainsValueCondition;
import com.arcadedb.query.sql.parser.DateDayOperand;
import com.arcadedb.query.sql.parser.EqualsCompareOperator;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.GeOperator;
import com.arcadedb.query.sql.parser.GtOperator;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.InCondition;
import com.arcadedb.query.sql.parser.IsNotNullCondition;
import com.arcadedb.query.sql.parser.IsNullCondition;
import com.arcadedb.query.sql.parser.LeOperator;
import com.arcadedb.query.sql.parser.LtOperator;
import com.arcadedb.query.sql.parser.PCollection;
import com.arcadedb.query.sql.parser.ValueExpression;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.utility.CollectionUtils;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RidHashSet;

import java.util.*;
import java.util.function.Consumer;
import java.util.logging.Level;

/**
 * Created by luigidellaquila on 23/07/16.
 */
public class FetchFromIndexStep extends AbstractExecutionStep {
  private static final byte FLOATING_KEYS_UNKNOWN        = 0;
  private static final byte FLOATING_KEYS_WIDENABLE      = 1;
  private static final byte FLOATING_KEYS_NOT_APPLICABLE = 2;
  /** {@link #checkedKey} before any key was checked: no key, not even null. */
  private static final Object NOT_CHECKED                  = new Object();
  private static final GeOperator GE                       = new GeOperator();
  private static final GtOperator GT                       = new GtOperator();
  private static final LeOperator LE                       = new LeOperator();
  private static final LtOperator LT                       = new LtOperator();
  /** How a key slot reads its value, see {@link #keySlotKinds}. */
  private static final byte   SLOT_MULTI_VALUE             = 0;
  private static final byte   SLOT_SCALAR                  = 1;
  private static final byte   SLOT_FIRST_ITEM              = 2;
  /** A CONTAINS over items that can nest: a one-item operand is its item and also the nested list it spells (issue #11730). */
  private static final byte   SLOT_ITEM_OR_WHOLE           = 3;
  /** An IN: a multi-value slot whose sub-query rows are read like the scan reads them (issue #14743). */
  private static final byte   SLOT_IN                      = 4;
  /** {@link #scalarsAsSingletonLists} answer for a scalar no element of the declared type equals: the seek matches nothing. */
  private static final Object[] NO_KEY                     = new Object[0];

  protected final String                                         indexName;
  /**
   * Package-private so a test can observe that a restart released them instead of only dropping the references. A deque, as the
   * cursors are taken from the head: an {@code IN} list of m values opens m cursors, and to take each one from the head of an
   * ArrayList shifted all the others, m * m / 2 copies in total (issue #14564).
   */
  final           ArrayDeque<IndexCursor>                        nextCursors = new ArrayDeque<>();
  /**
   * The per-value cursors an {@code IN} condition opens ({@link #processInCondition()} hands each to
   * {@code customIterator} rather than to {@code nextCursors}). Held here only so {@link #releaseCursors()} can close
   * them: nothing else ever would, so an {@code IN} list left the same retired-file guard behind that {@code close()}
   * exists to release.
   */
  final           List<IndexCursor>                              customCursors = new ArrayList<>();
  private         long                                           entriesSequence;
  /** Whether the transaction held pages from before this step read its first entry, see {@link #readsOlderPins}. */
  private         boolean                                        olderPins;
  // Answered once per run of the step: asked for every row the step loads
  private         Boolean                                        pointLookup;
  protected       RangeIndex                                     index;
  protected       BooleanExpression                              condition;
  private       BinaryCondition additionalRangeCondition;
  private final boolean         orderAsc;
  /**
   * True for an {@code INDEX:} target: the rows of this step are the entries themselves and no step loads the records they
   * name, so the read grant is asked on every bucket the index holds entries of.
   */
  private final boolean         entriesAreRows;
  private       long            count       = 0;
  private         boolean                                        inited      = false;
  /**
   * Whether the index is unique, read once when the step starts: {@link GetValueFromIndexEntryStep} asks for every entry, and an
   * index dropped while it is read makes the answer an exception rather than a fact that cannot change (issue #9615).
   */
  private         boolean                                        indexUnique = false;
  /**
   * Set when a bound the key type of the index cannot hold widened a seek (issue #8970): the entries it returns are then checked
   * against the condition, as a scan evaluates it, before they are handed on. Only for an index whose keys are the property values
   * ({@link #canVerifyKeys}); the entries of any other are checked by {@link #seekBounds}.
   */
  private         boolean                                        verifyKeys  = false;
  /** Whether {@link #widenLossyFloatingBounds} can apply to this index, see {@link #FLOATING_KEYS_UNKNOWN}. */
  private         byte                                           floatingKeys = FLOATING_KEYS_UNKNOWN;
  /**
   * The records already handed on, only when a widened seek runs beside others: the seeks around two bounds close to each other overlap,
   * as does a widened seek and an exact one for the same value (a DOUBLE and a DECIMAL of an IN list), and an entry in both would be
   * answered twice (null for every other run: one seek, or exact seeks that share no key).
   */
  private         RidHashSet                                     widenedEntries;
  /**
   * The bounds to check the entries of a cursor against, for an index whose keys are not the property values ({@link #canVerifyKeys}):
   * only the cursors that read more keys than their bounds select are here (null for every run with none, issue #15882).
   */
  private         Map<IndexCursor, SeekBounds>                   seekBounds;
  /** The key looked up by each cursor whose entries can be of other numbers with the same text, see {@link #mayHoldSoughtNumbers}. */
  private         Map<IndexCursor, Object[]>                     soughtNumbers;
  /** The deadline of the statement, checked on the entries read and not handed on, and how many of them there were. */
  private         WorkGuard                                      rejectedGuard;
  private         int                                            rejectedEntries;
  /** The row {@link #keysSatisfyCondition} fills for each entry, one per run, and the property names it is filled with. */
  private         ResultInternal                                 keyRow;
  private         List<String>                                   keyPropertyNames;
  /** The last key {@link #isKeyOf} checked a record against, and that key in the index's own form (null: no key of the index). */
  private         Object                                         checkedKey = NOT_CHECKED;
  private         Object[]                                       checkedLookupKey;
  private         KeyMatcher                                     keyMatcher;
  /** What {@link #isStillInRange} asks for a full-text index, for the key of the last entry it checked. */
  private         FullTextKeyCheck                               fullTextCheck;
  /** The key the next run of the step starts from, see {@link #resumeFrom}: null for a run that reads the whole search. */
  private         Object[]                                       resumeKey;
  // The seeks of a search that makes several, whose lower bounds are the keys looked up when it is a point lookup (issue #16020)
  private         List<Object[][]>                               listedSeeks;
  /** Package-private for the same reason as {@link #nextCursors}. */
  IndexCursor                                                    cursor;
  private         MultiIterator<Map.Entry<Object, Identifiable>> customIterator;
  private         Pair<Object, Identifiable>                     nextEntry   = null;
  // Float so full-text BM25 scores below 1.0 are not truncated to 0 (which the `> 0` guard would then suppress). For
  // integer-scored indexes getFloatScore() returns the int value unchanged.
  private         float                                          nextEntryScore = 0f;
  /** The ranges the one this step reads was chosen among, null when there was no such choice (issue #16336). */
  private         RangeChoice                                    rangeChoice;

  public FetchFromIndexStep(final RangeIndex index, final BooleanExpression condition,
      final BinaryCondition additionalRangeCondition,
      final CommandContext context) {
    this(index, condition, additionalRangeCondition, true, context);
  }

  public FetchFromIndexStep(final RangeIndex index, final BooleanExpression condition,
      final BinaryCondition additionalRangeCondition, final boolean orderAsc,
      final CommandContext context) {
    this(index, condition, additionalRangeCondition, orderAsc, false, context);
  }

  private FetchFromIndexStep(final RangeIndex index, final BooleanExpression condition,
      final BinaryCondition additionalRangeCondition, final boolean orderAsc, final boolean entriesAreRows,
      final CommandContext context) {
    super(context);
    this.index = index;
    this.indexName = index.getName();
    this.condition = condition;
    this.additionalRangeCondition = additionalRangeCondition;
    this.orderAsc = orderAsc;
    this.entriesAreRows = entriesAreRows;
  }

  /** The step that reads the search {@code desc}, with the choice that led to it. */
  static FetchFromIndexStep of(final IndexSearchDescriptor desc, final boolean orderAsc, final CommandContext context) {
    final FetchFromIndexStep step = new FetchFromIndexStep(desc.index, desc.keyCondition, desc.additionalRangeCondition, orderAsc,
        context);
    step.rangeChoice = desc.rangeChoice;
    return step;
  }

  /** The step of an {@code INDEX:} target, whose rows are the entries of the index themselves. */
  static FetchFromIndexStep ofEntries(final RangeIndex index, final BooleanExpression condition, final CommandContext context) {
    return new FetchFromIndexStep(index, condition, null, true, true, context);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    // Pull previous steps first so that GlobalLetQueryStep (if present) can populate
    // context variables (e.g. subquery results) before init() evaluates the condition.
    pullPrevious(context, nRecords);

    try {
      if (!inited)
        init(context.getDatabase());
      else if (index != null)
        // A cursor kept open between two pulls asks for the grant again: init() asked it when the cursor was opened
        checkReadAccess((DatabaseInternal) context.getDatabase());
    } catch (final IllegalArgumentException e) {
      throw staleIndexOr(e);
    }

    // A blocking consumer (aggregation, ORDER BY, DISTINCT) with no WHERE to guard can otherwise drain
    // the whole index past arcadedb.command.timeout without anything ever checking it (issue #6465).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      int localCount = 0;

      @Override
      public boolean hasNext() {
        if (localCount >= nRecords)
          return false;

        if (nextEntry == null)
          fetchNextEntry();

        return nextEntry != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();

        guard.check();

        final long begin = context.isProfiling() ? System.nanoTime() : 0;
        try {
          final Object key = nextEntry.getFirst();
          final Identifiable value = nextEntry.getSecond();

          nextEntry = null;

          localCount++;
          final ResultInternal result = new ResultInternal();
          result.setProperty("key", key);
          result.setProperty("rid", value);
          if (nextEntryScore > 0f)
            result.setProperty("$score", nextEntryScore);
          context.setVariable("current", result);
          return result;
        } finally {
          if (context.isProfiling())
            cost += System.nanoTime() - begin;
        }
      }
    };
  }

  /**
   * The record of the next matching entry, without the result row {@link #syncPull} builds for it: what
   * {@link GetValueFromIndexEntryStep} reads when it goes through a whole range before loading anything, and where a
   * row per entry would cost more than the entry itself (issue #8333). Null once the search is exhausted. Not to be
   * mixed with {@link #syncPull} on the same execution.
   */
  Identifiable nextIdentifiable(final CommandContext context) {
    if (!inited) {
      // What syncPull() does before its first batch: the previous steps set the variables the condition may read
      pullPrevious(context, DEFAULT_FETCH_RECORDS_PER_PULL);
      try {
        init(context.getDatabase());
      } catch (final IllegalArgumentException e) {
        throw staleIndexOr(e);
      }
    }
    if (nextEntry == null)
      fetchNextEntry();
    if (nextEntry == null)
      return null;
    final Identifiable value = nextEntry.getSecond();
    nextEntry = null;
    return value;
  }

  /**
   * Looks the key of an entry this step returned up again, for {@link GetValueFromIndexEntryStep} to reconcile the entries
   * whose record it could not serve (#9369, #9902). Null when the key cannot be looked up as it is, in which case the caller
   * keeps those entries dropped. A cancelled statement or one past its deadline stops here, with the guard's exception (#9893):
   * that is not a key that could not be read.
   */
  List<RID> lookupKeyAgain(final Object key, final WorkGuard guard) {
    if (index == null)
      return null;
    final Object[] keys = key instanceof Object[] array ? array : new Object[] { key };
    guard.check();
    try {
      final List<RID> rids = new ArrayList<>();
      final boolean compareNumbers = soughtNumbers != null && !isKeyOfPlainSeek(keys);
      // A prefix of a composite key is a range of keys, which a get() of the prefix does not read
      final List<String> properties = index.getPropertyNames();
      final IndexCursor again = properties != null && keys.length < properties.size() ?
          index.range(true, keys, true, keys, true) :
          index.get(keys);
      try {
        while (again.hasNext()) {
          guard.checkPeriodically(rids.size());
          final RID rid = again.next().getIdentity();
          if (!compareNumbers || mayHoldNumbersOfAnySeek(rid))
            rids.add(rid);
        }
      } finally {
        again.close();
      }
      return rids;
    } catch (final TimeoutException | QueryTerminatedException e) {
      throw e;
    } catch (final RuntimeException e) {
      // The caller keeps the entries it has; say why a re-read was not possible rather than losing the cause
      LogManager.instance().log(this, Level.WARNING, "Cannot look the key %s of index '%s' up again", e, key, indexName);
      return null;
    }
  }

  /**
   * Whether the record, as it reads now, is indexed under the key of an entry this step returned (#9902): what makes a row
   * loaded after a commit overlapped the lookup safe to serve, at the cost of the record alone. The commit may have deleted the
   * record the entry named, moved it to another key, or given its slot to another record; a record that still holds the key is
   * a row of the key whatever happened. The keys are compared as the index compares them: both sides are taken to the index's
   * own key form, narrowed to the declared types and folded where the index folds, and a lookup of a prefix of a composite key
   * matches on that prefix. False when the record holds another key or the comparison cannot be made, which only sends the entry
   * to be settled by reading the key again.
   */
  boolean isKeyOf(final Document record, final Object key) {
    if (!(index instanceof IndexInternal internal))
      return false;
    // The entries of one key carry the same key instance, so the identity test settles nearly every row: a key is converted once
    if (key != checkedKey && !sameKey(key, checkedKey)) {
      try {
        checkedLookupKey = internal.convertLookupKeys(key instanceof Object[] array ? array : new Object[] { key });
      } catch (final IllegalArgumentException e) {
        // no key of this index: its entries are settled by reading the key again, which this tells apart from a lost record
        LogManager.instance().log(this, Level.FINE, "Key %s cannot be read as a key of index '%s'", e, key, indexName);
        checkedLookupKey = null;
      }
      checkedKey = key;
    }
    if (checkedLookupKey == null)
      return false;

    if (keyMatcher == null)
      keyMatcher = new KeyMatcher();
    keyMatcher.start(internal, checkedLookupKey);
    ((DatabaseInternal) context.getDatabase()).getIndexer().forEachIndexKey(index, record, keyMatcher);
    return keyMatcher.found;
  }

  /**
   * {@link #isKeyOf} for a row that is dropped, not looked for again, when the answer is no (issue #15998): true as well when the key
   * cannot be checked on the record, see {@link IndexKeyCheck}.
   */
  boolean mayBeKeyOf(final Document record, final Object key) {
    // only the search of a property index hands out keys made of the values of the properties, see canVerifyKeys()
    return !(condition instanceof AndBlock) || IndexKeyCheck.mayBeIndexedUnder((DatabaseInternal) context.getDatabase(), index, record,
        key instanceof Object[] array ? array : new Object[] { key });
  }

  /**
   * Whether an ordered read of this step can be resumed after the key of an entry it returned (issue #16020): the entries come in the
   * order of keys that can be checked on the records. Not a lookup of whole keys: its entries of one key have no order among them, and
   * what a commit took from a key is looked for before the next one is served (#9902). Nor a range on an index whose keys are not the
   * property values, whose records are not checked against the range either ({@link #canVerifyKeys}).
   */
  boolean canResumeAfter(final Object entryKey) {
    if (!(entryKey instanceof Object[] key))
      return false;
    if (condition == null)
      return true;
    return isPointLookup() ? condition instanceof AndBlock and && key.length > and.getSubBlocks().size() : canVerifyKeys();
  }

  /** Whether the record is indexed under the whole key of an entry, true as well when that cannot be checked ({@link IndexKeyCheck}). */
  boolean mayHoldEntryKey(final Document record, final Object[] entryKey) {
    return isKeyOf(record, entryKey) || IndexKeyCheck.mayBeIndexedUnder((DatabaseInternal) context.getDatabase(), index, record,
        entryKey);
  }

  /** Whether a record that does not hold the key of an entry is still one this search finds, under another key (issue #16020). */
  boolean isFoundBySearch(final Document record, final Object[] entryKey) {
    if (condition == null)
      return true;
    if (!isPointLookup())
      return new SeekCheck(condition, additionalRangeCondition).matches(record, context);
    if (mayHoldEntryKey(record, (Object[]) lookupKeyOf(entryKey)))
      return true;
    // a commit can move a record from one key of an IN to another one
    if (listedSeeks != null)
      for (final Object[][] seek : listedSeeks)
        if (seek[0] != null && mayHoldEntryKey(record, seek[0]))
          return true;
    return false;
  }

  /**
   * Restarts the step ({@link #reset}) to read only what the search holds from {@code entryKey} on, in the direction of the scan and
   * the entries of that key included (issue #16020). Null reads the whole search again.
   */
  void resumeFrom(final Object[] entryKey) {
    reset();
    resumeKey = entryKey;
  }

  /**
   * Cuts the bounds of one seek, given in the direction of the scan, for a run resumed from {@link #resumeKey}: the seeks come in the
   * order of the keys, so those that end before it were read whole, the one that holds it starts there, the ones after it are untouched.
   *
   * @return negative when the seek is behind the key, 0 when it starts from the key, positive when it is ahead of it
   */
  private int placeOfSeek(final Object[] start, final boolean startIncluded, final Object[] end) {
    if (end != null && compareWithResumeKey(end) < 0)
      return -1;
    if (start == null)
      return 0;
    final int place = compareWithResumeKey(start);
    return place < 0 || place == 0 && startIncluded ? 0 : 1;
  }

  /** The place of a bound, or of the leading columns it holds, in the direction of the scan: negative before the key resumed from. */
  private int compareWithResumeKey(final Object[] bound) {
    final IndexInternal internal = (IndexInternal) index;
    final int cmp = LSMTreeIndexAbstract.compareKeys(((DatabaseInternal) context.getDatabase()).getSerializer().getComparator(),
        internal.getBinaryKeyTypes(), internal.convertLookupKeys(bound), internal.convertLookupKeys(resumeKey));
    return orderAsc ? cmp : -cmp;
  }

  /**
   * Whether a record a range entry names, loaded after a commit overlapped the scan, still belongs to the range (issue #11790):
   * it is still indexed under the entry's key, or, where the index keys are the plain property values ({@link #canVerifyKeys}),
   * it still satisfies the condition of the seek. A record a commit moved out of the range is not a row of the statement; one it
   * moved to another key of the range stays a row. Where the keys cannot be checked on the record (a case-insensitive or a
   * by-item index) the record is served as loaded, as before.
   * <p>
   * The key of a full-text entry is the text searched for, and the condition evaluated on a record is not the search of the index:
   * the record is held to the postings the index writes for it (issue #16049).
   */
  boolean isStillInRange(final Document record, final Object entryKey) {
    if (condition instanceof AndBlock && index.getType() == Schema.INDEX_TYPE.FULL_TEXT && entryKey instanceof Object[] searched) {
      if (fullTextCheck == null || !fullTextCheck.isLookupOf(searched))
        fullTextCheck = new FullTextKeyCheck((DatabaseInternal) context.getDatabase(), index, searched);
      return fullTextCheck.matches(record);
    }
    if (isKeyOf(record, entryKey) || !canVerifyKeys() || mayBeKeyOf(record, entryKey))
      return true;
    return new SeekCheck(condition, additionalRangeCondition).matches(record, context);
  }

  /**
   * The check of {@link #isStillInRange} without an entry key, for the records of a range loaded in physical order (issue #11790):
   * the entries are read before any record, and only their RIDs are kept. A copy of the condition of the seek, which a worker of a
   * parallel load evaluates through its own context; null where the keys cannot be checked on the record, whose records are served
   * as loaded.
   */
  SeekCheck seekCheck() {
    return canVerifyKeys() ? new SeekCheck(condition, additionalRangeCondition).copy() : null;
  }

  /** The condition of a seek, evaluated on a record. */
  record SeekCheck(BooleanExpression condition, BinaryCondition additionalRangeCondition) {
    boolean matches(final Document record, final CommandContext context) {
      if (satisfiedBy(record, context))
        return true;
      // a record that answers other values than the ones it is indexed under belongs to the range by those
      final Document indexed = ((DatabaseInternal) context.getDatabase()).getIndexer().getIndexedStateIfDifferent(record);
      return indexed != null && satisfiedBy(indexed, context);
    }

    private boolean satisfiedBy(final Document record, final CommandContext context) {
      if (!Boolean.TRUE.equals(condition.evaluate(record, context)))
        return false;
      return additionalRangeCondition == null || Boolean.TRUE.equals(additionalRangeCondition.evaluate(record, context));
    }

    SeekCheck copy() {
      return new SeekCheck(condition.copy(), additionalRangeCondition != null ? additionalRangeCondition.copy() : null);
    }
  }

  /**
   * The key of the lookup an entry of a point lookup was found by (#9902). A lookup of a prefix of a composite key reads a range
   * whose entries each carry their whole key ({@code a = 'p'} on {@code (a, b)} returns {@code [p, 0]}, {@code [p, 1]}, ...), so
   * the entry key is cut to the slots the lookup fills: what the entries of one lookup share, and what reads them all again.
   * The same instance when nothing is cut.
   */
  Object lookupKeyOf(final Object entryKey) {
    if (condition instanceof AndBlock and && entryKey instanceof Object[] keys && keys.length > and.getSubBlocks().size())
      return Arrays.copyOf(keys, and.getSubBlocks().size());
    return entryKey;
  }

  /** Whether an entry belongs to the lookup of a key {@link #lookupKeyOf} returned, without cutting the entry key. */
  static boolean isEntryOf(final Object entryKey, final Object lookupKey) {
    if (lookupKey instanceof Object[] lookup && entryKey instanceof Object[] entry && entry.length > lookup.length) {
      for (int i = 0; i < lookup.length; i++)
        if (!Objects.equals(entry[i], lookup[i]))
          return false;
      return true;
    }
    return sameKey(entryKey, lookupKey);
  }

  /** Whether two entry keys are the same key: a composite one is an array, compared element by element. */
  static boolean sameKey(final Object a, final Object b) {
    if (a instanceof Object[] left && b instanceof Object[] right)
      return Arrays.equals(left, right);
    return Objects.equals(a, b);
  }

  /**
   * Tells whether one of the keys a record is indexed under matches a lookup key, see {@link #isKeyOf}. One per step, reused for
   * every row checked: the check runs for every row a large key serves after a commit overlapped it.
   */
  private static final class KeyMatcher implements Consumer<Object[]> {
    private IndexInternal index;
    private Object[]      lookup;
    private boolean       found;

    private void start(final IndexInternal index, final Object[] lookup) {
      this.index = index;
      this.lookup = lookup;
      this.found = false;
    }

    @Override
    public void accept(final Object[] recordKeys) {
      if (found || recordKeys.length < lookup.length)
        return;
      final Object[] converted;
      try {
        converted = index.convertWrittenKeys(recordKeys);
      } catch (final IllegalArgumentException e) {
        // a value of the record the key type cannot read is not indexed under any key, so it matches none
        LogManager.instance().log(this, Level.FINE, "Indexed values %s cannot be read as a key of the index", e, Arrays.toString(recordKeys));
        return;
      }
      for (int i = 0; i < lookup.length; i++)
        if (!BinaryComparator.equals(lookup[i], converted[i]))
          return;
      found = true;
    }
  }

  /**
   * True when every entry comes from a lookup of a key made when the step starts - an equality or an {@code IN} - rather than
   * from a scan that reads the index as it goes.
   */
  boolean isPointLookup() {
    if (pointLookup == null)
      pointLookup = computeIsPointLookup();
    return pointLookup;
  }

  private boolean computeIsPointLookup() {
    if (condition instanceof InCondition)
      return true;
    if (!(condition instanceof AndBlock and) || and.getSubBlocks().isEmpty())
      return false;
    for (final BooleanExpression exp : and.getSubBlocks())
      if (!(exp instanceof InCondition) && !(exp instanceof BinaryCondition binary && binary.getOperator() instanceof EqualsCompareOperator))
        return false;
    return additionalRangeCondition == null;
  }

  List<Integer> indexFileIds() {
    // `index` is null between a reset() and the next init(); a dropped index has no file left to name
    Index current = index;
    if (current == null)
      try {
        current = context.getDatabase().getSchema().getIndexByName(indexName);
      } catch (final SchemaException e) {
        return List.of();
      }
    return current instanceof IndexInternal internal ? internal.getFileIds() : List.of();
  }

  boolean isIndexUnique() {
    return indexUnique;
  }

  /**
   * The file of an index dropped under a lookup or an open cursor is gone for the page manager: "File with id n was not found",
   * an {@link IllegalArgumentException}. When the index is dropped that is what it means, and it is reported as the
   * {@link IndexException} that makes the statement be planned again (issue #9331); otherwise the exception is the caller's own.
   * <p>
   * "Dropped" includes a drop still under way (issue #9615): {@code TypeIndex.drop()} deletes the files of the sub-indexes
   * first and invalidates the index last, so the files are gone during the whole window in which the index still answers as
   * valid. {@link TypeIndex#isStaleRead} is the one place that knows both.
   */
  private RuntimeException staleIndexOr(final IllegalArgumentException e) {
    if (TypeIndex.isStaleRead(index, e))
      return new StaleIndexException("Index '" + indexName + "' was dropped or rebuilt while it was being read", e);
    return e;
  }

  private void fetchNextEntry() {
    nextEntry = null;
    // Defensive loop guard: each iteration either returns, drops one element from
    // nextCursors, or toggles `cursor` between null and the next pending entry.
    // The bound is therefore proportional to the initial nextCursors size; a small
    // generous multiplier protects against any future cursor implementation that
    // misbehaves without depending on the underlying LSM/MultiIndex guards.
    int safetyCounter = 0;
    final int safetyLimit = (nextCursors.size() + 2) * 4;
    while (true) {
      if (++safetyCounter > safetyLimit)
        throw new IllegalStateException(
            "Detected infinite loop while fetching from index '" + indexName + "' (iterations=" + safetyCounter
                + "). The index may be corrupted, please rebuild it.");

      if (cursor == null) {
        if (nextCursors.isEmpty()) {
          if (nextEntry == null && customIterator != null && customIterator.hasNext()) {
            final Map.Entry<Object, Identifiable> entry = customIterator.next();
            nextEntry = new Pair<>(entry.getKey(), entry.getValue().getIdentity());
            nextEntryScore = 0;
          }

          if (nextEntry == null) {
            // The entries of an index dropped or rebuilt while the cursors were open run out early, with no error of their own: an
            // answer that looks complete and is not (issue #9331). Raised so the statement is planned again, see SelectStatement.
            // A drop landing after the last row but before this read raises it for an answer that was complete: the window is a
            // few instructions wide, and a statement planned again answers the same rows. Before any entry, a drop that has
            // only started counts too (issue #9615): it may already have taken the sub-indexes away, and an empty answer is the
            // one a statement planned again can still replace at no cost to the caller
            if (index instanceof TypeIndex typeIndex && (typeIndex.isDropped() || (count == 0 && typeIndex.isDropping())))
              throw new StaleIndexException("Index '" + indexName + "' was dropped or rebuilt while it was being read");
            updateIndexStats();
          } else
            count++;

          return;
        }
        cursor = nextCursors.removeFirst();
      }
      try {
        final SeekBounds bounds = seekBounds != null ? seekBounds.get(cursor) : null;
        final Object[] sought = soughtNumbers != null ? soughtNumbers.get(cursor) : null;
        while (cursor.hasNext()) {
          final Object value = cursor.next();
          final Object[] keys = cursor.getKeys();
          if ((verifyKeys && !keysSatisfyCondition(keys, sought)) || (bounds != null && !bounds.select(keys))
              || (sought != null && !mayHoldSoughtNumbers(sought, value))) {
            // no row of the step to check the deadline on: a seek can read any number of entries that are no match
            if (rejectedGuard == null)
              rejectedGuard = WorkGuard.forCommandDeadline(context);
            rejectedGuard.checkPeriodically(++rejectedEntries);
            continue;
          }
          if (widenedEntries != null && value instanceof Identifiable entry && !widenedEntries.add(entry.getIdentity()))
            continue;
          nextEntry = new Pair(keys, value);
          nextEntryScore = cursor.getFloatScore();
          count++;
          return;
        }
      } catch (final IllegalArgumentException e) {
        throw staleIndexOr(e);
      }

      cursor = null;
    }
  }

  @Override
  public void close() {
    releaseCursors();
    super.close();
  }

  /**
   * Releases the index cursors even when the scan did not run to exhaustion (e.g. a LIMIT was reached, the result set
   * was closed early, or the step is being restarted): compacted-series cursors register with their file so a full
   * compaction defers dropping it, and an unclosed cursor would keep the retired file alive until the next database
   * restart.
   */
  void releaseCursors() {
    if (cursor != null) {
      cursor.close();
      cursor = null;
    }
    for (final IndexCursor c : nextCursors)
      c.close();
    nextCursors.clear();
    for (final IndexCursor c : customCursors)
      c.close();
    customCursors.clear();
  }

  private void updateIndexStats() {
    //stats
    final QueryStats stats = QueryStats.get(context.getDatabase());
    if (!stats.isRecording() || index == null) {
      return;//this could happen, if not inited yet
    }
    final String indexName = index.getName();
    boolean range = false;
    int size = 0;

    if (condition instanceof BinaryCondition) {
      size = 1;
    } else if (condition instanceof BetweenCondition) {
      size = 1;
      range = true;
    } else if (condition instanceof AndBlock block) {
      final AndBlock andBlock = block;
      size = andBlock.getSubBlocks().size();
      final BooleanExpression lastOp = andBlock.getSubBlocks().get(andBlock.getSubBlocks().size() - 1);
      if (lastOp instanceof BinaryCondition binaryCondition) {
        final BinaryCompareOperator op = binaryCondition.getOperator();
        range = op.isRangeOperator();
      } else if (lastOp instanceof BetweenCondition) {
        range = true;
      }
    } else if (condition instanceof InCondition) {
      size = 1;
    }
    stats.pushIndexStats(indexName, size, range, additionalRangeCondition != null, count);
  }

  private synchronized void init(final Database db) {
    if (inited) {
      return;
    }
    inited = true;
    // Sampled before the first entry is read, so no commit that published after it can have been seen (#9369)
    entriesSequence = ((DatabaseInternal) db).getPageManager().getPublicationSequence();
    final TransactionContext tx = ((DatabaseInternal) db).getTransactionIfExists();
    olderPins = tx != null && tx.isRepeatableRead() && tx.holdsPages();
    init(condition, db);
  }

  /**
   * The page manager's publication sequence before this step read its first index entry: a commit that published after it
   * may have changed the records the entries name. See {@code PageManager.getPublicationSequence()}.
   */
  long entriesSequence() {
    return entriesSequence;
  }

  /**
   * Whether the entries and the records they name can be of two committed states although no commit was published since
   * {@link #entriesSequence()} (issue #15998): a REPEATABLE_READ transaction that held pages when this step started may read an entry from
   * an index page it pinned long before and the record from a page it reads now, or the other way round.
   */
  boolean readsOlderPins() {
    return olderPins;
  }

  /**
   * Resolves the index again by name after a reset(): a point lookup that overlapped a commit restarts (issue #9369), and a concurrent
   * DROP INDEX may have taken the index away by then. That is the IndexException the statement is planned again on (issue #9331), not the
   * SchemaException of a name that was never there.
   */
  private void resolveIndex(final Database db) {
    if (index == null)
      try {
        index = (RangeIndex) db.getSchema().getIndexByName(indexName);
      } catch (final SchemaException e) {
        throw new StaleIndexException("Index '" + indexName + "' was dropped while it was being read", e);
      }
  }

  private void init(final BooleanExpression condition, final Database db) {
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    resolveIndex(db);
    // Planned before the index was dropped and created again by another session (issue #14689): planned again, the records are read
    if (index instanceof TypeIndex typeIndex && typeIndex.isHiddenFromTransaction())
      throw new StaleIndexException("Index '" + indexName + "' was created after this transaction wrote to its type");
    // This cursor answers straight from the index, without loading each record through its bucket, so apply the
    // same per-type read check a normal record load would go through.
    checkReadAccess((DatabaseInternal) db);
    indexUnique = index.isUnique();
    try {
      if (condition == null || isNotNullKey(condition)) {
        processFlatIteration();
      } else if (condition instanceof BinaryCondition) {
        processBinaryCondition();
      } else if (condition instanceof BetweenCondition) {
        processBetweenCondition();
      } else if (condition instanceof AndBlock) {
        processAndBlock();
      } else if (condition instanceof InCondition) {
        processInCondition();
      } else if (condition instanceof IsNullCondition) {
        processIsNullCondition();
      } else {
        //TODO process containsAny
        throw new CommandSemanticException("search for index for " + condition + " is not supported yet");
      }
    } finally {
      if (context.isProfiling()) {
        cost += System.nanoTime() - begin;
      }
    }
  }

  private void checkReadAccess(final DatabaseInternal database) {
    if (entriesAreRows)
      SecurityHelper.checkAccessOnIndexEntries(database, index, SecurityDatabaseUser.ACCESS.READ_RECORD);
    else
      SecurityHelper.checkAccessOnIndex(database, index, SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  private void processInCondition() {
    final InCondition inCondition = (InCondition) condition;

    final Expression left = inCondition.getLeft();
    if (!"key".equalsIgnoreCase(left.toString())) {
      throw new CommandSemanticException("search for index for " + condition + " is not supported yet");
    }
    final Object rightValue = inCondition.evaluateRight((Result) null, context);
    final EqualsCompareOperator equals = new EqualsCompareOperator();
    if (MultiValue.isMultiValue(rightValue)) {
      customIterator = new MultiIterator<>();
      // A sub-query row is read as the type-target path reads it (issue #14743). The items of a list row are keys of their own on
      // a single-property index only: on a composite index a list is the key, one item per indexed property
      final boolean expandItems = index.getPropertyNames().size() == 1;
      final Consumer<Object> lookUp = key -> addInCursor(equals, key);
      for (final Object item : MultiValue.getMultiValueIterable(rightValue))
        forEachInKey(item, expandItems, lookUp);
      customIterator.reset();
    } else {
      cursor = createCursor(equals, unwrapSubQueryResult(rightValue), context);
    }
    fetchNextEntry();
  }

  private void addInCursor(final EqualsCompareOperator equals, final Object key) {
    final IndexCursor localCursor = createCursor(equals, key, context);
    if (localCursor == null)
      // This IN-list item has no defined ordering against the index's declared key type (e.g. a non-numeric
      // String item against a numeric column): it matches no indexed row, consistent with the other operators
      // (#5900). Skip it rather than adding a cursor-less sub-iterator that NPEs on the first hasNext()/close().
      return;
    customCursors.add(localCursor);

    customIterator.addIterator(new Iterator<Map.Entry>() {
      @Override
      public boolean hasNext() {
        return localCursor.hasNext();
      }

      @Override
      public Map.Entry next() {
        if (!localCursor.hasNext()) {
          throw new NoSuchElementException();
        }
        final Identifiable value = localCursor.next();
        return new Map.Entry() {

          @Override
          public Object getKey() {
            return key;
          }

          @Override
          public Object getValue() {
            return value;
          }

          @Override
          public Object setValue(final Object value) {
            return null;
          }
        };
      }
    });
  }

  /**
   * it's not key = [...] but a real condition on field names, already ordered (field names will be ignored)
   */
  private void processAndBlock() {
    if (processFullTextBlock())
      return;

    openSeeks(buildSeeks());
  }

  /**
   * Estimates the entries this step reads with the parameters bound, without reading them (issue #16336): the seeks are the ones it
   * would open, so a bound the index cannot hold is mapped as the read maps it. Asked of a step made for it, which is never pulled.
   *
   * @return -1 when the index cannot tell
   */
  long estimateEntries() {
    if (!(condition instanceof AndBlock) || isNotNullKey(condition) || !index.supportsOrderedIterations())
      return -1;
    long total = 0;
    for (final Object[][] seek : buildSeeks()) {
      final boolean pastNulls = startsPastNulls(seek[0], seek[1]);
      final long entries = index.estimateRange(pastNulls ? pastNullsOf(seek[0]) : seek[0], !pastNulls && (Boolean) seek[2][0], seek[1],
          (Boolean) seek[2][1]);
      if (entries < 0)
        return -1;
      total += entries;
    }
    return total;
  }

  /** The key ranges the condition selects, in the order of the index: { from, to, { from included, to included }, bounds to check }. */
  private List<Object[][]> buildSeeks() {
    final PCollection fromKey = indexKeyFrom((AndBlock) condition, additionalRangeCondition);
    final PCollection toKey = indexKeyTo((AndBlock) condition, additionalRangeCondition);
    final boolean fromKeyIncluded = indexKeyFromIncluded((AndBlock) condition, additionalRangeCondition);
    final boolean toKeyIncluded = indexKeyToIncluded((AndBlock) condition, additionalRangeCondition);
    final byte[] fromSlotKinds = keySlotKinds((AndBlock) condition, additionalRangeCondition, true);
    final byte[] toSlotKinds = keySlotKinds((AndBlock) condition, additionalRangeCondition, false);
    return buildSeeks(fromKey, fromKeyIncluded, toKey, toKeyIncluded, fromSlotKinds, toSlotKinds);
  }

  /**
   * How each key slot reads its value. A slot filled by a comparison ({@code =}, {@code <}, {@code >}, ...) is one key: a
   * comparison against a list matches nothing on a scan, so the index must not answer it with the rows of every element (#9370).
   * So is a {@code BETWEEN} bound, and a {@code CONTAINSVALUE} slot, whose list operand is one value the map must hold (#10757).
   * A {@code CONTAINSALL} slot is the first item searched for: every row it matches holds that item, the planner keeps the
   * condition as a filter, and the union of every item's rows would only read more of them. A {@code CONTAINS} slot is its one item
   * too: a longer list is one element to find, never a list of keys (#10757). The multi-value operators ({@code IN},
   * {@code CONTAINSANY}, ...) expand a list into one lookup per element.
   */
  private static byte[] keySlotKinds(final AndBlock keyCondition, final BinaryCondition additional, final boolean from) {
    final List<BooleanExpression> subBlocks = keyCondition.getSubBlocks();
    final byte[] slots = new byte[subBlocks.size()];
    int count = 0;
    for (final BooleanExpression exp : subBlocks)
      if ((from ? exp.resolveKeyFrom(additional) : exp.resolveKeyTo(additional)) != null)
        slots[count++] = keySlotKind(exp);
    return slots;
  }

  private static byte keySlotKind(final BooleanExpression exp) {
    if (exp instanceof BinaryCondition || exp instanceof BetweenCondition || exp instanceof ContainsValueCondition)
      return SLOT_SCALAR;
    if (exp instanceof ContainsCondition contains && contains.lookUpWholeOperand)
      return SLOT_ITEM_OR_WHOLE;
    if (exp instanceof ContainsAllCondition || exp instanceof ContainsCondition)
      return SLOT_FIRST_ITEM;
    if (exp instanceof InCondition)
      return SLOT_IN;
    return SLOT_MULTI_VALUE;
  }

  /**
   * Builds the POSITIONAL key a full-text index expects and opens the lookup with it: {@code keys[i]} is the text to find in
   * the i-th indexed property, {@code null} leaving that property unconstrained. Field names matter here, unlike everywhere
   * else on this step - a full-text index key is one query string per property rather than a composite ordered key, so a
   * condition on the second property alone is a perfectly good key and must not be shifted into the first slot.
   * <p>
   * Answers false, leaving the generic path to run, whenever the block is not exactly that: another index type, a range
   * condition alongside, anything but {@code CONTAINSTEXT}, a property this index does not cover, or a multi-value key. A
   * single-property index takes this path too and produces the same one-element key it always did (issue #6414, item 2).
   * <p>
   * A property's slot can be filled more than once - two (or more) {@code CONTAINSTEXT} conditions on the same property,
   * which the planner now claims all of, or one document property indexed twice under different modifiers
   * ({@code (m by key, m by value)}). Rather than keeping one value, the slot then holds a {@code List} of them, and
   * {@link com.arcadedb.index.fulltext.LSMTreeFullTextIndex#splitPositionalKey(java.util.List, Object[])} expands each
   * list slot into one lookup per element, which {@link com.arcadedb.index.fulltext.LSMTreeFullTextIndex#get(Object[],
   * int)} intersects exactly as it already intersects one lookup per property (issue #6427).
   * <p>
   * A condition whose right side evaluates to {@code null} makes the whole block match NOTHING rather than leaving its
   * property unconstrained. The two readings share one slot - a {@code null} slot is exactly how the key says "this property
   * is not constrained" - so folding a null-valued condition into it would silently drop the condition instead of failing
   * it. That is what {@link ContainsTextCondition#evaluate} does off the index (a {@code null} value is never a match),
   * what a single-property index already did (an empty query text finds no term), and now what a multi-property one
   * does too.
   * <p>
   * The position-resolution loop below matches a condition's field name to an index property by its BASE name only, so
   * two index properties that share one base name but differ in modifier ({@code m by key} and {@code m by value})
   * are indistinguishable to it - a condition on {@code m} always resolves to whichever of the two comes FIRST in
   * {@code properties}. This was already true for a single such condition before issue #6427 (it silently searched only
   * the first modifier's tokens, never the second); what changes here is that a SECOND {@code m} condition, which used
   * to make the whole block bail to the generic path, now lands in the same slot as the first and is intersected
   * against it. Both conditions therefore query the same one modifier property - the other is never consulted - rather
   * than one condition per modifier. Resolving that would need the position lookup to track which specific index
   * property the planner associated each claimed condition with, rather than re-deriving it from the field name alone;
   * that is a distinct, narrower problem than #6427, whose fix is deliberately confined to the same-property,
   * same-modifier case the issue describes.
   */
  private boolean processFullTextBlock() {
    if (index.getType() != Schema.INDEX_TYPE.FULL_TEXT || additionalRangeCondition != null)
      return false;

    final List<String> properties = index.getPropertyNames();
    if (properties == null || properties.isEmpty())
      return false;

    final List<BooleanExpression> subBlocks = ((AndBlock) condition).getSubBlocks();
    if (subBlocks.isEmpty())
      return false;

    final Object[] keys = new Object[properties.size()];
    for (final BooleanExpression exp : subBlocks) {
      if (!(exp instanceof ContainsTextCondition textCondition))
        return false;

      final String fieldName = textCondition.getLeft().getDefaultAlias().getStringValue();
      int position = -1;
      for (int i = 0; i < properties.size(); i++)
        if (Index.basePropertyName(properties.get(i)).equals(fieldName)) {
          position = i;
          break;
        }

      if (position < 0)
        return false;

      final Object value = textCondition.getRight().execute((Result) null, context);
      if (value == null) {
        // Unsatisfiable, not unconstrained: no cursor at all, which fetchNextEntry() reads as an exhausted scan.
        cursor = null;
        fetchNextEntry();
        return true;
      }
      if (!(value instanceof Identifiable) && MultiValue.isMultiValue(value))
        return false;

      final Object existing = keys[position];
      if (existing == null) {
        keys[position] = value;
      } else if (existing instanceof List<?> existingList) {
        // Safe: the only producer of this list is the `else` branch below, freshly allocated as List<Object>. The
        // suppression is scoped to this one cast rather than the whole method.
        @SuppressWarnings("unchecked")
        final List<Object> objectList = (List<Object>) existingList;
        objectList.add(value);
      } else {
        final List<Object> values = new ArrayList<>(2);
        values.add(existing);
        values.add(value);
        keys[position] = values;
      }
    }

    // The lookup reads the postings of every word before it answers its first entry, so the check per emitted row of the step is
    // too late: the deadline of the statement is checked inside the read
    cursor = index instanceof final TypeIndex typeIndex ?
        typeIndex.get(keys, -1, WorkGuard.forCommandDeadline(context)) :
        index.get(keys);
    fetchNextEntry();
    return true;
  }

  private void processIsNullCondition() {
    final int keyCount = index.getPropertyNames().size();
    final Object[] nullKeys = new Object[keyCount];
    cursor = index.get(nullKeys);
    fetchNextEntry();
  }

  /**
   * The key the planner builds for {@code property IS NOT NULL} on an index that holds no null key (issue #12285): every entry of
   * the index is a record whose property is not null, so it is answered by iterating the whole index.
   */
  private static boolean isNotNullKey(final BooleanExpression condition) {
    return condition instanceof AndBlock and && and.getSubBlocks().size() == 1
        && and.getSubBlocks().getFirst() instanceof IsNotNullCondition;
  }

  /**
   * A flat scan needs NO separate pass over the NULL-keyed entries, under any {@code NULL_STRATEGY}: with
   * {@code INDEX} they are already in the B-tree and the cursor returns them at their sorted position (first
   * ascending, last descending); with {@code SKIP} they were never indexed; with {@code ERROR} they could not be
   * inserted. A second iterator over {@code index.get(new Object[keyCount])} would therefore either duplicate rows
   * or return nothing - which is why the {@code fetchNullKeys()} that built one was never called and has been
   * removed (#5662).
   */
  private void processFlatIteration() {
    cursor = resumeKey == null ? index.iterator(isOrderAsc()) : index.iterator(isOrderAsc(), resumeKey, true);

    if (cursor != null) {
      fetchNextEntry();
    }
  }

  private List<Object[][]> buildSeeks(final PCollection fromKey, final boolean fromKeyIncluded, final PCollection toKey,
      final boolean toKeyIncluded, final byte[] fromScalarSlots, final byte[] toScalarSlots) {
    final List<PCollection> secondValueCombinations = cartesianProduct(fromKey, fromScalarSlots);
    final List<PCollection> thirdValueCombinations = cartesianProduct(toKey, toScalarSlots);

    final boolean[] fromNullRejectingSlots = nullRejectingSlotMask(true);
    final boolean[] toNullRejectingSlots = nullRejectingSlotMask(false);
    final byte[] listKeyTypes = listKeyTypes();
    final Type[] listElementTypes = listKeyTypes != null ? listElementTypes(listKeyTypes) : null;
    final List<Object[][]> seeks = new ArrayList<>(secondValueCombinations.size());
    final boolean keysAreValues = canVerifyKeys();
    int widenedSeeks = 0;
    for (int i = 0; i < secondValueCombinations.size(); i++) {

      Object secondValue = secondValueCombinations.get(i).execute((Result) null, context);
      Object thirdValue = thirdValueCombinations.get(i).execute((Result) null, context);

      secondValue = convertToIndexDefinitionTypes(secondValue);
      thirdValue = convertToIndexDefinitionTypes(thirdValue);

      Object[] convertedFrom = dateTimesAsEpochMillis(convertToObjectArray(secondValue));
      if (convertedFrom.length == 0)
        convertedFrom = null;
      Object[] convertedTo = dateTimesAsEpochMillis(convertToObjectArray(thirdValue));
      if (convertedTo.length == 0)
        convertedTo = null;

      if (listKeyTypes != null) {
        convertedFrom = scalarsAsSingletonLists(convertedFrom, listKeyTypes, listElementTypes);
        convertedTo = scalarsAsSingletonLists(convertedTo, listKeyTypes, listElementTypes);
        if (convertedFrom == NO_KEY || convertedTo == NO_KEY)
          continue;
      }

      // A comparison with null is never true (issue #8812): a null range bound matches nothing, it must not read as "no bound"
      // (the other endpoint of a prefix range is shorter than the range slot, and may end with such an equality null)
      final int rangeKeySize = Math.max(fromKey.getExpressions().size(), toKey.getExpressions().size());
      if (isRangeCondition() && (endsWithNull(convertedFrom, rangeKeySize) || endsWithNull(convertedTo, rangeKeySize)))
        continue;

      // x IN (..., null) and x = null are UNKNOWN, never true, as in a scan: the index must not answer them with the records whose
      // key is null (#9032, #9238). Checked per run, not at planning, as the plan is reused with other parameter values (#9274)
      if (hasNullInRejectingSlot(convertedFrom, fromNullRejectingSlots) || hasNullInRejectingSlot(convertedTo, toNullRejectingSlots))
        continue;

      // A bound no integral key equals (12.5, 1e19) is moved onto the key that bounds the same keys, or matches none (#9021).
      // First: the conversion check below refuses a bound past the range of the key type, which this maps into it
      // The fourth slot holds the SeekBounds of a seek whose entries are checked against them, the last one the values of a seek whose
      // records are compared with them, see addSeeksOfEqualNumbers()
      final Object[][] seek = { convertedFrom, convertedTo, { fromKeyIncluded, toKeyIncluded }, null, null };
      boolean checkEntries = false;
      // A numeric string bound of a DATETIME key is the epoch count the scan's comparison reads it as (#12936), not a bound no key
      // can be compared with. Checked again on every entry, as the scan would: the key holds a coarser precision than the bound can
      if (mapNumericStringDateTimeBounds(seek, rangeKeySize))
        checkEntries = true;

      if (!mapInexactIntegralBounds(seek, rangeKeySize))
        continue;
      seek[0] = floatsAsCompared(seek[0]);
      seek[1] = floatsAsCompared(seek[1]);

      // An infinity or NaN has no decimal form: on a DECIMAL key it bounds every key or none, as it does in a scan (#12694)
      if (!mapNonFiniteDecimalBounds(seek, rangeKeySize))
        continue;

      // A bound a DOUBLE or FLOAT key cannot hold is rounded by the index: the seek covers the keys around it and the entries are
      // checked afterwards (#8970). Decided per run, as the plan is reused with other parameter values
      if (widenLossyFloatingBounds(seek)) {
        checkEntries = true;
        ++widenedSeeks;
      }

      if (!valuesConvertToIndexKeyTypes(seek[0]) || !valuesConvertToIndexKeyTypes(seek[1]))
        // This combination's bound has no defined ordering against the index's declared key type: it matches no
        // indexed row, consistent with the row-scan operators (#5900). Skip it rather than aborting the whole scan.
        continue;

      if (checkEntries) {
        if (keysAreValues)
          verifyKeys = true;
        else
          // An item, a key or a value of a collection and a folded text are no value of the property, so the condition cannot be
          // evaluated on them: the entries are held to the bounds as they were before the mappings above (#15882)
          seek[3] = new Object[] { new SeekBounds(convertedFrom, fromKeyIncluded, convertedTo, toKeyIncluded,
              isRangeCondition() ? rangeKeySize - 1 : -1) };
      }

      if (addSeeksOfEqualNumbers(seeks, seek))
        ++widenedSeeks; // two values of the list can name the same key
    }

    if (seeks.size() > 1) {
      sortSeeksInIndexOrder(seeks);
      listedSeeks = seeks;
    }
    // a widened seek reads the keys around its bound, which another seek of the list can read too, an exact one included
    widenedEntries = widenedSeeks > 0 && seeks.size() > 1 ? new RidHashSet() : null;
    return seeks;
  }

  private void openSeeks(final List<Object[][]> seeks) {
    for (final Object[][] seek : seeks) {
      Object[] convertedFrom = seek[0];
      Object[] convertedTo = seek[1];
      boolean fromIncluded = (Boolean) seek[2][0];
      boolean toIncluded = (Boolean) seek[2][1];
      final IndexCursor cursor;

      if (startsPastNulls(convertedFrom, convertedTo)) {
        convertedFrom = pastNullsOf(convertedFrom);
        fromIncluded = false;
      }

      if (resumeKey != null) {
        final int place = orderAsc ? placeOfSeek(convertedFrom, fromIncluded, convertedTo) :
            placeOfSeek(convertedTo, toIncluded, convertedFrom);
        if (place < 0)
          continue;
        if (place == 0) {
          if (orderAsc) {
            convertedFrom = resumeKey;
            fromIncluded = true;
          } else {
            convertedTo = resumeKey;
            toIncluded = true;
          }
        }
      }

      if (Arrays.equals(convertedFrom, convertedTo) && fromIncluded && toIncluded
          && convertedFrom != null && index.getPropertyNames().size() == convertedFrom.length)
        cursor = index.get(convertedFrom);
      else if (index.supportsOrderedIterations()) {
        if (orderAsc)
          cursor = index.range(true, convertedFrom, fromIncluded, convertedTo, toIncluded);
        else
          cursor = index.range(false, convertedTo, toIncluded, convertedFrom, fromIncluded);
      } else if (additionalRangeCondition == null && allEqualities((AndBlock) condition)) {
        cursor = index.iterator(isOrderAsc(), convertedFrom, true);
      } else {
        throw new UnsupportedOperationException("Cannot evaluate " + this.condition + " on index " + index);
      }
      nextCursors.add(cursor);
      if (seek[3] != null) {
        if (seekBounds == null)
          seekBounds = new IdentityHashMap<>();
        seekBounds.put(cursor, (SeekBounds) seek[3][0]);
      }
      if (seek[4] != null) {
        if (soughtNumbers == null)
          soughtNumbers = new IdentityHashMap<>();
        soughtNumbers.put(cursor, seek[4]);
      }
    }

    if (nextCursors.size() > 0) {
      cursor = nextCursors.removeFirst();
      fetchNextEntry();
    }
  }

  /** The bound with each item as {@link IntegralKeyBound#asCompared} reads it, the array itself when none changes. */
  private Object[] floatsAsCompared(final Object[] bound) {
    if (bound == null || !(index instanceof final IndexInternal internal))
      return bound;
    Object[] compared = null;
    byte[] keyTypes = null;
    for (int i = 0; i < bound.length; i++)
      if (bound[i] instanceof Float) {
        if (keyTypes == null && (keyTypes = internal.getBinaryKeyTypes()) == null)
          return bound;
        final Object value = i < keyTypes.length ? IntegralKeyBound.asCompared(keyTypes[i], bound[i]) : bound[i];
        if (!value.equals(bound[i])) {
          if (compared == null)
            compared = bound.clone();
          compared[i] = value;
        }
      }
    return compared != null ? compared : bound;
  }

  /**
   * Adds the seek and, for a number past 2^53 looked up in a property nothing declares, one per other text the index can hold an equal
   * number under (issue #16338, {@link TypeIndex#equalNumberKeys}): 2^60 is keyed {@code 1152921504606846976} as a LONG and
   * {@code 1152921504606847000} as a DOUBLE. Such a property is never the range slot of a seek, so the two sides hold the same numbers.
   * One text can stand for two numbers as well, so the records found are compared with the value, see {@link #mayHoldSoughtNumbers}.
   *
   * @return true when another seek can find the same record
   */
  private boolean addSeeksOfEqualNumbers(final List<Object[][]> seeks, final Object[][] seek) {
    if (!(index instanceof final TypeIndex typeIndex) || seek[1] == null || !typeIndex.mayFindOtherNumbers(seek[0])) {
      seeks.add(seek);
      return false;
    }
    seek[4] = seek[0];
    final List<Object[]> from = typeIndex.equalNumberKeys(seek[0]);
    final List<Object[]> to = typeIndex.equalNumberKeys(seek[1]);
    if (from == null || to == null || from.size() != to.size())
      seeks.add(seek);
    else {
      seeks.add(seek);
      for (int i = 1; i < from.size(); i++)
        seeks.add(new Object[][] { from.get(i), to.get(i), seek[2].clone(), seek[3] == null ? null :
            new Object[] { ((SeekBounds) seek[3][0]).withOtherNumbers(from.getFirst(), from.get(i)) }, seek[4] });
    }
    return true;
  }

  /** The bounds of a seek under the other text of a number: those of the seek it stands beside, but for that number. */
  private static Object[] withOtherNumbers(final Object[] bound, final Object[] key, final Object[] otherKey) {
    final Object[] other = bound.clone();
    for (int i = 0; i < key.length && i < bound.length; i++)
      if (!Objects.equals(key[i], otherKey[i]))
        other[i] = otherKey[i];
    return other;
  }

  /**
   * False when the record an entry names holds other numbers than the ones its seek looks up, with the same text, as {@code =} compares
   * them. A record that is gone, or that holds another key by now, is no answer: its entry goes on to the step that loads the records,
   * which reads it again.
   */
  private boolean mayHoldSoughtNumbers(final Object[] sought, final Object entry) {
    return !(entry instanceof Identifiable identifiable) || soughtNumbersOf(sought, identifiable.getIdentity()) != SoughtNumbers.OTHERS;
  }

  private SoughtNumbers soughtNumbersOf(final Object[] sought, final RID rid) {
    return ((TypeIndex) index).numbersOf(rid, sought, (stored, number) -> QueryOperatorEquals.equals(stored, number));
  }

  /**
   * Whether a seek that looks up no large number, as the string of an IN that spells one, reads the entries of {@code key}: it returns every
   * one of them, whatever they hold.
   */
  private boolean isKeyOfPlainSeek(final Object[] key) {
    if (listedSeeks == null)
      return false;
    final IndexInternal internal = (IndexInternal) index;
    final Object[] converted = internal.convertLookupKeys(key);
    for (final Object[][] seek : listedSeeks) {
      if (seek[4] != null)
        continue;
      if (seek[0] == null || seek[1] == null)
        return true;
      final Object[] from = internal.convertLookupKeys(seek[0]);
      final Object[] to = internal.convertLookupKeys(seek[1]);
      boolean matches = true;
      for (int i = 0; i < from.length && i < to.length && i < converted.length && matches; i++)
        // the slot of a range is left out: the key was read by a seek, so it is in the range
        matches = !BinaryComparator.equals(from[i], to[i]) || BinaryComparator.equals(from[i], converted[i]);
      if (matches)
        return true;
    }
    return false;
  }

  /** {@link #mayHoldSoughtNumbers} for an entry of a key read again, which any seek of the step can have found. */
  private boolean mayHoldNumbersOfAnySeek(final RID rid) {
    boolean others = false;
    for (final Object[] sought : soughtNumbers.values()) {
      final SoughtNumbers numbers = soughtNumbersOf(sought, rid);
      if (numbers == SoughtNumbers.HELD)
        return true;
      others |= numbers == SoughtNumbers.OTHERS;
    }
    return !others;
  }

  /**
   * Whether a seek has no lower bound of its own on an index that holds null keys. They sort lowest: the seek starts past them, at
   * {@link #pastNullsOf} excluded, as a comparison with null is never true (issue #8833). A NULL_STRATEGY SKIP index holds them too when
   * it is composite, as it drops a key only when every property is null (issue #8978).
   */
  private boolean startsPastNulls(final Object[] from, final Object[] to) {
    return to != null && (from == null || to.length > from.length) && nullKeysAreOrdered();
  }

  /** The key of the null entries under the prefix {@code from}, which can be null. */
  private static Object[] pastNullsOf(final Object[] from) {
    return from == null ? new Object[1] : Arrays.copyOf(from, from.length + 1);
  }

  /**
   * Whether the index holds the records whose key is null, ordered below every other key: an index keeping its nulls, and a
   * composite one that skips them, since it drops a key only when every property is null (issue #8978). Such an entry has to be
   * stepped over by a range that has no lower bound, as a comparison with null is never true.
   */
  private boolean nullKeysAreOrdered() {
    return index.supportsOrderedIterations() && (index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.INDEX
        || (index.getNullStrategy() == LSMTreeIndexAbstract.NULL_STRATEGY.SKIP && index.getPropertyNames().size() > 1));
  }

  /**
   * Maps the bounds of one seek that a DECIMAL key cannot hold, an infinite or NaN {@code double}/{@code float}, onto the keys that
   * bound the same set (issue #12694). The index would refuse to convert such a bound and so match no row, where a scan orders it
   * against a decimal in {@code double}: every decimal is above negative infinity and below positive infinity and NaN. The range
   * slot of a range condition therefore loses the bound that holds for every key (no lower bound for negative infinity, no upper
   * bound for positive infinity or NaN), keeping the null keys out, and the seek matches none when the bound holds for no key. A
   * slot matched exactly (an equality, or the prefix before the range) has no key equal to such a bound, and the seek matches none.
   *
   * @return false when no key can match the seek
   */
  private boolean mapNonFiniteDecimalBounds(final Object[][] seek, final int rangeKeySize) {
    if (!(index instanceof IndexInternal internalIndex))
      return true;
    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    if (keyTypes == null)
      return true;
    final int rangeSlot = isRangeCondition() ? rangeKeySize - 1 : -1;
    boolean noLowerBound = false;
    boolean noUpperBound = false;
    for (int side = 0; side < 2; side++) {
      final Object[] key = seek[side];
      if (key == null)
        continue;
      for (int i = 0; i < key.length && i < keyTypes.length; i++) {
        if (keyTypes[i] != BinaryTypes.TYPE_DECIMAL || !(key[i] instanceof Number number) || Type.isFinite(number))
          continue;
        if (i != rangeSlot)
          return false;
        final boolean negativeInfinity = number.doubleValue() == Double.NEGATIVE_INFINITY;
        // a lower bound holds for every decimal only when it is negative infinity, an upper one only when it is not
        if ((side == 0) != negativeInfinity)
          return false;
        if (side == 0)
          noLowerBound = true;
        else
          noUpperBound = true;
      }
    }
    if (!noLowerBound && !noUpperBound)
      return true;

    final Object[] from = seek[0];
    final Object[] to = seek[1];
    // The keys before the range slot, which both sides share
    final Object[] prefix = Arrays.copyOf(from != null && from.length >= rangeSlot ? from : to, rangeSlot);
    final boolean fromHasRangeSlot = !noLowerBound && from != null && from.length > rangeSlot;
    if (noUpperBound) {
      seek[1] = prefix.length == 0 ? null : prefix;
      seek[2][1] = Boolean.TRUE;
    }
    if (noLowerBound || !fromHasRangeSlot) {
      // the null keys sort lowest and are no match: start past them where the index holds them, else at the prefix
      if (nullKeysAreOrdered()) {
        seek[0] = Arrays.copyOf(prefix, rangeSlot + 1);
        seek[2][0] = Boolean.FALSE;
      } else {
        seek[0] = prefix.length == 0 ? null : prefix;
        seek[2][0] = Boolean.TRUE;
      }
    }
    return true;
  }

  /**
   * Widens the bounds of one seek that a DOUBLE or FLOAT key cannot hold (issue #8970), see {@link FloatingKeyBound}: the index
   * rounds such a bound to the nearest key, which is not the bound a scan compares with. The lower side becomes the key below the
   * rounded one and the upper side the key above it, both inclusive, so the seek holds every key the exact comparison can select;
   * {@link #keysSatisfyCondition}, or {@link SeekBounds} where the keys are not the property values, drops the others. An index with no
   * key order (a hash one) cannot be widened, it keeps the rounded key and its entries are checked all the same. A DECIMAL key read
   * against a DOUBLE or FLOAT bound is widened the same way (issue #14700), and so is a DOUBLE key read against a FLOAT one (issue
   * #15884): the scan calls every key that narrows to the bound equal to it, where the index converts the bound to one key. A hash index
   * cannot be read for such a bound: {@link #missesEqualKeys} tells the steps that read this one to scan the type instead (issue #15853).
   *
   * @return true when a bound is one the key type cannot hold, and so the entries of the seek have to be checked
   */
  private boolean widenLossyFloatingBounds(final Object[][] seek) {
    if (!(index instanceof IndexInternal internalIndex))
      return false;
    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    if (keyTypes == null)
      return false;
    // Answered once per run: the seeks of an IN list of thousands of values all ask it
    if (floatingKeys == FLOATING_KEYS_UNKNOWN)
      floatingKeys = hasFloatingKeyType(keyTypes) ? FLOATING_KEYS_WIDENABLE : FLOATING_KEYS_NOT_APPLICABLE;
    if (floatingKeys != FLOATING_KEYS_WIDENABLE)
      return false;
    final boolean ordered = index.supportsOrderedIterations();
    boolean lossy = false;
    for (int side = 0; side < 2; side++) {
      final Object[] key = seek[side];
      if (key == null)
        continue;
      Object[] widened = null;
      for (int i = 0; i < key.length && i < keyTypes.length; i++) {
        if (!FloatingKeyBound.isLossy(keyTypes[i], key[i]))
          continue;
        // An index with no key order cannot find the keys around a loose bound: the type is scanned in place of this seek, see
        // missesEqualKeys(), and a seek made all the same reads the one key the bound converts to
        if (!ordered && FloatingKeyBound.isLoose(keyTypes[i], key[i]))
          continue;
        lossy = true;
        if (widened == null)
          // a copy: the array can be the one the other side, or another seek, holds
          widened = key.clone();
        // An unordered index is read at the rounded key, which it reports back as the key of its entries: the check needs the key
        // as stored, not the bound as written
        widened[i] = !ordered ? FloatingKeyBound.rounded(keyTypes[i], key[i])
            : side == 0 ? FloatingKeyBound.below(keyTypes[i], key[i]) : FloatingKeyBound.above(keyTypes[i], key[i]);
      }
      if (widened != null) {
        seek[side] = widened;
        if (ordered)
          seek[2][side] = Boolean.TRUE;
      }
    }
    return lossy;
  }

  /**
   * Whether this search would miss rows a scan of the type returns, because a DOUBLE or FLOAT is looked up in a DECIMAL key (issue
   * #15853), or a FLOAT in a DOUBLE key (issue #15884), of an index with no key order, a hash one: the value is equal to every key that
   * narrows to it, and only the one the value converts to can be found. The caller reads the type in its place. Decided per run, as a
   * cached plan is reused with other parameter values; it reads no entry of the index.
   */
  boolean missesEqualKeys(final CommandContext context) {
    resolveIndex(context.getDatabase());
    if (index.supportsOrderedIterations() || !(index instanceof IndexInternal internalIndex) || !(condition instanceof AndBlock block))
      return false;
    final Type[] keyTypes = internalIndex.getKeyTypes();
    if (!holdsLooseKeyType(keyTypes))
      return false;

    // Refused as the search itself is, before the key is evaluated
    checkReadAccess((DatabaseInternal) context.getDatabase());
    // The key may read the variables a LET before the search sets, as the search itself does before its first entry
    pullPrevious(context, DEFAULT_FETCH_RECORDS_PER_PULL);
    final List<Expression> slots = indexKeyFrom(block, additionalRangeCondition).getExpressions();
    final byte[] slotKinds = keySlotKinds(block, additionalRangeCondition, true);
    // Slot by slot: whether a value is lossy does not depend on the other slots, so their combinations are not built
    for (int i = 0; i < slots.size() && i < keyTypes.length; i++) {
      // An Iterator can be read once, and the search has to read it
      if (!FloatingKeyBound.canBeLoose(keyTypes[i]) || slots.get(i).execute((Result) null, context) instanceof Iterator)
        continue;
      final PCollection slot = new PCollection();
      slot.add(slots.get(i));
      for (final PCollection keyValue : cartesianProduct(slot, new byte[] { slotKinds[i] }))
        if (FloatingKeyBound.isLoose(keyTypes[i].getBinaryType(), keyValue.getExpressions().getFirst().execute((Result) null, context)))
          return true;
    }
    return false;
  }

  /** Whether a value can be equal to several keys of one of these types, see {@link FloatingKeyBound#isLoose}. */
  static boolean holdsLooseKeyType(final Type[] keyTypes) {
    if (keyTypes != null)
      for (final Type keyType : keyTypes)
        if (FloatingKeyBound.canBeLoose(keyType))
          return true;
    return false;
  }

  /** The key types of the index when one of them is a whole LIST value, else null: the only case {@link #scalarsAsSingletonLists} rewrites. */
  private byte[] listKeyTypes() {
    if (!(index instanceof IndexInternal internalIndex))
      return null;
    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    if (keyTypes != null)
      for (final byte keyType : keyTypes)
        if (keyType == BinaryTypes.TYPE_LIST)
          return keyTypes;
    return null;
  }

  /**
   * For each whole LIST key of the index, the scalar element type its property declares ({@code LIST OF INTEGER}), or null for a
   * key with none (a plain {@code LIST}, a type that is not a scalar, a key that is not a LIST).
   */
  private Type[] listElementTypes(final byte[] keyTypes) {
    final Type[] elementTypes = new Type[keyTypes.length];
    final Schema schema = context.getDatabase().getSchema();
    final String typeName = index.getTypeName();
    final DocumentType type = typeName != null && schema.existsType(typeName) ? schema.getType(typeName) : null;
    if (type == null)
      return elementTypes;
    final List<String> propertyNames = index.getPropertyNames();
    for (int i = 0; i < keyTypes.length && i < propertyNames.size(); i++) {
      if (keyTypes[i] != BinaryTypes.TYPE_LIST)
        continue;
      final Property property = type.getPolymorphicPropertyIfExists(propertyNames.get(i));
      final Type elementType = property != null && property.getOfType() != null ? Type.getTypeByName(property.getOfType()) : null;
      // getJavaImplementation, not the default: a LIST OF DATE holds what the database materialises a DATE as (#9111)
      if (elementType != null && Type.isScalarKeyClass(elementType.getJavaImplementation(context.getDatabase())))
        elementTypes[i] = elementType;
    }
    return elementTypes;
  }

  /**
   * A value that is not a list, in the slot of a whole LIST key, as the singleton list the SQL scan compares it as (issue #12792):
   * {@code li = 5} converts 5 to the class of the list it is compared with ({@link QueryOperatorEquals}, through
   * {@link Type#convert}), so it matches a stored {@code [5]}, the same singleton a {@code LIST OF} property stores for a scalar
   * (#9028). The index has to look up that list, not the scalar, which no LIST key equals. The element is read as the declared
   * element type, the way the scan's element comparison reads {@code '5'} as 5; one that type cannot hold, or holds only rounded
   * (5.5 for a LIST OF INTEGER), equals no element, and the key comparison is not handed what it cannot order. SQL only: openCypher
   * keeps a scalar apart from a list ({@code [5] = 5} is false) and does not reach this step.
   *
   * @return the key, a copy of it with the singletons, or {@link #NO_KEY} when no row can match
   */
  private Object[] scalarsAsSingletonLists(final Object[] key, final byte[] keyTypes, final Type[] elementTypes) {
    if (key == null)
      return null;
    final Database database = context.getDatabase();
    Object[] converted = null;
    for (int i = 0; i < key.length && i < keyTypes.length; i++) {
      final Object value = key[i];
      if (keyTypes[i] != BinaryTypes.TYPE_LIST || value == null || value instanceof Collection || MultiValue.isSequenceArray(value))
        continue;
      Object element = value;
      final Type elementType = elementTypes[i];
      if (elementType != null) {
        if (IntegralKeyBound.isInexact(IntegralKeyBound.binaryTypeOf(elementType), value))
          return NO_KEY;
        final Class<?> elementClass = elementType.getJavaImplementation(database);
        try {
          element = Type.convertIndexKeyOrNull(database, value, elementClass);
        } catch (final IllegalArgumentException e) {
          return NO_KEY;
        }
        if (!Type.isReadAsIndexKey(value, element, elementClass))
          return NO_KEY;
      }
      if (converted == null)
        // a copy: the array can be the one the other side, or another seek, holds
        converted = key.clone();
      final List<Object> singleton = new ArrayList<>(1);
      singleton.add(element);
      converted[i] = singleton;
    }
    return converted != null ? converted : key;
  }

  private static boolean hasFloatingKeyType(final byte[] keyTypes) {
    for (final byte keyType : keyTypes)
      if (FloatingKeyBound.isWidenable(keyType))
        return true;
    return false;
  }

  /**
   * Whether the entries of this index can be checked against the condition on their keys alone: every property is read as a
   * plain value (not an item or a key of a collection) and none is case-insensitive, which stores a folded key where the record
   * holds the original.
   */
  private boolean canVerifyKeys() {
    // The AndBlock is the shape the SQL planner builds for a property index. The other shapes (a lone condition on the pseudo
    // field `key`, for a query on the index itself) are not about the values of a type's property and keep the index's rounding
    if (!(condition instanceof AndBlock))
      return false;
    final IndexMetadata metadata = index instanceof IndexInternal internalIndex ? internalIndex.getMetadata() : null;
    final List<String> propertyNames = index.getPropertyNames();
    for (int i = 0; i < propertyNames.size(); i++) {
      if (!propertyNames.get(i).equals(Index.basePropertyName(propertyNames.get(i))))
        return false;
      if (metadata != null && metadata.isCaseInsensitive(i))
        return false;
    }
    return true;
  }

  /**
   * The row {@link #keysSatisfyCondition} evaluates the condition on. It holds the keys of an entry and no record, so it names the
   * type of the index: a condition that asks how a property is declared is answered as it is on the record that holds the key. A
   * text compared with a DATE key held as a {@code java.util.Date} is then the day it names, as the seek read it, and not the
   * midnight of the JVM, which dropped the entry the seek had found (issue #16391).
   */
  private static final class KeyRow extends ResultInternal implements DateDayOperand.DeclaredRow {
    private final DocumentType type;

    KeyRow(final Database database, final String typeName) {
      super(database);
      // the schema of one run: a row is made for each
      this.type = typeName != null && database != null && database.getSchema().existsType(typeName) ?
          database.getSchema().getType(typeName) :
          null;
    }

    @Override
    public DocumentType declaringType() {
      return type;
    }
  }

  /**
   * Evaluates the condition of the step on the key of an entry, the way a scan evaluates it on the record that holds that key
   * (issue #8970). Only for the entries of a seek widened by {@link #widenLossyFloatingBounds}.
   *
   * @param sought the values the seek looks up when one is a large number, whose text in the key does not say what number the record
   *               holds: the condition is evaluated on the value looked up, and {@link #mayHoldSoughtNumbers} compares the record with it
   */
  private boolean keysSatisfyCondition(final Object[] keys, final Object[] sought) {
    if (keyRow == null) {
      keyPropertyNames = index.getPropertyNames();
      keyRow = new KeyRow(context.getDatabase(), index.getTypeName());
    }
    // One row for the whole run: a key shorter than the index (a prefix) must not leave the values of the previous entry behind
    for (int i = 0; i < keyPropertyNames.size(); i++)
      keyRow.setProperty(keyPropertyNames.get(i), i >= keys.length ? null :
          sought != null && i < sought.length && sought[i] instanceof Number && keys[i] instanceof String ? sought[i] : keys[i]);
    if (!Boolean.TRUE.equals(condition.evaluate((Result) keyRow, context)))
      return false;
    return additionalRangeCondition == null || Boolean.TRUE.equals(additionalRangeCondition.evaluate((Result) keyRow, context));
  }

  /**
   * The bounds of one seek as the statement gives them, to check the entries of the wider seek read in its place on an index whose keys
   * are not the values of its properties: the items, the keys or the values of a collection, or a case-insensitive text (issue
   * #15882). Every slot of the key is checked, not only the widened one: the range around a double holds the entries of the decimals next to
   * it whatever the slots after it are.
   */
  private final class SeekBounds {
    private final Object[] from;
    private final boolean  fromIncluded;
    private final Object[] to;
    private final boolean  toIncluded;
    /** The slot the bounds are a range of, or -1 when every slot is matched exactly. */
    private final int      rangeSlot;
    private final byte[]   keyTypes;
    /** The values of the exact slots, as given: the longer side holds them all. */
    private final Object[] exact;
    /** {@link #exact} as the index stores it, or null when an entry can only hold these values (an index with no key order). */
    private final Object[] exactKey;

    private SeekBounds(final Object[] from, final boolean fromIncluded, final Object[] to, final boolean toIncluded, final int rangeSlot) {
      this.from = from;
      this.fromIncluded = fromIncluded;
      this.to = to;
      this.toIncluded = toIncluded;
      this.rangeSlot = rangeSlot;
      this.keyTypes = binaryKeyTypes();
      this.exact = to == null || (from != null && from.length >= to.length) ? from : to;
      if (index.supportsOrderedIterations()) {
        final Object[] key = exact.clone();
        if (rangeSlot >= 0 && rangeSlot < key.length)
          // a bound, not a value of the key
          key[rangeSlot] = null;
        this.exactKey = ((IndexInternal) index).convertLookupKeys(key);
      } else
        this.exactKey = null;
    }

    private boolean select(final Object[] keys) {
      final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
      for (int i = 0; i < exact.length && i < keys.length; i++) {
        final Object key = keys[i];
        if (i == rangeSlot) {
          if (key == null)
            return false;
          if (from != null && from.length > i && !(fromIncluded ? GE : GT).executeAgainstConstant(database, key, from[i], null))
            return false;
          if (to != null && to.length > i && !(toIncluded ? LE : LT).executeAgainstConstant(database, key, to[i], null))
            return false;
        } else if (FloatingKeyBound.isLossy(keyTypes[i], exact[i])) {
          if (!QueryOperatorEquals.equalsAgainstConstant(database, key, exact[i], null))
            return false;
        } else if (exactKey != null && database.getSerializer().getComparator().compare(key, keyTypes[i], exactKey[i], keyTypes[i]) != 0)
          return false;
      }
      return true;
    }

    /** The bounds of the seek {@link #addSeeksOfEqualNumbers} adds under the other text of a number. */
    private SeekBounds withOtherNumbers(final Object[] key, final Object[] otherKey) {
      return new SeekBounds(from == null ? null : FetchFromIndexStep.withOtherNumbers(from, key, otherKey), fromIncluded,
          to == null ? null : FetchFromIndexStep.withOtherNumbers(to, key, otherKey), toIncluded, rangeSlot);
    }

    /** Whether the two select the same keys because they hold the same bounds. */
    private boolean sameAs(final SeekBounds other) {
      return fromIncluded == other.fromIncluded && toIncluded == other.toIncluded && Arrays.equals(from, other.from)
          && Arrays.equals(to, other.to);
    }
  }

  /**
   * Maps the bounds of one seek ({@code from}, {@code to}, {@code {fromIncluded, toIncluded}}) that an integral key cannot hold
   * onto the keys that bound the same set (issue #9021). The index would convert them with {@link Type#convert}, which truncates
   * 12.5 to 12 and clamps 1e19 to {@code Long.MAX_VALUE}, and so answer for another bound than the scan. The range slot of a
   * range condition becomes the smallest key above its lower bound and the largest below its upper one, both inclusive; a slot
   * matched exactly (an equality, or the prefix before the range) has no key equal to such a bound, and the seek matches none.
   *
   * @return false when no key can match the seek
   */
  private boolean mapInexactIntegralBounds(final Object[][] seek, final int rangeKeySize) {
    if (!(index instanceof IndexInternal internalIndex))
      return true;
    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    if (keyTypes == null)
      return true;
    final int rangeSlot = isRangeCondition() ? rangeKeySize - 1 : -1;
    boolean mappedAny = false;
    for (int side = 0; side < 2; side++) {
      final Object[] key = seek[side];
      if (key == null)
        continue;
      for (int i = 0; i < key.length && i < keyTypes.length; i++) {
        final byte boundType = IntegralKeyBound.boundTypeOf(keyTypes[i]);
        if (!IntegralKeyBound.isInexact(boundType, key[i]))
          continue;
        if (i != rangeSlot)
          return false;
        final Object mapped = side == 0 ? IntegralKeyBound.ceilingKey(boundType, key[i]) : IntegralKeyBound.floorKey(boundType, key[i]);
        if (mapped == null)
          return false;
        // a copy: the array can be the one the other side, or another seek, holds
        final Object[] mappedKey = key.clone();
        mappedKey[i] = mapped;
        seek[side] = mappedKey;
        seek[2][side] = Boolean.TRUE;
        mappedAny = true;
      }
    }
    // 11.5 < i < 11.9 maps to 12 <= i <= 11: an empty range, which the index is not asked to read backwards
    if (mappedAny && seek[0] != null && seek[1] != null && seek[0].length > rangeSlot && seek[1].length > rangeSlot
        && !IntegralKeyBound.isInexact(IntegralKeyBound.boundTypeOf(keyTypes[rangeSlot]), seek[0][rangeSlot])
        && !IntegralKeyBound.isInexact(IntegralKeyBound.boundTypeOf(keyTypes[rangeSlot]), seek[1][rangeSlot])
        && IntegralKeyBound.isEmptyRange(seek[0][rangeSlot], seek[1][rangeSlot]))
      return false;
    return true;
  }

  /**
   * Converts, in the copies {@code seek} holds, a numeric string bound of the range slot of a DATETIME key into the date-time
   * {@link DateUtils#numericStringAsDateTime} reads it as, the reading of the scan's {@code <}, {@code <=}, {@code >},
   * {@code >=} and {@code BETWEEN}. The index has no key for the string itself and answered nothing (issue #12936). Only a range
   * slot: an equality compares such a string with no date-time on either path.
   * <p>
   * Only a key of a DATETIME type: a DATE key converts the string to a day, as the scan's comparison does, and the scan compares
   * no numeric string with a ZONED_DATETIME (nor with a DATETIME held as a {@code ZonedDateTime}), so there the index declines as
   * the scan does, rather than reading every key of the range only to drop it.
   *
   * @return true when a bound was converted
   */
  private boolean mapNumericStringDateTimeBounds(final Object[][] seek, final int rangeKeySize) {
    if (!isRangeCondition() || !(index instanceof IndexInternal internalIndex))
      return false;
    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    final int rangeSlot = rangeKeySize - 1;
    if (keyTypes == null || rangeSlot < 0 || rangeSlot >= keyTypes.length)
      return false;
    // the items of a collection are no date-time the scan compares such a string with: declined, as the scan does
    final String property = index.getPropertyNames().get(rangeSlot);
    if (!property.equals(Index.basePropertyName(property)))
      return false;
    final byte keyType = keyTypes[rangeSlot];
    if (keyType != BinaryTypes.TYPE_DATETIME && keyType != BinaryTypes.TYPE_DATETIME_SECOND
        && keyType != BinaryTypes.TYPE_DATETIME_MICROS && keyType != BinaryTypes.TYPE_DATETIME_NANOS)
      return false;
    boolean mapped = false;
    for (int side = 0; side < 2; side++) {
      final Object[] key = seek[side];
      if (key == null || key.length <= rangeSlot)
        continue;
      final Object dateTime = DateUtils.numericStringAsDateTime(context.getDatabase(), key[rangeSlot],
          BinaryTypes.getClassFromType(keyType));
      if (dateTime == null)
        continue;
      // a copy: the array can be the one the other side, or another seek, holds
      final Object[] mappedKey = key.clone();
      mappedKey[rangeSlot] = dateTime;
      seek[side] = mappedKey;
      mapped = true;
    }
    return mapped;
  }

  /**
   * Reads a datetime in a slot of a numeric key (BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL) as the exact count of epoch
   * milliseconds the scan's comparison reads it as (issue #10560), {@link DateUtils#epochMillisOf}. The key conversion has no such
   * reading for the other numeric types, so the lookup matched nothing where the scan matched the record holding that count, and it
   * truncated the datetime to its millisecond for a LONG key, so a datetime with a fraction of a millisecond matched the key the
   * scan finds below it (issue #14658). The number then takes the path of any other numeric operand: an inexact one equals no
   * integral key and bounds a range by the key next to it, one past the range of the key type bounds every key or none.
   * <p>
   * A DATE ({@code LocalDate}) is left as it is, as the scan's comparison leaves it.
   *
   * @return {@code key} when no slot holds such a datetime, otherwise a copy with each one replaced
   */
  private Object[] dateTimesAsEpochMillis(final Object[] key) {
    if (key == null)
      return null;
    final byte[] keyTypes = binaryKeyTypes();
    if (keyTypes == null)
      return key;
    // a copy, made at the first datetime found: the array can be the one another seek, or the other side of this one, holds
    Object[] mapped = null;
    for (int i = 0; i < key.length && i < keyTypes.length; i++) {
      switch (keyTypes[i]) {
      case BinaryTypes.TYPE_BYTE, BinaryTypes.TYPE_SHORT, BinaryTypes.TYPE_INT, BinaryTypes.TYPE_LONG, BinaryTypes.TYPE_FLOAT,
           BinaryTypes.TYPE_DOUBLE, BinaryTypes.TYPE_DECIMAL -> {
        final Number millis = DateUtils.epochMillisOf(key[i]);
        if (millis != null) {
          if (mapped == null)
            mapped = key.clone();
          mapped[i] = millis;
        }
      }
      default -> {
      }
      }
    }
    return mapped != null ? mapped : key;
  }

  /** The binary key types of the index, or null when they are not known. */
  private byte[] binaryKeyTypes() {
    return index instanceof IndexInternal internalIndex ? internalIndex.getBinaryKeyTypes() : null;
  }

  /**
   * Which positions of the key {@link #indexKeyFrom}/{@link #indexKeyTo} build come from a non-negated {@code IN} or an
   * equality. A sub-block that resolves to no key expression takes no position, so the mask is built with the same rule the key is, instead of
   * assuming that position {@code i} belongs to sub-block {@code i}.
   */
  private boolean[] nullRejectingSlotMask(final boolean from) {
    if (!(condition instanceof AndBlock andBlock))
      return new boolean[0];
    final List<BooleanExpression> subBlocks = andBlock.getSubBlocks();
    final boolean[] mask = new boolean[subBlocks.size()];
    int slot = 0;
    for (final BooleanExpression exp : subBlocks) {
      final Expression resolved = from ? exp.resolveKeyFrom(additionalRangeCondition) : exp.resolveKeyTo(additionalRangeCondition);
      if (resolved != null)
        mask[slot++] = (exp instanceof InCondition in && !in.not)
            || (exp instanceof BinaryCondition binary && binary.getOperator() instanceof EqualsCompareOperator);
    }
    return mask;
  }

  /**
   * Whether a key position that an {@code IN} or an equality fills holds null: a comparison with null is never true, so the
   * seek matches nothing. Decided here, at execution, because the plan is cached by statement text and reused by runs with
   * another parameter value (#9274).
   */
  private static boolean hasNullInRejectingSlot(final Object[] key, final boolean[] nullRejectingSlots) {
    if (key == null)
      return false;
    final int slots = Math.min(key.length, nullRejectingSlots.length);
    for (int i = 0; i < slots; i++)
      if (key[i] == null && nullRejectingSlots[i])
        return true;
    return false;
  }

  private static boolean endsWithNull(final Object[] key, final int rangeKeySize) {
    return key != null && key.length == rangeKeySize && key[key.length - 1] == null;
  }

  /**
   * Whether the last key position is bounded by {@code <}, {@code <=}, {@code >}, {@code >=} or {@code BETWEEN}, as opposed
   * to being matched exactly.
   */
  private boolean isRangeCondition() {
    if (additionalRangeCondition != null)
      return true;
    if (!(condition instanceof AndBlock andBlock) || andBlock.getSubBlocks().isEmpty())
      return false;
    final BooleanExpression last = andBlock.getSubBlocks().getLast();
    if (last instanceof BetweenCondition)
      return true;
    if (!(last instanceof BinaryCondition binary))
      return false;
    final BinaryCompareOperator operator = binary.getOperator();
    return operator instanceof GtOperator || operator instanceof GeOperator || operator instanceof LtOperator
        || operator instanceof LeOperator;
  }

  /**
   * Puts the per-combination seeks a multi-value key expands into ({@code IN}, {@code CONTAINSANY}, a list-valued
   * parameter) in the order the index itself holds them, honouring {@link #orderAsc}, and drops exact repeats.
   * <p>
   * The planner drops the {@code ORDER BY} step whenever the index key covers the sort ({@code fullySorted} in
   * {@code SelectExecutionPlanner}), on the premise that this step yields entries in key order. That premise held for
   * a single seek but not for several: the cursors were chained in list order, so {@code WHERE id IN ('b', 'a') ORDER
   * BY id} answered {@code b} before {@code a} and, with the sort step gone, nothing downstream put them right. The
   * per-value cursors already walk their own range in key order, so ordering the seeks the same way makes the chain
   * globally ordered and keeps the planner's optimisation honest instead of giving it up.
   * <p>
   * Seeks are compared on the values as the index stores them - narrowed to the declared key types and case-folded
   * for a case-insensitive key, exactly what {@code LSMTreeIndexAbstract.convertKeysToDeclaredTypes} does before a
   * lookup - so {@code IN ('10', 9)} on a numeric key and {@code IN ('b', 'A')} on a case-insensitive one sort the way
   * the pages do. An index that exposes no key types (a non-LSM implementation) is left in list order.
   */
  private void sortSeeksInIndexOrder(final List<Object[][]> seeks) {
    if (!(index instanceof IndexInternal internalIndex))
      return;
    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    if (keyTypes == null)
      return;

    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    final BinaryComparator comparator = database.getSerializer().getComparator();
    final IndexMetadata metadata = internalIndex.getMetadata();

    // Normalise every bound once up front rather than on each of the O(n log n) comparisons.
    final Map<Object[], Object[]> normalised = new IdentityHashMap<>(seeks.size() * 2);
    for (final Object[][] seek : seeks) {
      // seek[2] holds the inclusion flags, not a bound
      for (int side = 0; side < 2; side++) {
        final Object[] bound = seek[side];
        if (bound != null && !normalised.containsKey(bound))
          normalised.put(bound, normaliseToIndexKey(database, bound, keyTypes, metadata));
      }
    }

    final Comparator<Object[]> boundComparator = (a, b) -> {
      if (a == b)
        return 0;
      if (a == null)
        return -1;
      if (b == null)
        return 1;
      final Object[] ka = normalised.get(a);
      final Object[] kb = normalised.get(b);
      final int common = Math.min(Math.min(ka.length, kb.length), keyTypes.length);
      for (int i = 0; i < common; i++) {
        final int cmp = comparator.compare(ka[i], keyTypes[i], kb[i], keyTypes[i]);
        if (cmp != 0)
          return cmp;
      }
      // A shorter bound is a wider prefix range: it precedes the longer bounds it contains.
      return Integer.compare(ka.length, kb.length);
    };

    Comparator<Object[][]> seekComparator = (x, y) -> {
      int cmp = boundComparator.compare(x[0], y[0]);
      if (cmp == 0)
        cmp = boundComparator.compare(x[1], y[1]);
      if (cmp == 0)
        // the same bounds can differ in inclusion once an inexact integral bound was mapped (#9021): not a repeat
        cmp = Boolean.compare((Boolean) x[2][0], (Boolean) y[2][0]) * 2 + Boolean.compare((Boolean) x[2][1], (Boolean) y[2][1]);
      return cmp;
    };
    if (!orderAsc)
      seekComparator = seekComparator.reversed();

    seeks.sort(seekComparator);

    // Repeats - IN (9, 9), or IN ('9', 9) that the index narrows to the same key - would open the same cursor twice;
    // once sorted they are adjacent, so drop them here.
    Object[][] previous = null;
    for (final Iterator<Object[][]> it = seeks.iterator(); it.hasNext(); ) {
      final Object[][] current = it.next();
      if (previous != null && seekComparator.compare(previous, current) == 0 && selectSameKeys(previous, current))
        it.remove();
      else
        previous = current;
    }
  }

  /** Two bounds next to each other can be widened to one range and still select different entries of it (#15882). */
  private static boolean selectSameKeys(final Object[][] a, final Object[][] b) {
    // One text can be looked up for two values that are not equal to the same records (#16338)
    if (!Arrays.equals(a[4], b[4]))
      return false;
    if (a[3] == null || b[3] == null)
      return a[3] == null && b[3] == null;
    return ((SeekBounds) a[3][0]).sameAs((SeekBounds) b[3][0]);
  }

  static Object[] normaliseToIndexKey(final DatabaseInternal database, final Object[] bound,
      final byte[] keyTypes, final IndexMetadata metadata) {
    final Object[] key = new Object[bound.length];
    for (int i = 0; i < bound.length; i++) {
      Object value = bound[i];
      if (value != null && i < keyTypes.length) {
        // a text looked up in a DATE key held as a java.util.Date or a Calendar is the day it names (issue #16391)
        final Object day = LSMTreeIndexAbstract.dayOfTextKey(database, value, keyTypes[i]);
        if (day != null)
          value = day;
        else
          try {
            value = Type.convert(database, value, BinaryTypes.getClassFromType(keyTypes[i]));
          } catch (final IllegalArgumentException e) {
            // Already vetted by valuesConvertToIndexKeyTypes(); compare the raw value if it somehow slipped through.
          }
        if (value instanceof String string && metadata != null && metadata.isCaseInsensitive(i))
          value = string.toLowerCase(Locale.ROOT);
      }
      key[i] = value;
    }
    return key;
  }

  private Object[] convertToObjectArray(final Object value) {
    final Object[] result;

    if (value instanceof Object[] objects)
      result = objects;
    else if (value instanceof Collection collection)
      result = collection.toArray();
    else
      result = new Object[] { value };

    return result;
  }

  private List<PCollection> cartesianProduct(final PCollection key, final byte[] slotKinds) {
    return cartesianProduct(new PCollection(), key, slotKinds);
  }

  private List<PCollection> cartesianProduct(final PCollection head, final PCollection key, final byte[] slotKinds) {
    if (key.getExpressions().isEmpty())
      return List.of(head);

    final Expression keyExpression = key.getExpressions().getFirst();
    final Object keyValue = keyExpression.execute(new ResultInternal(context.getDatabase()), context);
    // A multi-value key expands into one index lookup per element. MultiValue covers every shape a
    // parameter can take, including primitive arrays (long[]/int[]/double[]) that are not Iterable,
    // consistent with the multi-value handling in processInCondition().
    final int slot = head.getExpressions().size();
    // The mask has one entry per key slot the condition produces, so it always covers the slot; a slot past it (a key built some
    // other way) is treated as a multi-value one, the behaviour before #9370
    final byte slotKind = slot < slotKinds.length ? slotKinds[slot] : SLOT_MULTI_VALUE;
    // the planner hands a CONTAINSALL with a lookup item only, and a CONTAINS with exactly one item
    final boolean firstItem = slotKind == SLOT_FIRST_ITEM || slotKind == SLOT_ITEM_OR_WHOLE;
    Object value = firstItem ? unwrapSubQueryResult(ContainsAllCondition.firstLookupItem(keyValue)) : keyValue;
    final Expression nextElementInKey = firstItem ? toExpression(value) : keyExpression;
    boolean expand = (slotKind == SLOT_MULTI_VALUE || slotKind == SLOT_IN) && !(value instanceof Identifiable) && MultiValue.isMultiValue(value);
    if (slotKind == SLOT_ITEM_OR_WHOLE && (keyValue instanceof Collection || MultiValue.isSequenceArray(keyValue))) {
      // `tags CONTAINS [3]` holds for the element 3 and for the element [3], which the index keys apart: one lookup each. The
      // planner hands a one-item operand only; a sub-query row stays one lookup, as it was (a link held in a nested list is keyed
      // with it, so a RID item looks the list up too)
      final List<?> whole = keyValue instanceof Collection<?> collection ? new ArrayList<>(collection) : CollectionUtils.arrayToList(keyValue);
      final Object item = whole.isEmpty() ? null : whole.getFirst();
      if (item != null && !(item instanceof Result)) {
        value = List.of(item, whole);
        expand = true;
      }
    }
    if (expand) {
      final List<PCollection> result = new ArrayList<>();
      // `tail` does not depend on `elemInKey`: it is `key` with its (already-consumed) first expression
      // dropped, the same for every element `value` expands into. Computing it once here instead of once
      // per element avoids deep-copying the whole remaining key - including a large literal IN-list still
      // sitting in a later slot - on every one of `value`'s elements, which made this loop quadratic in the
      // element count (#6640: a 15,000-value IN() on an indexed property took ~10s here alone).
      final PCollection tail = key.copy();
      tail.getExpressions().removeFirst();
      if (slotKind == SLOT_IN) {
        // A sub-query row of an IN is read the way the scan reads it: its first column and, for a list, each item (issue #14743)
        final Consumer<Object> lookUp = inKey -> result.addAll(cartesianProduct(withKey(head, inKey), tail, slotKinds));
        for (final Object elemInKey : MultiValue.getMultiValueIterable(value))
          forEachInKey(elemInKey, true, lookUp);
      } else
        for (final Object elemInKey : MultiValue.getMultiValueIterable(value))
          result.addAll(cartesianProduct(withKey(head, unwrapSubQueryResult(elemInKey)), tail, slotKinds));
      return result;
    } else {
      final PCollection newHead = new PCollection();
      for (final Expression exp : head.getExpressions())
        newHead.add(exp.copy());

      newHead.add(nextElementInKey);
      final PCollection tail = key.copy();
      tail.getExpressions().removeFirst();
      return cartesianProduct(newHead, tail, slotKinds);
    }

  }

  private Expression toExpression(final Object value) {
    return new ValueExpression(value);
  }

  private PCollection withKey(final PCollection head, final Object keyValue) {
    final PCollection newHead = new PCollection();
    for (final Expression exp : head.getExpressions())
      newHead.add(exp.copy());
    newHead.add(toExpression(keyValue));
    return newHead;
  }

  /**
   * Hands {@code action} every index key one value of the right side of an {@code IN} stands for, read the way the scan reads it
   * ({@code QueryOperatorEquals.comparesValues}), so that the answer does not depend on whether the property is indexed (issue
   * #14743). A record row of a sub-query is its record (issue #14255). A projection row is the value of its first column, whatever
   * the other columns hold, and also each non-null item of that value when it is a list or an array and {@code expandItems} is
   * set: the scan matches a list row item by item. A map stays one value (#14729). A row with no column, or whose first column is
   * null, matches nothing on the scan and has no key. Any other value (a literal or a parameter item) is its own key.
   */
  private static void forEachInKey(final Object value, final boolean expandItems, final Consumer<Object> action) {
    if (!(value instanceof Result row)) {
      action.accept(value);
      return;
    }
    if (row.isElement()) {
      action.accept(row.getElement().get());
      return;
    }
    final Set<String> propertyNames = row.getPropertyNames();
    if (propertyNames.isEmpty())
      return;
    final Object first = row.getProperty(propertyNames.iterator().next());
    if (first == null)
      return;
    action.accept(first);
    if (expandItems && (first instanceof Collection || MultiValue.isSequenceArray(first)))
      for (final Object item : MultiValue.getMultiValueIterable(first))
        if (item != null)
          action.accept(item);
  }

  /**
   * Unwraps a Result object from a subquery: an element to its record, a projection when it has exactly one property.
   * This is needed when IN (SELECT ...) results are used as index keys: the index stores
   * the raw property value (e.g. "hello"), but the subquery returns Result objects like
   * {name: "hello"}. Without unwrapping, the index lookup would fail to find any match.
   */
  private static Object unwrapSubQueryResult(final Object item) {
    if (item instanceof Result result) {
      // a record of the subquery (IN (SELECT FROM Target)) is the record a LINK key holds: the Result around it is no key
      // of any type and matched nothing, while the scan compares the record (issue #14255)
      if (result.isElement())
        return result.getElement().get();
      final Set<String> propertyNames = result.getPropertyNames();
      if (propertyNames.size() == 1)
        return result.getProperty(propertyNames.iterator().next());
    }
    return item;
  }

  private Object convertToIndexDefinitionTypes(final Object val/*, OType[] types*/) {
    //TODO
    return val;

//    if (val == null) {
//      return null;
//    }
//    if (OMultiValue.isMultiValue(val)) {
//      List<Object> result = new ArrayList<>();
//      int i = 0;
//      for (Object o : OMultiValue.getMultiValueIterable(val)) {
//        result.add(OType.convert(o, types[i++].getDefaultJavaType()));
//      }
//      return result;
//    }
//    return OType.convert(val, types[0].getDefaultJavaType());
  }

  /**
   * True when the index lookup is an equality on EVERY property of the index, so a unique index returns at most one
   * record (an UPSERT must not run on a key prefix, a range, an IN list or a null value). The planner only hands an index the
   * conditions on its own properties, one per property, so counting the equality sub-blocks is enough; any other
   * predicate stays in a separate filter step. Any other condition shape (BETWEEN, CONTAINS, ...) is not a full-key
   * equality, which is the safe answer for an UPSERT.
   */
  boolean isFullKeyEquality() {
    final List<String> properties = index.getPropertyNames();
    final int keyCount = properties.size();
    if (condition instanceof BinaryCondition binaryCondition)
      return keyCount == 1 && binaryCondition.getOperator() instanceof EqualsCompareOperator && hasNonNullValue(binaryCondition);

    if (condition instanceof AndBlock andBlock) {
      final List<BooleanExpression> subBlocks = andBlock.getSubBlocks();
      if (subBlocks.size() != keyCount)
        return false;
      final Set<String> covered = new HashSet<>(keyCount * 2);
      for (final BooleanExpression exp : subBlocks) {
        if (!(exp instanceof BinaryCondition binaryCondition) || !(binaryCondition.getOperator() instanceof EqualsCompareOperator))
          return false;
        if (!hasNonNullValue(binaryCondition))
          return false;
        final Identifier alias = binaryCondition.getLeft().getDefaultAlias();
        if (alias == null)
          return false;
        covered.add(alias.getStringValue());
      }
      // every index property must be bound by its own equality, not just as many equalities as properties
      for (final String property : properties)
        if (!covered.contains(Index.basePropertyName(property)))
          return false;
      return true;
    }
    return false;
  }

  /** A null key is not unique even on a UNIQUE index (null strategy), so it cannot identify a single record. */
  private boolean hasNonNullValue(final BinaryCondition binaryCondition) {
    return binaryCondition.getRight().execute((Result) null, context) != null;
  }

  private boolean allEqualities(final AndBlock condition) {
    if (condition == null) {
      return false;
    }
    for (final BooleanExpression exp : condition.getSubBlocks()) {
      if (exp instanceof BinaryCondition binaryCondition) {
        if (binaryCondition.getOperator() instanceof EqualsCompareOperator) {
          return true;
        }
      } else {
        return false;
      }
    }
    return true;
  }

  private void processBetweenCondition() {
    final Expression key = ((BetweenCondition) condition).getFirst();
    if (!"key".equalsIgnoreCase(key.toString()))
      throw new CommandSemanticException("search for index for " + condition + " is not supported yet");

    if (!index.supportsOrderedIterations())
      throw rangeNotSupported(index);

    final Expression second = ((BetweenCondition) condition).getSecond();
    final Expression third = ((BetweenCondition) condition).getThird();

    // A bound no integral key equals moves onto the key that bounds the same keys, item by item for a composite key (#9021, #14522)
    final byte[] keyTypes = binaryKeyTypes();
    final Object[] fromKey = dateTimesAsEpochMillis(indexKeyOf(index, second.execute((Result) null, context)));
    final Object[] toKey = dateTimesAsEpochMillis(indexKeyOf(index, third.execute((Result) null, context)));
    if (namesNoKey(keyTypes, fromKey) || namesNoKey(keyTypes, toKey)) {
      cursor = null;
      return;
    }
    final RangeBound from = IntegralKeyBound.mapRangeBound(keyTypes, fromKey, true, true);
    final RangeBound to = IntegralKeyBound.mapRangeBound(keyTypes, toKey, false, true);

    if (from == null || to == null || IntegralKeyBound.isEmptyKeyRange(keyTypes, from.key(), to.key()))
      // no integral key lies between the bounds an inexact bound maps to (#9021)
      cursor = null;
    else if (!valuesConvertToIndexKeyTypes(from.key()) || !valuesConvertToIndexKeyTypes(to.key()))
      // A bound has no defined ordering against the index's declared key type: no indexed row can match (#5900).
      cursor = null;
    else if (isOrderAsc())
      cursor = index.range(true, from.key(), from.inclusive(), to.key(), to.inclusive());
    else
      cursor = index.range(false, to.key(), to.inclusive(), from.key(), from.inclusive());

    if (cursor != null)
      fetchNextEntry();
  }

  private void processBinaryCondition() {
    final BinaryCompareOperator operator = ((BinaryCondition) condition).getOperator();
    final Expression left = ((BinaryCondition) condition).getLeft();
    if (!"key".equalsIgnoreCase(left.toString())) {
      throw new CommandSemanticException("search for index for " + condition + " is not supported yet");
    }
    final Object rightValue = ((BinaryCondition) condition).getRight().execute((Result) null, context);
    cursor = createCursor(operator, rightValue, context);
    if (cursor != null) {
      fetchNextEntry();
    }
  }

//  private Collection toIndexKey(OIndexDefinition definition, Object rightValue) {
//    if (definition.getFields().size() == 1 && rightValue instanceof Collection) {
//      rightValue = ((Collection) rightValue).iterator().next();
//    }
//    if (rightValue instanceof List) {
//      rightValue = definition.createValue((List<?>) rightValue);
//    } else if (!(rightValue instanceof OCompositeKey)) {
//      rightValue = definition.createValue(rightValue);
//    }
//    if (!(rightValue instanceof Collection)) {
//      rightValue = Collections.singleton(rightValue);
//    }
//    return (Collection) rightValue;
//  }

  private Object[] toBetweenIndexKey(final Index definition, final Object rightValue) {
//    if (definition.getFields().size() == 1 && rightValue instanceof Collection) {
//      if (((Collection) rightValue).size() > 0) {
//        rightValue = ((Collection) rightValue).iterator().next();
//      } else {
//        rightValue = null;
//      }
//    }
//    rightValue = definition.createValue(rightValue);
//
//    if (definition.getFields().size() > 1 && !(rightValue instanceof Collection)) {
//      rightValue = Collections.singleton(rightValue);
//    }
//    return rightValue;
    throw new UnsupportedOperationException();
  }

  private IndexCursor createCursor(final BinaryCompareOperator operator, final Object value, final CommandContext context) {
    // TODO: WHAT TO DO WITH ASC ORDER?
    final boolean lower = operator instanceof GeOperator || operator instanceof GtOperator;
    final boolean upper = operator instanceof LeOperator || operator instanceof LtOperator;
    // refused before the bound is read, so the statement is refused whatever its value is. Any other operator than a range keeps
    // its own answer below (issue #14523)
    if ((lower || upper) && !index.supportsOrderedIterations())
      throw rangeNotSupported(index);

    final Object[] values = dateTimesAsEpochMillis(indexKeyOf(index, value));

    // A bound no integral key equals (issue #9021): an equality matches no key, and a range bound moves onto the key that bounds
    // the same keys, item by item for a composite key (issue #14522). Before the conversion check, which refuses a bound past the
    // range of the key type
    final byte[] keyTypes = binaryKeyTypes();
    if (namesNoKey(keyTypes, values))
      return null;
    if (!(lower || upper)) {
      if (IntegralKeyBound.hasInexactItem(keyTypes, values) || !valuesConvertToIndexKeyTypes(values))
        // no key equals it, or it has no defined ordering against the index's declared key type (#5900)
        return null;
      if (operator instanceof EqualsCompareOperator)
        return index.get(values);
      throw new CommandSemanticException("search for index for " + condition + " is not supported yet");
    }

    final RangeBound bound = IntegralKeyBound.mapRangeBound(keyTypes, values, lower,
        operator instanceof GeOperator || operator instanceof LeOperator);
    if (bound == null || !valuesConvertToIndexKeyTypes(bound.key()))
      // No key lies on the bounded side, or the bound has no defined ordering against the index's declared key type (e.g. a
      // non-numeric String bound on a numeric column): no indexed row can match, consistent with the row-scan operators (#5900).
      return null;
    // ascending from a lower bound, descending from an upper one
    return index.iterator(lower, bound.key(), bound.inclusive());
  }

  /**
   * The key a value of an index-target condition ({@code key = value}, a bound, an {@code IN} item) names: an array is the key,
   * and so is a list on a composite index, one item per indexed property. Any other value, a list on a single-property index
   * (a whole-value LIST key) included, is one key component. A list read as one component matched no composite key (issue #14522).
   * An empty list names no item, and stays one component, which no key equals.
   */
  static Object[] indexKeyOf(final Index index, final Object value) {
    if (value instanceof Object[] array)
      return array;
    if (value instanceof List<?> list && !list.isEmpty() && index.getPropertyNames().size() > 1)
      return list.toArray();
    return new Object[] { value };
  }

  /**
   * True when {@code key} has more items than the index has properties: it names no key of the index, as a condition or as a bound,
   * and the index's key conversion would read a key type past its last one. {@code keyTypes} are the binary key types of the index,
   * null when not known.
   */
  static boolean namesNoKey(final byte[] keyTypes, final Object[] key) {
    return keyTypes != null && key != null && key.length > keyTypes.length;
  }

  /**
   * A range on an index without ordered iterations (a HASH index) is the statement's error, as the index target without a
   * condition is, not a server error (issue #14523).
   */
  static CommandSemanticException rangeNotSupported(final Index index) {
    // the condition is not quoted: a SELECT holds it with its literals already replaced by internal parameters
    return new CommandSemanticException("Index " + index.getName() + " (" + index.getType()
        + ") does not support a range condition on key (>, >=, <, <=, BETWEEN): it has no ordered iterations");
  }

  /**
   * Best-effort check that every non-null value converts to the index's declared key type, mirroring exactly what
   * the index's own key conversion does internally ({@code Type.convert} against
   * {@code BinaryTypes.getClassFromType(...)}, e.g. {@code LSMTreeIndexAbstract.convertKeys()}). Run BEFORE calling
   * into the index so a genuine type mismatch is what gets treated as "no match" here - catching whatever
   * {@code IllegalArgumentException} the index call happens to throw would also silently swallow unrelated causes
   * (a NULL-strategy violation, a non-range-capable composite sub-index) as the same "no rows" outcome.
   */
  private boolean valuesConvertToIndexKeyTypes(final Object[] values) {
    if (values == null || !(index instanceof IndexInternal internalIndex))
      return true;

    final byte[] keyTypes = internalIndex.getBinaryKeyTypes();
    final Database database = context.getDatabase();
    // Bounded by the shorter array rather than requiring equal lengths: convertKeys() itself assumes
    // values.length <= keyTypes.length (it indexes keyTypes[i] unguarded for every key), so a partial-key
    // lookup is expected to supply no more values than the index has key types for.
    for (int i = 0; i < values.length && i < keyTypes.length; i++)
      // Also a value the conversion leaves as it was or answers null for (a LocalDate for a BOOLEAN key, a List for an INTEGER one):
      // no key either, and a range reads a null bound as "no bound" (issue #10541)
      if (!Type.canBeIndexLookupKey(database, values[i], keyTypes[i]))
        return false;
    return true;
  }

  protected boolean isOrderAsc() {
    return orderAsc;
  }

  private static PCollection indexKeyFrom(final AndBlock keyCondition, final BinaryCondition additional) {
    PCollection result = new PCollection();
    for (BooleanExpression exp : keyCondition.getSubBlocks()) {
      Expression res = exp.resolveKeyFrom(additional);
      if (res != null) {
        result.add(res);
      }
    }
    return result;
  }

  private static PCollection indexKeyTo(final AndBlock keyCondition, final BinaryCondition additional) {
    PCollection result = new PCollection();
    for (BooleanExpression exp : keyCondition.getSubBlocks()) {
      Expression res = exp.resolveKeyTo(additional);
      if (res != null) {
        result.add(res);
      }
    }
    return result;
  }

  private boolean indexKeyFromIncluded(final AndBlock keyCondition, final BinaryCondition additional) {
    final BooleanExpression exp = keyCondition.getSubBlocks().get(keyCondition.getSubBlocks().size() - 1);
    return exp.isKeyFromIncluded(additional);
  }

  private boolean indexKeyToIncluded(final AndBlock keyCondition, final BinaryCondition additional) {
    final BooleanExpression exp =
        keyCondition.getSubBlocks().get(keyCondition.getSubBlocks().size() - 1);
    return exp.isKeyToIncluded(additional);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    String result = ExecutionStepInternal.getIndent(depth, indent) + "+ FETCH FROM INDEX " + indexName;
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")";
    if (condition != null) {
      result += "\n" + ExecutionStepInternal.getIndent(depth, indent) + "  " + condition + (additionalRangeCondition == null ?
          "" :
          " and " + additionalRangeCondition);
    }
    if (rangeChoice != null)
      result += "\n" + ExecutionStepInternal.getIndent(depth, indent) + "  " + rangeChoice.describe();

    return result;
  }

  /** The index and the condition this step searches it for, on one line: how an {@link IndexIntersection} names its searches. */
  String describeSearch() {
    if (condition == null)
      return indexName;
    return indexName + " " + condition + (additionalRangeCondition == null ? "" : " and " + additionalRangeCondition);
  }

  /**
   * Restarts the step: {@code inited} goes back to false and {@code init()} rebuilds the whole cursor set from scratch
   * (that is what {@code UpdateExecutionPlan.reset()} relies on - it re-runs the plan straight after). So the cursors of
   * the previous run must be RELEASED here, not just dropped (#5635):
   * <ul>
   *   <li>a {@code LSMTreeIndexUnderlyingCompactedSeriesCursor} stays registered with its file, and
   *       {@code LSMTreeIndex.dropRetiredCompactedIndexes} skips a retired file that still has one - for the lifetime of
   *       the database, since nothing else will ever close it;</li>
   *   <li>{@code nextCursors} was not even cleared, so the pending cursors of the previous run survived into the new one
   *       and {@code init()} appended to them: the restarted scan replayed the OLD, partly consumed cursors before
   *       reaching the ones it had just opened.</li>
   * </ul>
   * Not propagated to {@code prev}: {@code SelectExecutionPlan.reset()} walks every step itself, so a step that reset
   * its predecessor would reset it twice.
   */
  @Override
  public void reset() {
    releaseCursors();

    index = null;
    condition = condition == null ? null : condition.copy();
    additionalRangeCondition = additionalRangeCondition == null ? null : additionalRangeCondition.copy();

    cost = 0;
    count = 0;

    inited = false;
    indexUnique = false;
    verifyKeys = false;
    floatingKeys = FLOATING_KEYS_UNKNOWN;
    widenedEntries = null;
    soughtNumbers = null;
    seekBounds = null;
    rejectedGuard = null;
    rejectedEntries = 0;
    keyRow = null;
    keyPropertyNames = null;
    checkedKey = NOT_CHECKED;
    checkedLookupKey = null;
    fullTextCheck = null;
    pointLookup = null;
    customIterator = null;
    nextEntry = null;
    nextEntryScore = 0f;
    resumeKey = null;
    listedSeeks = null;
  }

  @Override
  public boolean canBeCached() {
    return true;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    // `index` is null between a reset() and the next init(): an IndexIntersection copies the search of a plan run again (#13289)
    RangeIndex current = index;
    if (current == null)
      try {
        current = (RangeIndex) context.getDatabase().getSchema().getIndexByName(indexName);
      } catch (final SchemaException e) {
        throw new StaleIndexException("Index '" + indexName + "' was dropped while it was being read", e);
      }
    final FetchFromIndexStep copy = new FetchFromIndexStep(current, this.condition == null ? null : this.condition.copy(),
        this.additionalRangeCondition == null ? null : this.additionalRangeCondition.copy(), this.orderAsc, this.entriesAreRows,
        context);
    copy.rangeChoice = this.rangeChoice;
    return copy;
  }

  @Override
  public boolean isStillValid(final CommandContext context) {
    return rangeChoice == null || rangeChoice.holdsFor(context);
  }
}
