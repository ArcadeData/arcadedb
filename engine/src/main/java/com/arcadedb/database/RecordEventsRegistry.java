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

import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.schema.MaterializedViewChangeListener;
import com.arcadedb.schema.trigger.TriggerListenerAdapter;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

public class RecordEventsRegistry implements RecordEvents {
  private final List<BeforeRecordCreateListener> beforeCreateListeners = new CopyOnWriteArrayList<>();
  private final List<BeforeRecordReadListener>   beforeReadListeners   = new CopyOnWriteArrayList<>();
  private final List<BeforeRecordUpdateListener> beforeUpdateListeners = new CopyOnWriteArrayList<>();
  private final List<BeforeRecordDeleteListener> beforeDeleteListeners = new CopyOnWriteArrayList<>();
  private final List<AfterRecordCreateListener>  afterCreateListeners  = new CopyOnWriteArrayList<>();
  private final List<AfterRecordReadListener>    afterReadListeners    = new CopyOnWriteArrayList<>();
  private final List<AfterRecordUpdateListener>  afterUpdateListeners  = new CopyOnWriteArrayList<>();
  private final List<AfterRecordDeleteListener>  afterDeleteListeners  = new CopyOnWriteArrayList<>();
  private final Object                           changeLock            = new Object();
  /**
   * The BEFORE READ listeners of a whole database: the ones of its own registry and of the registry of every type of its
   * schema, which all share this one counter (issue #9997). A read asks it before finding the type of the record it is
   * about to hand out, a checked {@code getSchema()} and a bucket-to-type lookup per record, and skips both while it is
   * zero. Exact, not sticky: an unregistered listener, a dropped type and a type a schema reload replaced all give their
   * count back, so a database returns to the fast path once its last listener is gone.
   */
  private final AtomicInteger                    databaseBeforeReadListeners;
  // Guarded by changeLock. Set when this registry's type left the schema: its listeners are no longer counted
  private       boolean                          detached;
  /**
   * The BEFORE UPDATE listeners that may write the record they are handed: every one but the engine's own, which only read it
   * (see {@link #mayWriteTheRecord(BeforeRecordUpdateListener)}). Written under changeLock, read without it. Issue #14976.
   */
  private volatile int                           recordWritingBeforeUpdateListeners;

  /** The registry of a database: the root of the count its types' registries share. */
  public RecordEventsRegistry() {
    this(new AtomicInteger());
  }

  private RecordEventsRegistry(final AtomicInteger databaseBeforeReadListeners) {
    this.databaseBeforeReadListeners = databaseBeforeReadListeners;
  }

  /**
   * A registry for a type of this database, whose BEFORE READ listeners are counted in the database's total. The contract
   * that keeps the total exact: whoever retires the type (a drop, a schema reload replacing it) calls
   * {@link #detachFromDatabase()} on its registry, unless the type that replaces it takes the registry over (issue #16329). A registry
   * discarded without it keeps its listeners counted, which can only keep the database on the dispatch path, never skip a listener.
   */
  public RecordEventsRegistry newTypeRegistry() {
    return new RecordEventsRegistry(databaseBeforeReadListeners);
  }

  /**
   * Whether a BEFORE READ listener is registered on the database this registry belongs to, or on any of its types: false
   * means no read of the database has anyone to tell. One volatile read.
   */
  public boolean hasBeforeReadListenersInDatabase() {
    return databaseBeforeReadListeners.get() > 0;
  }

  /**
   * Called when the type owning this registry leaves the schema (dropped, or replaced by a schema reload): no read reaches
   * its listeners any more, so they stop counting in the database's total. The listeners themselves are left in place, and
   * a listener registered afterwards through a reference to the retired type is not counted either: no read reaches it.
   */
  public void detachFromDatabase() {
    synchronized (changeLock) {
      if (detached)
        return;
      detached = true;
      if (!beforeReadListeners.isEmpty())
        databaseBeforeReadListeners.addAndGet(-beforeReadListeners.size());
    }
  }

  /**
   * Appends the listener, or, for the listener of a trigger, inserts it before the first trigger listener with a greater trigger
   * name: the triggers of one event on one type fire in alphabetical order by name (issue #14382), whatever the order they were
   * created or loaded from the schema in. The order is {@link String#compareTo(String)}: by Unicode code point, so case sensitive
   * ("Z1" fires before "a1"), the same byte order PostgreSQL fires its triggers in. Any other listener (one an application
   * registers through the API, the engine's own) keeps its registration order. Called under {@code changeLock}; linear in the
   * listeners of the event, as the copy-on-write insert already is.
   */
  private static <L> void addInOrder(final List<L> listeners, final L listener) {
    if (listener instanceof TriggerListenerAdapter trigger) {
      final String name = trigger.getTrigger().getName();
      for (int i = 0; i < listeners.size(); i++)
        if (listeners.get(i) instanceof TriggerListenerAdapter other && other.getTrigger().getName().compareTo(name) > 0) {
          listeners.add(i, listener);
          return;
        }
    }
    listeners.add(listener);
  }

  @Override
  public RecordEventsRegistry registerListener(final BeforeRecordCreateListener listener) {
    synchronized (changeLock) {
      if (!beforeCreateListeners.contains(listener))
        addInOrder(beforeCreateListeners, listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final BeforeRecordReadListener listener) {
    synchronized (changeLock) {
      if (!beforeReadListeners.contains(listener)) {
        // COUNTED BEFORE IT IS VISIBLE: A READ THAT FINDS THE COUNT AT ZERO HAS NO LISTENER TO MISS
        if (!detached)
          databaseBeforeReadListeners.incrementAndGet();
        addInOrder(beforeReadListeners, listener);
      }
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final BeforeRecordUpdateListener listener) {
    synchronized (changeLock) {
      if (!beforeUpdateListeners.contains(listener)) {
        // COUNTED BEFORE IT IS VISIBLE: AN UPDATE THAT FINDS THE COUNT AT ZERO HAS NO LISTENER'S WRITE TO VALIDATE
        if (mayWriteTheRecord(listener))
          ++recordWritingBeforeUpdateListeners;
        addInOrder(beforeUpdateListeners, listener);
      }
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final BeforeRecordDeleteListener listener) {
    synchronized (changeLock) {
      if (!beforeDeleteListeners.contains(listener))
        addInOrder(beforeDeleteListeners, listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final AfterRecordCreateListener listener) {
    synchronized (changeLock) {
      if (!afterCreateListeners.contains(listener))
        addInOrder(afterCreateListeners, listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final AfterRecordReadListener listener) {
    synchronized (changeLock) {
      if (!afterReadListeners.contains(listener))
        addInOrder(afterReadListeners, listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final AfterRecordUpdateListener listener) {
    synchronized (changeLock) {
      if (!afterUpdateListeners.contains(listener))
        addInOrder(afterUpdateListeners, listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry registerListener(final AfterRecordDeleteListener listener) {
    synchronized (changeLock) {
      if (!afterDeleteListeners.contains(listener))
        addInOrder(afterDeleteListeners, listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry unregisterListener(final BeforeRecordReadListener listener) {
    synchronized (changeLock) {
      if (beforeReadListeners.remove(listener) && !detached)
        databaseBeforeReadListeners.decrementAndGet();
    }
    return this;
  }

  @Override
  public RecordEventsRegistry unregisterListener(final BeforeRecordCreateListener listener) {
    synchronized (changeLock) {
      beforeCreateListeners.remove(listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry unregisterListener(final BeforeRecordUpdateListener listener) {
    synchronized (changeLock) {
      if (beforeUpdateListeners.remove(listener) && mayWriteTheRecord(listener))
        --recordWritingBeforeUpdateListeners;
    }
    return this;
  }

  @Override
  public RecordEventsRegistry unregisterListener(final BeforeRecordDeleteListener listener) {
    synchronized (changeLock) {
      beforeDeleteListeners.remove(listener);
    }
    return this;
  }

  @Override
  public synchronized RecordEventsRegistry unregisterListener(final AfterRecordCreateListener listener) {
    synchronized (changeLock) {
      afterCreateListeners.remove(listener);
    }
    return this;
  }

  @Override
  public synchronized RecordEventsRegistry unregisterListener(final AfterRecordReadListener listener) {
    synchronized (changeLock) {
      afterReadListeners.remove(listener);
    }
    return this;
  }

  @Override
  public synchronized RecordEventsRegistry unregisterListener(final AfterRecordUpdateListener listener) {
    synchronized (changeLock) {
      afterUpdateListeners.remove(listener);
    }
    return this;
  }

  @Override
  public RecordEventsRegistry unregisterListener(final AfterRecordDeleteListener listener) {
    synchronized (changeLock) {
      afterDeleteListeners.remove(listener);
    }
    return this;
  }

  /**
   * Whether the listeners are told about the record: they are promised "documents, vertices and edges", not the records the
   * engine keeps for itself while it links an edge (issue #14358).
   */
  private static boolean isListenedRecord(final Record record) {
    return record instanceof Document;
  }

  public boolean onBeforeCreate(final Record record) {
    if (beforeCreateListeners.isEmpty() || !isListenedRecord(record))
      return true;

    for (BeforeRecordCreateListener listener : beforeCreateListeners)
      if (!listener.onBeforeCreate(record))
        return false;

    return true;
  }

  /**
   * Whether anything is listening, so a caller can skip the re-entrancy bookkeeping around the dispatch entirely
   * when nothing would fire. O(1) on the copy-on-write list, and the overwhelmingly common answer is false.
   */
  public boolean hasBeforeReadListeners() {
    return !beforeReadListeners.isEmpty();
  }

  /** See {@link #hasBeforeReadListeners()}. */
  public boolean hasAfterReadListeners() {
    return !afterReadListeners.isEmpty();
  }

  /** See {@link #hasBeforeReadListeners()}. */
  public boolean hasBeforeCreateListeners() {
    return !beforeCreateListeners.isEmpty();
  }

  /** See {@link #hasBeforeReadListeners()}. */
  public boolean hasAfterCreateListeners() {
    return !afterCreateListeners.isEmpty();
  }

  /** See {@link #hasBeforeReadListeners()}. */
  public boolean hasBeforeUpdateListeners() {
    return !beforeUpdateListeners.isEmpty();
  }

  /**
   * Whether a BEFORE UPDATE listener that may write the record is registered: what it wrote has to be validated before it is
   * stored (issue #14976). False while the only listeners are the engine's own read-only ones, so the source types of a grouped
   * materialized view do not validate every update twice. One volatile read.
   */
  public boolean hasRecordWritingBeforeUpdateListeners() {
    return recordWritingBeforeUpdateListeners > 0;
  }

  /**
   * False only for a listener of the engine known to leave the record it is handed as it is: the capture of a materialized view
   * reads the state before the update and nothing else. Any other listener, a trigger or one registered through the API, is
   * arbitrary code and counts as a writer.
   */
  private static boolean mayWriteTheRecord(final BeforeRecordUpdateListener listener) {
    return !(listener instanceof MaterializedViewChangeListener);
  }

  /** See {@link #hasBeforeReadListeners()}. */
  public boolean hasAfterUpdateListeners() {
    return !afterUpdateListeners.isEmpty();
  }

  public boolean onBeforeRead(final RID rid) {
    if (beforeReadListeners.isEmpty())
      return true;

    for (BeforeRecordReadListener listener : beforeReadListeners)
      if (!listener.onBeforeRead(rid))
        return false;

    return true;
  }

  public boolean onBeforeUpdate(final Record record) {
    if (beforeUpdateListeners.isEmpty() || !isListenedRecord(record))
      return true;

    for (BeforeRecordUpdateListener listener : beforeUpdateListeners)
      if (!listener.onBeforeUpdate(record))
        return false;

    return true;
  }

  /**
   * Hands a record about to be updated to the captures of the materialized views, and to no other listener. They take the state before
   * the update for the transaction it is part of, and skip one made with none active: an update that opens its own transaction does so
   * after the BEFORE UPDATE listeners ran (issue #16240). One that already took the record ignores it.
   */
  public void captureBeforeUpdate(final Record record) {
    for (final BeforeRecordUpdateListener listener : beforeUpdateListeners)
      if (listener instanceof MaterializedViewChangeListener view)
        view.onBeforeUpdate(record);
  }

  public boolean onBeforeDelete(final Record record) {
    if (beforeDeleteListeners.isEmpty() || !isListenedRecord(record))
      return true;

    for (BeforeRecordDeleteListener listener : beforeDeleteListeners)
      if (!listener.onBeforeDelete(record))
        return false;

    return true;
  }

  public void onAfterCreate(final Record record) {
    if (afterCreateListeners.isEmpty() || !isListenedRecord(record))
      return;

    for (AfterRecordCreateListener listener : afterCreateListeners)
      listener.onAfterCreate(record);
  }

  public Record onAfterRead(Record record) {
    if (afterReadListeners.isEmpty() || !isListenedRecord(record))
      return record;

    for (AfterRecordReadListener listener : afterReadListeners) {
      record = listener.onAfterRead(record);
      if (record == null) return null;
    }
    return record;
  }

  public void onAfterUpdate(final Record record) {
    if (afterUpdateListeners.isEmpty() || !isListenedRecord(record))
      return;

    for (AfterRecordUpdateListener listener : afterUpdateListeners)
      listener.onAfterUpdate(record);
  }

  public void onAfterDelete(final Record record) {
    if (afterDeleteListeners.isEmpty() || !isListenedRecord(record))
      return;

    for (AfterRecordDeleteListener listener : afterDeleteListeners)
      listener.onAfterDelete(record);
  }
}
