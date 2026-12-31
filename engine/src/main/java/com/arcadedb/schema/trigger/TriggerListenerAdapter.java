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
package com.arcadedb.schema.trigger;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.IndexMaintenanceReads;
import com.arcadedb.database.LinkedCommit;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.schema.Trigger;
import com.arcadedb.security.SecurityDatabaseUser;

/**
 * Adapter that bridges Trigger instances to the event listener system.
 * Implements all 8 listener interfaces and delegates to the appropriate TriggerExecutor.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TriggerListenerAdapter implements
    BeforeRecordCreateListener, BeforeRecordReadListener, BeforeRecordUpdateListener, BeforeRecordDeleteListener,
    AfterRecordCreateListener, AfterRecordReadListener, AfterRecordUpdateListener, AfterRecordDeleteListener {

  private final Trigger trigger;
  private final TriggerExecutor executor;
  private final Database database;

  public TriggerListenerAdapter(final Database database, final Trigger trigger, final TriggerExecutor executor) {
    this.database = database;
    this.trigger = trigger;
    this.executor = executor;
  }

  public Trigger getTrigger() {
    return trigger;
  }

  public void cleanup() {
    if (executor != null) {
      executor.close();
    }
  }

  private boolean execute(final Record record, final Record oldRecord) {
    return execute(record, oldRecord, null);
  }

  /**
   * Runs the body, as the user of the thread. The writes of a commit over linked databases are made with no user bound (issue #15819): the
   * body runs with the rights of the one who commits all the same, or not at all when it is not known who that was.
   */
  private boolean execute(final Record record, final Record oldRecord, final RID beforeRead) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final LinkedCommit.TriggerUser user = context != null ? context.getTriggerUser() : null;
    if (user == null)
      return executeBody(record, oldRecord, beforeRead);
    if (!user.known())
      return true;
    final SecurityDatabaseUser previous = context.getCurrentUser();
    if (previous == null)
      context.setCurrentUser(user.user());
    try {
      return executeBody(record, oldRecord, beforeRead);
    } finally {
      context.setCurrentUser(previous);
    }
  }

  private boolean executeBody(final Record record, final Record oldRecord, final RID beforeRead) {
    return beforeRead != null ? executor.executeBeforeRead(database, beforeRead) : executor.execute(database, record, oldRecord);
  }

  @Override
  public boolean onBeforeCreate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.CREATE &&
        matchesType(record)) {
      return execute(record, null);
    }
    return true;
  }

  /**
   * The one timing that is handed a RID rather than a record, and that cannot be worked around.
   * <p>
   * This hook fires from the top of {@code LocalBucket.getRecordInternal}, i.e. from inside the read, before the
   * record exists. It used to call {@code rid.asDocument()} to get one - which re-entered that same read, fired this
   * hook again, and recursed until the stack ran out: creating {@code BEFORE READ} trigger made every read of its
   * type fail with a {@code StackOverflowError} wrapped in {@code DatabaseOperationException}. The DDL succeeded, so
   * the type simply became unreadable.
   * <p>
   * The trigger is therefore given the identity alone. It can veto by returning false (the bucket surfaces that as
   * {@code RecordNotFoundException}), but it cannot see content - a trigger that needs content wants
   * {@code AFTER READ}, which receives the materialised record.
   * <p>
   * No {@link #matchesType} call, and its absence is deliberate rather than an oversight: it is not skipped, it is
   * ALREADY DONE. {@code LocalSchema.registerTriggerListener} registers this adapter on the trigger registry of its TYPE,
   * and {@code getRecordInternal} resolves the type from the RID's bucket id and fires the registries of that type's
   * lineage only (the type and its super types, issue #10207) - so a listener never sees a RID of a record that is not an
   * instance of its type. Re-checking it here is what forced the record to be loaded in the first place.
   */
  @Override
  public boolean onBeforeRead(final RID rid) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.READ &&
        !IndexMaintenanceReads.isRunning(database)) {
      return execute(null, null, rid);
    }
    return true;
  }

  @Override
  public boolean onBeforeUpdate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.UPDATE &&
        matchesType(record)) {
      // Nothing is written yet: the record still holds the content it was read as
      return execute(record, contentBeforeUpdateOf(record, false));
    }
    return true;
  }

  @Override
  public boolean onBeforeDelete(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.DELETE &&
        matchesType(record)) {
      return execute(record, null);
    }
    return true;
  }

  @Override
  public void onAfterCreate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.CREATE &&
        matchesType(record)) {
      execute(record, null);
    }
  }

  @Override
  public Record onAfterRead(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.READ &&
        !IndexMaintenanceReads.isRunning(database) &&
        matchesType(record)) {
      execute(record, null);
    }
    return record;
  }

  @Override
  public void onAfterUpdate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.UPDATE &&
        matchesType(record)) {
      execute(record, contentBeforeUpdateOf(record, true));
    }
  }

  @Override
  public void onAfterDelete(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.DELETE &&
        matchesType(record)) {
      execute(record, null);
    }
  }

  /**
   * The {@code oldRecord} an UPDATE trigger is given: the document the update replaces, as the record was read, before the update
   * assigned anything to it. Null for a record that holds no content to compare with.
   * <p>
   * The update of a transaction is written at its commit, so until then the record keeps the content it was read as, whatever the
   * statement has assigned to it: for a record updated more than once in a transaction that is the content stored before the
   * transaction, every time. An update written at once (no transaction, an asynchronous update that keeps its record) hands the
   * record its new content before the AFTER listeners run, and the update announces the content it replaced instead.
   *
   * @param afterWrite true for an AFTER trigger, which runs after the write
   */
  private Record contentBeforeUpdateOf(final Record record, final boolean afterWrite) {
    if (!(record instanceof BaseRecord base) || !(record instanceof Document document) || !(database instanceof DatabaseInternal internal))
      return null;

    // The record's buffer, not its stored image (getStoredBuffer()): oldRecord is read the way record is. The two differ only for
    // content an after-read listener rewrote, where the buffer is what the record answers and the stored image is what the bucket holds
    Binary content = base.getBuffer();
    if (afterWrite) {
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      final DatabaseContext.ContentBeforeUpdate announced = context != null ? context.getContentBeforeUpdate() : null;
      // The announced content answers even when it is none: the buffer now is the one the write has just given the record
      if (announced != null && announced.record() == record)
        content = announced.content();
    }
    if (content == null)
      return null;

    // A view with its own position: reading the old record never moves the position the record itself reads its buffer from
    return internal.getRecordFactory()
        .newImmutableRecord(database, document.getType(), record.getIdentity(), content.slice(), null);
  }

  /**
   * Whether the record is an instance of the trigger's type: of the type itself or of any of its subtypes, the records
   * {@code SELECT FROM <type>} returns (issue #10207). The dispatch already fires this adapter only for the records of its
   * type's lineage, so this is the defensive check for a record that reached it some other way.
   */
  private boolean matchesType(final Record record) {
    return record instanceof Document document && document.getType().instanceOf(trigger.getTypeName());
  }
}
