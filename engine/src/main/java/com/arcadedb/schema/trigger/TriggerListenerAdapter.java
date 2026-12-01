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
import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.LocalDatabase;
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

  @Override
  public boolean onBeforeCreate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.CREATE &&
        matchesType(record)) {
      return executor.execute(database, record, null);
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
        trigger.getEvent() == Trigger.TriggerEvent.READ) {
      return executor.executeBeforeRead(database, rid);
    }
    return true;
  }

  @Override
  public boolean onBeforeUpdate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.UPDATE &&
        matchesType(record)) {
      return executor.execute(database, record, storedImageOf(record));
    }
    return true;
  }

  @Override
  public boolean onBeforeDelete(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.BEFORE &&
        trigger.getEvent() == Trigger.TriggerEvent.DELETE &&
        matchesType(record)) {
      return executor.execute(database, record, null);
    }
    return true;
  }

  @Override
  public void onAfterCreate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.CREATE &&
        matchesType(record)) {
      executor.execute(database, record, null);
    }
  }

  @Override
  public Record onAfterRead(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.READ &&
        matchesType(record)) {
      executor.execute(database, record, null);
    }
    return record;
  }

  @Override
  public void onAfterUpdate(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.UPDATE &&
        matchesType(record)) {
      executor.execute(database, record, storedImageOf(record));
    }
  }

  @Override
  public void onAfterDelete(final Record record) {
    if (trigger.getTiming() == Trigger.TriggerTiming.AFTER &&
        trigger.getEvent() == Trigger.TriggerEvent.DELETE &&
        matchesType(record)) {
      executor.execute(database, record, null);
    }
  }

  /**
   * The record as it is stored, the {@code oldRecord} an UPDATE trigger is given: the document the update replaces. The update of a
   * transaction is written at its commit, so until then the record keeps the image it was read as, whatever the statement has
   * assigned to it. Null for a record this transaction created, which has no stored image to replace.
   */
  private Record storedImageOf(final Record record) {
    if (database instanceof LocalDatabase local && record instanceof BaseRecord base && base.getStoredBuffer() != null)
      return local.getOriginalDocument(record);
    return null;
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
