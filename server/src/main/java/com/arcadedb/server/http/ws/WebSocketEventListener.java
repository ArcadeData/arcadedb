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
package com.arcadedb.server.http.ws;

import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.log.LogManager;

import java.util.logging.Level;

/**
 * The onAfterRead has not been implemented because it could dramatically slow down the entire database.
 */
public class WebSocketEventListener implements AfterRecordCreateListener, AfterRecordUpdateListener, AfterRecordDeleteListener {

  private final DatabaseEventWatcherThread watcherThread;

  public WebSocketEventListener(final DatabaseEventWatcherThread watcherThread) {
    this.watcherThread = watcherThread;
  }

  @Override
  public void onAfterCreate(final Record record) {
    push(ChangeEvent.TYPE.CREATE, record);
  }

  @Override
  public void onAfterUpdate(final Record record) {
    push(ChangeEvent.TYPE.UPDATE, record);
  }

  @Override
  public void onAfterDelete(final Record record) {
    push(ChangeEvent.TYPE.DELETE, record);
  }

  private void push(final ChangeEvent.TYPE type, final Record record) {
    // Only documents, vertices and edges are part of the change stream. Internal records (e.g. edge segments holding
    // a vertex's edge pointers) are not Documents: queuing them would both pollute the bounded event queue and crash
    // the watcher thread later via Record.asDocument() (issue #4479).
    if (!(record instanceof Document document))
      return;
    final Record snapshot = snapshotOf(document);
    if (snapshot != null)
      this.watcherThread.push(new ChangeEvent(type, snapshot));
  }

  /**
   * An immutable image of the whole stored content of {@code document}, taken on the writer's thread. The writer's own instance
   * cannot be queued: the writer's read mask hides from it properties every subscriber is judged on with its own rules, and the
   * writer may change the instance again before the watcher thread gets to it.
   *
   * @return null when the content cannot be captured: the change is withheld rather than sent partial or as the live object
   */
  private Record snapshotOf(final Document document) {
    try {
      if (document instanceof ImmutableDocument immutable && !immutable.loadContent())
        return null;
      final DatabaseInternal db = (DatabaseInternal) document.getDatabase();
      final Binary content = db.getSerializer().serializeForRead(db, document).getNotReusable();
      content.position(0);
      return db.getRecordFactory().newImmutableRecord(document.getDatabase(), document.getType(), document.getIdentity(), content, null);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING, "Error while capturing a change event of type '%s', it is not sent", e,
          document.getTypeName());
      return null;
    }
  }
}
