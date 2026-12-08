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
package com.arcadedb.server.ha.raft;

import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The life of the marker a schema session of one database leaves on disk (issue #14592, see
 * {@link AppliedIndexFile#openSchemaSession}): what a start reads to tell that the previous run ended while the copy disagreed
 * with the log.
 * <p>
 * The copy disagrees with the log in three stretches, and the marker stands for all of them:
 * <ul>
 * <li>while a rename moves its files, which it does before it opens the session that publishes them (issue #14585);</li>
 * <li>while a session runs: its callback changes the files and the schema before its entry is published;</li>
 * <li>after it, for as long as {@code schema.json} is unsaved: a DDL run inside a transaction postpones the save to the end of
 * that transaction (issue #8635), which is after the entry is published.</li>
 * </ul>
 * There is one marker per database and the threads that touch it are not one: the session's, and every thread that ends a
 * transaction and so may write the schema. The rule that keeps them from undoing each other is that <b>nothing but the end of a
 * session removes the marker while a session is open</b>: a commit that drains ahead of a session that has just written its marker
 * (issue #12098) saves the schema an earlier session left unsaved, and must not take the marker of the new one with it. The
 * sessions of a database are exclusive, so one flag says whether one is open. Renames are not, so they are counted, and the
 * end of a session leaves the marker to a rename still moving files.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class SchemaSessionMarker {
  private final String                     databaseName;
  private final Supplier<AppliedIndexFile> files;
  /** Guarded by this instance's monitor. */
  private       boolean                    sessionOpen;
  /** Renames between their first file move and their end. Guarded by this instance's monitor. */
  private       int                        renames;
  /** Written under this instance's monitor, read without it by {@link #schemaSaved}, which every leader commit calls. */
  private volatile boolean                 onDisk;

  /**
   * @param files where the marker is written, or {@code null} from it while the Raft server is not wired yet: a session then
   *              runs without a marker
   */
  SchemaSessionMarker(final String databaseName, final Supplier<AppliedIndexFile> files) {
    this.databaseName = databaseName;
    this.files = files;
  }

  /** A session starts: the marker is written before its callback changes anything. A marker already standing is kept. */
  synchronized void sessionOpened() {
    sessionOpen = true;
    write();
  }

  /** A rename is about to move its first file. */
  synchronized void fileRenamesStarted() {
    // Counted once written: a write that threw would leave the count up, as its caller never ends a rename it could not start
    write();
    renames++;
  }

  /** The rename ended, published or undone. The marker goes on the terms of {@link #sessionEnded}. */
  synchronized void fileRenamesEnded(final BooleanSupplier stillOwed) {
    renames--;
    if (!sessionOpen)
      removeUnlessOwed(stillOwed);
  }

  /**
   * The session ended, however it did. The marker goes unless {@code stillOwed} says the copy still disagrees with the log, which
   * is read here, under the monitor, so that a save that completes right after finds the session closed and removes it.
   */
  synchronized void sessionEnded(final BooleanSupplier stillOwed) {
    sessionOpen = false;
    removeUnlessOwed(stillOwed);
  }

  /**
   * The schema may have been written: at the end of a transaction (commit or rollback) or at the close. Costs one volatile read
   * when no marker stands, which is every call but the ones that follow a DDL run inside a transaction.
   */
  void schemaSaved(final BooleanSupplier stillOwed) {
    if (!onDisk)
      return;
    synchronized (this) {
      // The marker of an open session is that session's to remove
      if (!sessionOpen)
        removeUnlessOwed(stillOwed);
    }
  }

  /** Whether a marker this instance wrote is still on disk. */
  boolean isOnDisk() {
    return onDisk;
  }

  private void write() {
    final AppliedIndexFile file = files.get();
    if (file != null && file.openSchemaSession(databaseName))
      onDisk = true;
  }

  private void removeUnlessOwed(final BooleanSupplier stillOwed) {
    if (!onDisk || renames > 0 || stillOwed.getAsBoolean())
      return;
    final AppliedIndexFile file = files.get();
    // A marker that could not be removed is tried again at the next save
    if (file != null && file.closeSchemaSession(databaseName))
      onDisk = false;
  }
}
