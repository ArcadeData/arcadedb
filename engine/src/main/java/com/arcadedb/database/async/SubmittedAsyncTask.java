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
package com.arcadedb.database.async;

import com.arcadedb.database.CallerUser;
import com.arcadedb.database.DatabaseInternal;

import java.util.function.BooleanSupplier;

/**
 * A task that is not one of the engine's own ({@link DatabaseAsyncAbstractTask}), scheduled by a thread a user is bound to. The task
 * has no place to keep that user, so this one keeps it, and every method of the task runs as that user, not only its
 * {@code execute()}: all of them are the submitter's code.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class SubmittedAsyncTask extends DatabaseAsyncAbstractTask {
  private final DatabaseInternal  database;
  private final DatabaseAsyncTask task;

  SubmittedAsyncTask(final DatabaseInternal database, final DatabaseAsyncTask task) {
    this.database = database;
    this.task = task;
  }

  /** The worker has already bound the submitter, as for every task. */
  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    task.execute(async, database);
  }

  @Override
  public void completed() {
    CallerUser.runAs(database, getSubmitter(), task::completed);
  }

  @Override
  public boolean requiresActiveTx() {
    return ask(task::requiresActiveTx);
  }

  @Override
  public boolean writesToSharedBatch() {
    return ask(task::writesToSharedBatch);
  }

  /** The executor binds the submitter around it, as for every task. */
  @Override
  public void notifyBatchAbandoned(final Throwable cause) {
    task.notifyBatchAbandoned(cause);
  }

  private boolean ask(final BooleanSupplier question) {
    final boolean[] answer = new boolean[1];
    CallerUser.runAs(database, getSubmitter(), () -> answer[0] = question.getAsBoolean());
    return answer[0];
  }

  /** Names the class only: the toString() of the task is the submitter's code too. */
  @Override
  public String toString() {
    return "Submitted(" + task.getClass().getName() + ")";
  }
}
