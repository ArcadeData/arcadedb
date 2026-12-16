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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher.procedures.periodic;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.List;
import java.util.stream.Stream;

/**
 * {@code apoc.periodic.cancel(name)} (issue #14009): cancels the job and forgets it, and answers it; nothing when no job of the calling user has this name. A run that is
 * already under way is not interrupted, as in APOC.
 */
public class PeriodicCancel implements CypherProcedure {
  public static final String NAME = "periodic.cancel";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "Cancels the given background job";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("name", "delay", "rate", "done", "cancelled");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    if (!(args[0] instanceof String name))
      throw new CommandSemanticException(NAME + "(): the name must be a string, got " + (args[0] == null ? "null" : args[0].getClass().getSimpleName()));
    final PeriodicJobs.Job job = PeriodicJobs.cancel((DatabaseInternal) context.getDatabase(), name);
    return job == null ? Stream.empty() : Stream.of(job.toResult());
  }
}
