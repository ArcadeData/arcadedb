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

import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.stream.Stream;

/**
 * {@code apoc.periodic.repeat(name, statement, rate, config)} (issue #14009): runs the statement in the background, now and then again {@code rate} seconds after each run
 * ended, until {@code apoc.periodic.cancel(name)}. A run that fails ends the job, as in APOC. A rate below {@code arcadedb.opencypher.periodic.minRateSeconds} is refused.
 */
public class PeriodicRepeat extends AbstractPeriodicJobProcedure {
  public static final String NAME = "periodic.repeat";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "Runs a repeatedly called background job, until it is cancelled";
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final long rate = seconds(args[2], "rate");
    return start(args, context, PeriodicJobs.Mode.REPEAT, paramsOf(args, 3), 0L, rate, rate);
  }
}
