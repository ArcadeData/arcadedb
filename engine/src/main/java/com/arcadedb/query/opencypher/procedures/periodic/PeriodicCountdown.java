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

import java.util.Collections;
import java.util.stream.Stream;

/**
 * {@code apoc.periodic.countdown(name, statement, delay)} (issue #14009): runs the statement in the background, now and then again {@code delay} seconds after each run
 * ended, for as long as it answers a number above zero (the single numeric column of its rows, summed). A delay below {@code arcadedb.opencypher.periodic.minRateSeconds} is
 * refused.
 */
public class PeriodicCountdown extends AbstractPeriodicJobProcedure {
  public static final String NAME = "periodic.countdown";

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
    return 3;
  }

  @Override
  public String getDescription() {
    return "Runs a repeatedly called background statement until it returns 0";
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final long delay = seconds(args[2], "delay");
    // As APOC, the delay is what the job reports; its first run is immediate and its rate is not set
    return start(args, context, PeriodicJobs.Mode.COUNTDOWN, Collections.emptyMap(), delay, 0L, delay);
  }
}
