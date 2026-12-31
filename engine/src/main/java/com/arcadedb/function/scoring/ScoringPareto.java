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
package com.arcadedb.function.scoring;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * scoring.pareto(minimumThreshold, eightyPercentValue, maximumValue, score) - A Pareto score, as APOC computes it: 0 under the threshold,
 * otherwise {@code maximumValue * (1 - exp(-ln(5) / eightyPercentValue * score))}, which is 80% of the maximum at {@code eightyPercentValue}.
 * A null argument is refused.
 */
public class ScoringPareto implements StatelessFunction {
  @Override
  public String getName() {
    return "scoring.pareto";
  }

  @Override
  public int getMinArgs() {
    return 4;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "Calculate a Pareto score: 80% of the maximum is reached at the given value";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    for (final Object arg : args)
      if (arg == null)
        throw new InvalidArgumentException("scoring.pareto() does not take a null argument");
    final long minimumThreshold = CypherFunctionHelper.requireWholeNumberArgument(args[0], "scoring.pareto", "minimumThreshold");
    final long eightyPercentValue = CypherFunctionHelper.requireWholeNumberArgument(args[1], "scoring.pareto", "eightyPercentValue");
    final long maximumValue = CypherFunctionHelper.requireWholeNumberArgument(args[2], "scoring.pareto", "maximumValue");
    final long score = CypherFunctionHelper.requireWholeNumberArgument(args[3], "scoring.pareto", "score");
    if (score < minimumThreshold)
      return 0.0D;
    final double alpha = Math.log(5.0D) / eightyPercentValue;
    return maximumValue * (1.0D - Math.exp(-alpha * score));
  }
}
