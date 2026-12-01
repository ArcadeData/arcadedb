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
 * scoring.existence(score, exists) - The score when the flag is true, 0 otherwise, as a float; a null argument is refused, as APOC does.
 */
public class ScoringExistence implements StatelessFunction {
  @Override
  public String getName() {
    return "scoring.existence";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Return the score when the flag is true, 0 otherwise";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null || args[1] == null)
      throw new InvalidArgumentException("scoring.existence() does not take a null score or flag");
    // the score is read before the flag decides, so a fraction is refused whichever way the flag goes
    final double score = (double) CypherFunctionHelper.requireWholeNumberArgument(args[0], "scoring.existence", "score");
    return Boolean.TRUE.equals(args[1]) ? score : 0.0D;
  }
}
