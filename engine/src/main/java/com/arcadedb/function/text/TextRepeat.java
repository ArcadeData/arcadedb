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
package com.arcadedb.function.text;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * text.repeat: Repeat a text a number of times (issue #13802)
 */
public class TextRepeat extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "repeat";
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
    return "Repeat a text a number of times";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String item = requireString(args[0]);
    if (item == null || args[1] == null)
      return null;

    final long count = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "count");
    if (count < 0)
      throw new CommandSemanticException(getName() + "(): the count cannot be negative, got " + count);
    if (count == 0 || item.isEmpty())
      return "";
    // a count is a few characters of query text and must not become a heap-sized string (issue #12727)
    if (count > MAX_RESULT_LENGTH || count * item.length() > MAX_RESULT_LENGTH)
      throw new CommandSemanticException(getName() + "(): the result would be longer than " + MAX_RESULT_LENGTH + " characters");
    return item.repeat(Math.toIntExact(count));
  }
}
