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
package com.arcadedb.function.text;

import com.arcadedb.query.sql.executor.CommandContext;

/**
 * text.regexReplace(string, regex, replace) - Replace using regular expression.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class TextRegexReplace extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "regexReplace";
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
    return "Replace all matches of a regular expression with replacement";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String str = asString(args[0]);
    if (str == null)
      return null;

    final String regex = asString(args[1]);
    if (regex == null)
      return str;

    final String replacement = args[2] == null ? "" : args[2].toString();
    return applyRegex(regex, str, context, (pattern, input) -> {
      try {
        return replaceAllBounded(pattern.matcher(input), replacement, context, null);
      } catch (final IndexOutOfBoundsException | IllegalArgumentException e) {
        // a group the pattern does not have ($2), or a lone '$' or '\' at the end of the replacement (issue #12744)
        throw new IllegalArgumentException("text.regexReplace() cannot apply the replacement '" + replacement + "': " + e.getMessage(), e);
      }
    });
  }
}
