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

import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;

/**
 * text.regexGroups: The groups of every match of a regular expression in a text (issue #13802)
 */
public class TextRegexGroups extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "regexGroups";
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
    return "The groups of every match of a regular expression in a text";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String text = requireString(args[0]);
    final String regex = requireString(args[1]);
    final List<List<String>> result = new ArrayList<>();
    if (text == null || regex == null)
      return result;

    return applyRegex(regex, text, context, (pattern, input) -> {
      final Matcher matcher = pattern.matcher(input);
      while (matcher.find()) {
        final List<String> groups = new ArrayList<>(matcher.groupCount() + 1);
        for (int i = 0; i <= matcher.groupCount(); i++)
          groups.add(matcher.group(i));
        result.add(groups);
        checkMatches(result.size(), context);
      }
      return result;
    });
  }
}
