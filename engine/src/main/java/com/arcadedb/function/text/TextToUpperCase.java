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

import java.util.Locale;
import java.util.regex.Pattern;

/**
 * text.toUpperCase: Upper-case a text in the snake form APOC gives it: parts split before every character that is not a lower-case letter or a digit, joined with an underscore (issue #13802)
 */
public class TextToUpperCase extends AbstractTextFunction {
  private static final Pattern BREAKS    = Pattern.compile("(?=[^a-z0-9]+)");
  private static final Pattern NOT_UPPER = Pattern.compile("[^A-Z0-9]+");

  @Override
  protected String getSimpleName() {
    return "toUpperCase";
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
    return "Upper-case a text in the snake form APOC gives it: parts split before every character that is not a lower-case letter or a digit, joined with an underscore";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String text = requireString(args[0]);
    if (text == null)
      return null;

    final StringBuilder result = new StringBuilder(text.length());
    for (final String part : BREAKS.split(text)) {
      final String word = NOT_UPPER.matcher(part.trim().toUpperCase(Locale.ROOT)).replaceAll("");
      if (word.isEmpty())
        continue;
      if (!result.isEmpty())
        result.append('_');
      result.append(word);
    }
    return result.toString();
  }
}
