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

/**
 * text.swapCase: Swap the case of every letter (issue #13802)
 */
public class TextSwapCase extends AbstractTextFunction {
  @Override
  protected String getSimpleName() {
    return "swapCase";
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
    return "Swap the case of every letter";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String text = requireString(args[0]);
    if (text == null)
      return null;

    final StringBuilder result = new StringBuilder(text.length());
    text.codePoints().forEach(codePoint -> {
      if (Character.isUpperCase(codePoint) || Character.isTitleCase(codePoint))
        result.appendCodePoint(Character.toLowerCase(codePoint));
      else if (Character.isLowerCase(codePoint))
        result.appendCodePoint(Character.toUpperCase(codePoint));
      else
        result.appendCodePoint(codePoint);
    });
    return result.toString();
  }
}
