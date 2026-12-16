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

import java.text.Normalizer;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * text.clean: Strip a text of everything but letters and digits, lower-cased, with the accents folded as APOC does (issue #13802)
 */
public class TextClean extends AbstractTextFunction {
  private static final Pattern MARKS            = Pattern.compile("\\p{IsM}+");
  private static final Pattern NOT_ALPHANUMERIC = Pattern.compile("[^\\p{L}\\p{N}]+");

  @Override
  protected String getSimpleName() {
    return "clean";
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
    return "Strip a text of everything but letters and digits, lower-cased, with the accents folded as APOC does";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final String text = requireString(args[0]);
    return text == null ? null : cleaned(text);
  }

  /** The text APOC compares in {@code compareCleaned}: umlauts spelled out, the combining marks dropped, only letters and digits kept. */
  static String cleaned(final String text) {
    final String spelled = text.replace("Ä", "Ae").replace("Ü", "Ue").replace("Ö", "Oe").replace("ä", "ae").replace("ü", "ue")
        .replace("ö", "oe").replace("ß", "ss");
    final String decomposed = Normalizer.normalize(spelled, Normalizer.Form.NFD);
    return NOT_ALPHANUMERIC.matcher(MARKS.matcher(decomposed).replaceAll("")).replaceAll("").toLowerCase(Locale.ROOT);
  }
}
