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
package com.arcadedb.utility;

import com.arcadedb.log.LogManager;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;

/**
 * Resolve entity class and descriptors using the paths configured.
 *
 * @author Luca Garulli (luca.garulli--at--assetdata.it)
 */
public class VariableParser {
  public static Object resolveVariables(final String iText, final String iBegin, final String iEnd,
      final VariableParserListener iListener) {
    return resolveVariables(iText, iBegin, iEnd, iListener, null);
  }

  /**
   * Replaces the variables of {@code text}, from the last to the first. A value is inserted literally and never scanned for other
   * variables: what is in it can come from a user (template injection). A variable that lacks its end, or that the listener fails to
   * resolve, stays as it is with all the text before it.
   *
   * @return the object the variable resolves to when {@code text} is one variable and nothing else, otherwise a string
   */
  public static Object resolveVariables(final String text, final String beginPattern, final String endPattern,
      final VariableParserListener listener, final Object defaultValue) {
    if (listener == null)
      throw new IllegalArgumentException("Missed VariableParserListener listener");
    if (text == null)
      return null;

    // The pieces of the result after `limit`, the last one first. A loop and not a recursion: the text can be long and full of variables
    List<String> pieces = null;
    int limit = text.length();

    while (limit > 0) {
      final int beginPos = text.lastIndexOf(beginPattern, limit - beginPattern.length());
      if (beginPos == -1)
        break;

      final int varPos = beginPos + beginPattern.length();
      final int endPos = text.indexOf(endPattern, varPos);
      if (endPos == -1 || endPos + endPattern.length() > limit)
        break;

      String var = text.substring(varPos, endPos);

      // DECODE INTERNAL
      if ("${".equals(beginPattern))
        var = var.replace("$\\{", "${");
      if ("}".equals(endPattern))
        var = var.replace("\\}", "}");

      Object resolved;
      try {
        resolved = listener.resolve(var);
      } catch (final Exception e) {
        // Without the text: this parser formats the log messages too, so what it logs must not hold the variable that failed
        LogManager.instance().log(null, Level.SEVERE, "Error on resolving a variable of a text (error=%s)", e.getClass().getName());
        break;
      }

      if (resolved == null) {
        // The default is for the last variable only
        if (defaultValue == null || pieces != null)
          LogManager.instance().log(null, Level.FINE, "Error on resolving property: %s", var);
        else
          resolved = defaultValue;
      }

      final int afterPos = endPos + endPattern.length();
      if (beginPos == 0 && afterPos == text.length())
        return resolved;

      if (pieces == null)
        pieces = new ArrayList<>();
      pieces.add(text.substring(afterPos, limit));
      pieces.add(resolved != null ? resolved.toString() : "");
      limit = beginPos;
    }

    if (pieces == null)
      return text;

    final StringBuilder result = new StringBuilder(text.length()).append(text, 0, limit);
    for (int i = pieces.size() - 1; i >= 0; i--)
      result.append(pieces.get(i));
    return result.toString();
  }
}
