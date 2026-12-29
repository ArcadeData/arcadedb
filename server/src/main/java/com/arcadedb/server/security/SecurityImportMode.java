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
package com.arcadedb.server.security;

import java.util.Locale;

/** How an imported security document is combined with what the server already holds (issue #15716). */
public enum SecurityImportMode {
  /** Imported entries win on a clash, the others stay. */
  MERGE,
  /** Only the imported entries stay, plus {@code root}. */
  REPLACE;

  /**
   * How a log line names a requested mode: a value only when it is one of those allowed, because any other text is the
   * client's and could be a secret.
   */
  public static String describe(final String value) {
    if (value == null)
      return "missing";
    for (final SecurityImportMode mode : values())
      if (mode.name().equalsIgnoreCase(value))
        return mode.name().toLowerCase(Locale.ROOT);
    return "invalid";
  }

  /**
   * @throws IllegalArgumentException when {@code value} is {@code null} or names no mode
   */
  public static SecurityImportMode parse(final String value) {
    for (final SecurityImportMode mode : values())
      if (mode.name().equalsIgnoreCase(value))
        return mode;
    throw new IllegalArgumentException("Invalid import mode '" + value + "': the allowed values are merge and replace");
  }
}
