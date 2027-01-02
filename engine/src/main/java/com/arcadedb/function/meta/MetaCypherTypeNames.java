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
package com.arcadedb.function.meta;

import com.arcadedb.function.cypher.CypherFunctionHelper;

import java.util.List;
import java.util.Locale;

/**
 * The Cypher type names APOC's {@code apoc.meta.cypher.type}, {@code .types} and {@code .isType} answer (issue #13718):
 * {@code INTEGER}, {@code FLOAT}, {@code STRING}, {@code BOOLEAN}, {@code DATE}, {@code DATE_TIME}, {@code LOCAL_DATE_TIME},
 * {@code TIME}, {@code LOCAL_TIME}, {@code DURATION}, {@code POINT}, {@code MAP}, {@code NODE}, {@code RELATIONSHIP},
 * {@code PATH} and {@code NULL}. A list is {@code LIST OF <type>} when every element has the same type and {@code LIST OF ANY}
 * otherwise (a list of lists is {@code LIST OF LIST} whatever they hold, as a null element is a type of its own).
 * <p>
 * Checked against a live Neo4j 5.26.33 with APOC 5.26.33.
 */
final class MetaCypherTypeNames {
  private static final String LIST_OF = "LIST OF ";

  private MetaCypherTypeNames() {
  }

  /** The APOC type name of {@code value}. */
  static String of(final Object value) {
    // A byte array is a list of bytes to the engine and "LIST OF ANY" to APOC
    if (value instanceof byte[])
      return LIST_OF + "ANY";
    final List<Object> list = CypherFunctionHelper.asListOrNull(value);
    if (list == null)
      return scalar(value);
    if (list.isEmpty())
      return LIST_OF + "ANY";

    // [1, null] has two types (INTEGER, NULL) and is a list of ANY; [null] is a list of NULL
    String common = null;
    for (final Object element : list) {
      final String type = element != null && CypherFunctionHelper.asListOrNull(element) != null ? "LIST" : scalar(element);
      if (common == null)
        common = type;
      else if (!common.equals(type))
        return LIST_OF + "ANY";
    }
    return LIST_OF + common;
  }

  /** Whether {@code value} has the type named {@code name}, whatever its case. */
  static boolean isOf(final Object value, final String name) {
    return of(value).equals(name.toUpperCase(Locale.ROOT));
  }

  private static String scalar(final Object value) {
    return switch (CypherFunctionHelper.cypherTypeName(value)) {
      // Cypher's own names of the temporal types, as the engine reports them in valueType(), are not APOC's
      case "ZONED DATETIME" -> "DATE_TIME";
      // a DATETIME property of a database set to java.time.Instant is one: the instant is the local date and time of the default setting
      case "LOCAL DATETIME", "INSTANT" -> "LOCAL_DATE_TIME";
      case "ZONED TIME" -> "TIME";
      case "LOCAL TIME" -> "LOCAL_TIME";
      case final String name -> name;
    };
  }
}
