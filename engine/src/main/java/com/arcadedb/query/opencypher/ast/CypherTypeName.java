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
package com.arcadedb.query.opencypher.ast;

/**
 * A Cypher type as written after {@code IS ::} / {@code IS TYPED}, in both the predicate and a property type constraint.
 * <p>
 * The name is canonical: every synonym the grammar accepts for one type ({@code BOOL}, {@code VARCHAR}, {@code INT64},
 * {@code TIMESTAMP WITH TIME ZONE}, {@code ARRAY}, ...) is reduced to the one Neo4j renders, so the predicate and the
 * constraint cannot read the same spelling two ways (#9709). A list type, whether written {@code LIST<T>} or with the
 * postfix {@code T LIST}, is {@code LIST} with {@code T} as its element. A vector type, whether written
 * {@code VECTOR<T>(n)} or {@code VECTOR(n, T)}, is {@code VECTOR} with the coordinate type {@code T} as its element and
 * {@code n} as its dimension (#10862).
 *
 * @param name           the canonical type name, {@code LIST} for a list type, {@code VECTOR} for a vector type
 * @param elementName    the canonical element type of a list or coordinate type of a vector, or null for any other type and
 *                       for a bare {@code LIST} or {@code VECTOR}
 * @param nonNull        whether the type was written {@code NOT NULL} (or {@code !})
 * @param elementNonNull whether the element type was written {@code NOT NULL}
 * @param dimension      the dimension of a vector type, or {@link #NO_DIMENSION} when none was written
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public record CypherTypeName(String name, String elementName, boolean nonNull, boolean elementNonNull, int dimension) {

  public static final String LIST         = "LIST";
  public static final String VECTOR       = "VECTOR";
  public static final int    NO_DIMENSION = -1;

  private static final String NOT_NULL = " NOT NULL";

  public CypherTypeName(final String name, final String elementName, final boolean nonNull, final boolean elementNonNull) {
    this(name, elementName, nonNull, elementNonNull, NO_DIMENSION);
  }

  public boolean isList() {
    return LIST.equals(name);
  }

  public boolean isVector() {
    return VECTOR.equals(name);
  }

  /** The same type with its own nullability set to {@code nonNull}. */
  public CypherTypeName withNonNull(final boolean nonNull) {
    return new CypherTypeName(name, elementName, nonNull, elementNonNull, dimension);
  }

  /**
   * The type as Neo4j renders it, e.g. {@code LIST<STRING NOT NULL>}, {@code ZONED DATETIME NOT NULL} or
   * {@code VECTOR<FLOAT32>(768)}.
   */
  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder(name);
    if (elementName != null) {
      sb.append('<').append(elementName);
      if (elementNonNull)
        sb.append(NOT_NULL);
      sb.append('>');
    }
    if (dimension != NO_DIMENSION)
      sb.append('(').append(dimension).append(')');
    if (nonNull)
      sb.append(NOT_NULL);
    return sb.toString();
  }

  /**
   * Reads back what {@link #toString()} wrote, as a recorded type constraint keeps it.
   *
   * @return the type, or null when the text is not one {@link #toString()} writes
   */
  public static CypherTypeName fromText(final String text) {
    String rest = text;
    final boolean nonNull = rest.endsWith(NOT_NULL);
    if (nonNull)
      rest = rest.substring(0, rest.length() - NOT_NULL.length());

    int dimension = NO_DIMENSION;
    if (rest.endsWith(")")) {
      final int open = rest.lastIndexOf('(');
      if (open < 0)
        return null;
      try {
        dimension = Integer.parseInt(rest.substring(open + 1, rest.length() - 1));
      } catch (final NumberFormatException e) {
        return null;
      }
      rest = rest.substring(0, open);
    }

    String elementName = null;
    boolean elementNonNull = false;
    if (rest.endsWith(">")) {
      final int open = rest.indexOf('<');
      if (open < 0)
        return null;
      elementName = rest.substring(open + 1, rest.length() - 1);
      elementNonNull = elementName.endsWith(NOT_NULL);
      if (elementNonNull)
        elementName = elementName.substring(0, elementName.length() - NOT_NULL.length());
      rest = rest.substring(0, open);
    }
    return rest.isEmpty() ? null : new CypherTypeName(rest, elementName, nonNull, elementNonNull, dimension);
  }

  /**
   * Reduces a type name, its tokens upper-cased and separated by one space, to the canonical name of the type. The integer
   * and float widths stay apart, because ArcadeDB stores each at its own width: {@code INT32} is the 32-bit integer, while
   * {@code INTEGER} is the 64-bit generic Cypher integer, which {@code INT} is a synonym of, as in Neo4j (issue #14314).
   */
  public static String canonical(final String name) {
    return switch (name) {
      case "BOOL" -> "BOOLEAN";
      case "VARCHAR" -> "STRING";
      case "INTEGER8" -> "INT8";
      case "INTEGER16" -> "INT16";
      case "INTEGER32" -> "INT32";
      case "INT", "SIGNED INTEGER", "INT64", "INTEGER64" -> "INTEGER";
      case "FLOAT64" -> "FLOAT";
      case "LOCAL TIMESTAMP", "TIMESTAMP WITHOUT TIMEZONE", "TIMESTAMP WITHOUT TIME ZONE" -> "LOCAL DATETIME";
      case "ZONED TIMESTAMP", "TIMESTAMP WITH TIMEZONE", "TIMESTAMP WITH TIME ZONE" -> "ZONED DATETIME";
      case "TIME WITHOUT TIMEZONE", "TIME WITHOUT TIME ZONE" -> "LOCAL TIME";
      case "TIME WITH TIMEZONE", "TIME WITH TIME ZONE" -> "ZONED TIME";
      case "ARRAY" -> LIST;
      case "VERTEX", "ANY NODE", "ANY VERTEX" -> "NODE";
      case "EDGE", "ANY RELATIONSHIP", "ANY EDGE" -> "RELATIONSHIP";
      case "PATHS" -> "PATH";
      case "ANY VALUE", "PROPERTY VALUE", "ANY PROPERTY VALUE" -> "ANY";
      case "ANY MAP" -> "MAP";
      default -> name;
    };
  }

  /**
   * {@link #canonical} for the coordinate type of a vector. An unsuffixed {@code INT} stays the 32-bit coordinate it was before
   * {@code INT} became the 64-bit integer of the scalar type: the vector spelling is stored at its own width, and an index or a
   * constraint declared with it keeps the {@code int[]} it holds.
   */
  public static String canonicalCoordinate(final String name) {
    return "INT".equals(name) ? "INT32" : canonical(name);
  }
}
