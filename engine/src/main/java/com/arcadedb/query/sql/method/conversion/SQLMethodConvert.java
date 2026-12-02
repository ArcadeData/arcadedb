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
package com.arcadedb.query.sql.method.conversion;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.DateUtils;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collection;
import java.util.Locale;

/**
 * Converts a value to another type in Java or ArcadeDB's supported types.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodConvert extends AbstractSQLMethod {

  public static final String NAME = "convert";

  public SQLMethodConvert() {
    super(NAME, 1, 1);
  }

  @Override
  public String getSyntax() {
    return "convert(<type>)";
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context, final Object[] params) {
    if (value == null || params[0] == null) {
      return null;
    }

    final String destType = params[0].toString();

    // convertOrNull(), not convert(): this is a conversion asked for inside a query, so a value that cannot be
    // expressed in the target type answers null for that row - as this method has always done and its syntax
    // implies - instead of aborting the whole query at the first row that does not fit. Only a WRITE refuses; see
    // the strict/lenient split in Type.convertOrNull's Javadoc (issue #8090). An unknown TYPE NAME is a different
    // thing and still fails loudly below: that is a query to fix, not a row that does not match.
    if (destType.indexOf('.') >= 0) {
      final Class<?> targetClass = resolveTargetClass(destType, value);
      if (targetClass == null)
        throw new CommandSQLParsingException(
            "Unsupported class '" + destType + "' in convert(): expected one of " + Arrays.toString(Type.values())
                + " or the fully qualified name of a Java class a value of the database can be converted to");
      return convertOrNull(context, value, targetClass);
    }

    // Type is an enum: valueOf() throws IllegalArgumentException for an unknown name and NEVER returns null, so the
    // guard that used to stand here was dead code and an unknown type name escaped as a raw JDK exception. Answer
    // with a typed parsing error that names the valid types instead (issue #6389).
    final Type arcadeType;
    try {
      arcadeType = Type.valueOf(destType.toUpperCase(Locale.ENGLISH));
    } catch (final IllegalArgumentException e) {
      throw new CommandSQLParsingException(
          "Unknown type '" + destType + "' in convert(): expected one of " + Arrays.toString(Type.values())
              + " or a fully qualified Java class name", e);
    }
    if (arcadeType == Type.DATE)
      return convertToDate(context.getDatabase(), value);
    return convertOrNull(context, value, arcadeType.getDefaultJavaType());
  }

  /**
   * What a DATE property holds for {@code value}: its day, in the class the database materialises a DATE as, with a number read the
   * way a DATE property reads it (a count of epoch days, or the milliseconds of a day). The default Java type of DATE is
   * {@code java.util.Date}, an instant, so converting to it kept the time of day, answered a DATETIME and read a number as
   * milliseconds (issue #14884). A value that is no date answers null, as every other target does.
   */
  private static Object convertToDate(final DatabaseInternal database, final Object value) {
    try {
      final Object day = value instanceof Number number ?
          LocalDate.ofEpochDay(DateUtils.dateNumberToEpochDays(DateUtils.numberToEpochUnits(number))) :
          Type.convertOrNull(database, value, LocalDate.class);
      return day == null ? null : DateUtils.getDate(day, database.getSerializer().getDateImplementation());
    } catch (final IllegalArgumentException | DateTimeException | ArithmeticException e) {
      return null;
    }
  }

  /**
   * The class a fully qualified name stands for when it is a class {@link Type#convert} can convert to, otherwise {@code null}.
   * The class is loaded but not initialized, so naming a class that is no target of the conversion never runs its static
   * initializer. A class is a target when the value already is an instance of it, when it is a collection, or when it is a value
   * class of one of the database types; an enum is not, as converting to one initializes it.
   */
  private static Class<?> resolveTargetClass(final String className, final Object value) {
    final Class<?> clazz;
    try {
      clazz = Class.forName(className, false, SQLMethodConvert.class.getClassLoader());
    } catch (final ClassNotFoundException | LinkageError e) {
      return null;
    }

    if (clazz.isInstance(value))
      return clazz;
    if (clazz.isEnum())
      return null;
    return Collection.class.isAssignableFrom(clazz) || Type.getTypeByClass(clazz) != null ? clazz : null;
  }

  /**
   * {@link Type#convertOrNull} with the range of a LONG target held: the plain conversion has no range check for LONG, which it
   * keeps for the comparison callers that rely on it, so a BigInteger or BigDecimal beyond 64 bits would wrap to its low 64 bits
   * and a Double or Float would saturate, where INTEGER, SHORT and BYTE answer null (issue #13029). The range is the one a LONG
   * property holds ({@link Type#isBeyondLongRange}).
   */
  private static Object convertOrNull(final CommandContext context, final Object value, final Class<?> targetClass) {
    if ((targetClass == Long.class || targetClass == Long.TYPE) && value instanceof Number number && Type.isBeyondLongRange(number))
      return null;
    return Type.convertOrNull(context.getDatabase(), value, targetClass);
  }
}
