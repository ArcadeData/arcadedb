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

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.DateUtils;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.Period;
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
    // the default Java type of DATE is java.util.Date, an instant: converting to it kept the time of day, answered a DATETIME and
    // read a number as epoch milliseconds, so the result never equalled a DATE property written the same value (issue #14884)
    if (arcadeType == Type.DATE)
      return Type.convertToDateValueOrNull(context != null ? context.getDatabase() : null, value);
    final Object converted = convertOrNull(context, value, arcadeType.getDefaultJavaType());
    // the conversion is asked with no property, so it keeps every fractional digit of the value: DATETIME_SECOND and
    // DATETIME_MICROS answer the value a property of the type holds, as for DATE above (issue #15445). LocalDateTime.truncatedTo
    // works on the fields, so a value before 1970 is floored as the serializer floors the stored one
    if ((arcadeType == Type.DATETIME_SECOND || arcadeType == Type.DATETIME_MICROS) && converted instanceof LocalDateTime dateTime)
      return dateTime.truncatedTo(DateUtils.getPrecisionFromType(arcadeType));
    return converted;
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
    // java.time.Duration and Period are in the type table because a DURATION is written from them (issue #13935), but the
    // conversion has no case that produces either: the value would come back unconverted
    if (clazz.isEnum() || clazz == Duration.class || clazz == Period.class)
      return null;
    return Collection.class.isAssignableFrom(clazz) || Type.getTypeByClass(clazz) != null ? clazz : null;
  }
}
