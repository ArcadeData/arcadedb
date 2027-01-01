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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.List;

/**
 * Issue #16391.
 * <p>
 * The text a condition compares with a DATE property held as a {@code java.util.Date} or a {@code Calendar}
 * ({@code arcadedb.dateImplementation}), read as the day it names. Such a property reads back as the UTC midnight of its day, and a
 * {@code Date} does not say whether it comes from a DATE or from a DATETIME: the operators converted the text as a DATETIME reads
 * it, at the midnight of the default time zone of the JVM, so off UTC {@code v = '2026-03-01'} matched no record and a range missed
 * or took the day itself. Only the condition knows which property the value was read from, so it is the condition that hands the
 * operators the day ({@link Type#dateDayOfTextOrNull}) in place of the text, when the schema declares the property a DATE. A
 * DATETIME, and a property nothing declares, keep the instant the text names in the zone of the JVM.
 * <p>
 * One instance stands for one operand of one node that reads the record, and keeps the names the expression reads: {@code v}, or
 * {@code a.v} through an embedded document or a link. Any other expression (a function, a method, an item of a list) reads no
 * declared property and is left alone, as is a row that is no record (a projection holds the values, not their declarations).
 * The test that costs nothing, a text against a {@code Date} or a {@code Calendar}, is {@link #applies}: every other comparison
 * stops there.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class DateDayOperand {
  private static final String[] NO_PROPERTY = new String[0];

  private final Expression expression;
  /** The names the expression reads from the record, the owner documents first; empty when it reads no property. */
  private final String[]   path;

  private DateDayOperand(final Expression expression) {
    this.expression = expression;
    this.path = pathOf(expression);
  }

  /** {@code current} when it stands for {@code expression}, else a new instance: a node keeps the answer and asks at each use. */
  static DateDayOperand of(final DateDayOperand current, final Expression expression) {
    return current != null && current.expression == expression ? current : new DateDayOperand(expression);
  }

  /** Whether {@code operand} is a text compared with a {@code Date} or a {@code Calendar}: the only pair a day is asked for. */
  public static boolean applies(final Object value, final Object operand) {
    return operand instanceof String && (value instanceof Date || value instanceof Calendar);
  }

  /**
   * The operand to compare with the value this expression read from {@code record}: the day {@code text} names when the property is
   * declared a DATE, else {@code text} itself. Asked only when {@link #applies}.
   *
   * @param record the row the condition is evaluated on, an {@link Identifiable} or a {@link Result}
   * @param memo   the memo of the operand when it is the same text on every record, or null
   */
  Object dayOf(final Object record, final Object text, final ConstantOperandConversion memo, final CommandContext context) {
    // every caller asks applies() first; a text is tested all the same, so a new caller cannot hand anything else to the parser
    if (!(text instanceof String string) || !readsDate(record, memo))
      return text;
    final Date day = ConstantOperandConversion.dateDayOrNull(memo, context != null ? context.getDatabase() : null, string);
    // a text that is no date stays a text: the operator answers for it as it did
    return day != null ? day : text;
  }

  /**
   * Whether the value this expression read from {@code record} is the one of a property the schema declares a DATE.
   *
   * @param memo a memo of the execution, which keeps the answer of the last type asked, or null
   */
  boolean readsDate(final Object record, final ConstantOperandConversion memo) {
    final DocumentType type = declaringType(record);
    if (type == null)
      return false;
    final String name = path[path.length - 1];
    return memo != null ? memo.isDateProperty(type, name) : isDateProperty(type, name);
  }

  /** The type that declares the property the expression reads from {@code record}, or null when nothing says which it is. */
  private DocumentType declaringType(final Object record) {
    if (path.length == 0)
      return null;
    Object owner = record;
    for (int i = 0; i < path.length - 1 && owner != null; ++i)
      owner = read(owner, path[i]);
    if (owner instanceof DeclaredRow row)
      return row.declaringType();
    final Document document = documentOf(owner);
    return document != null ? document.getType() : null;
  }

  static boolean isDateProperty(final DocumentType type, final String name) {
    final Property property = type.getPolymorphicPropertyIfExists(name);
    return property != null && property.getType() == Type.DATE;
  }

  private static Object read(final Object owner, final String name) {
    if (owner instanceof Result row)
      return row.getProperty(name);
    final Document document = documentOf(owner);
    return document != null ? document.get(name) : null;
  }

  /**
   * The document the properties of {@code value} are read from: a record, a row that is one, or a link to one. Null for anything
   * else, and for a row that holds values of its own beside its record ({@code SELECT *, t AS v}): such a row answers a name from
   * those values, which have no declaration, and not from the record.
   */
  private static Document documentOf(final Object value) {
    if (value instanceof Document document)
      return document;
    if (value instanceof Result row) {
      if (row.getClass() == ResultInternal.class && !ResultInternal.isPlainRecordRow(row))
        return null;
      return row.isElement() ? row.toElement() : null;
    }
    if (value instanceof Identifiable link)
      try {
        return link.getRecord() instanceof Document document ? document : null;
      } catch (final RuntimeException e) {
        // a link to a record that is gone: the value compared was not read from it
        return null;
      }
    return null;
  }

  /**
   * A row that is no record and whose values are the ones of the properties of a type all the same: the keys of an index entry,
   * which a step checks against the condition in place of the record that holds them.
   */
  public interface DeclaredRow {
    /** The type that declares the properties the row is read by, or null when there is none. */
    DocumentType declaringType();
  }

  /** The chain of property names {@code expression} reads, or none when it is anything but a chain of plain member reads. */
  private static String[] pathOf(final Expression expression) {
    MathExpression math = expression != null ? expression.getMathExpression() : null;
    while (math != null && !(math instanceof BaseExpression) && math.getClass() == MathExpression.class
        && math.getChildExpressions() != null && math.getChildExpressions().size() == 1)
      math = math.getChildExpressions().getFirst();
    if (!(math instanceof BaseExpression base))
      return NO_PROPERTY;

    final List<String> names = new ArrayList<>(2);
    final BaseIdentifier identifier = base.getIdentifier();
    if (identifier != null) {
      if (identifier.levelZero != null || !isPropertyName(identifier.suffix))
        return NO_PROPERTY;
      names.add(identifier.suffix.getMemberName());
    } else if (base.expression != null && base.number == null && base.string == null) {
      // (v) reads what v reads: the parentheses hold an expression of their own
      final String[] inner = pathOf(base.expression);
      if (inner.length == 0)
        return NO_PROPERTY;
      names.addAll(Arrays.asList(inner));
    } else
      return NO_PROPERTY;

    for (Modifier modifier = base.getModifier(); modifier != null; modifier = modifier.next) {
      if (modifier.squareBrackets || modifier.arrayRange != null || modifier.condition != null || modifier.arraySingleValues != null
          || modifier.rightBinaryCondition != null || modifier.methodCall != null || modifier.nestedProjection != null
          || !isPropertyName(modifier.suffix))
        return NO_PROPERTY;
      names.add(modifier.suffix.getMemberName());
    }
    return names.toArray(NO_PROPERTY);
  }

  private static boolean isPropertyName(final SuffixIdentifier suffix) {
    return suffix != null && suffix.identifier != null && suffix.isMemberAccess();
  }
}
