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
package com.arcadedb.schema;

import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.exception.ValueOutOfRangeException;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * The length of a {@code varchar(n)} column, or the precision and scale of a {@code numeric(p,s)} column, declared on a property
 * with the custom value {@value #CUSTOM_KEY}: {@code n} on a {@code STRING} property and {@code p,s} on a {@code DECIMAL} one, for
 * example {@code ALTER PROPERTY product.price CUSTOM arcadedb_typeModifier = '5,2'}. The engine applies it to every record that any
 * language creates or updates, as the assignment casts of PostgreSQL do (see {@link #assign}). Records that exist when the custom
 * value is set are not changed or checked until they are written again. Setting the custom value to {@code null} removes the limit.
 *
 * @param size  the length of a string in characters, or the precision of a number
 * @param scale the scale of a number, {@code null} for the length of a string
 */
public record TypeModifier(int size, Integer scale) {
  /** The key of the custom value of a property that holds the modifier, under the prefix the engine reserves for its own keys. */
  public static final String CUSTOM_KEY = "arcadedb_typeModifier";

  /** The longest {@code varchar(n)} of PostgreSQL. */
  private static final int MAX_LENGTH    = 10 * 1024 * 1024;
  /** The largest precision of a {@code numeric}, and the largest scale on either side of zero. */
  private static final int MAX_PRECISION = 1000;

  /** The length of a {@code varchar(n)}. */
  public static TypeModifier length(final int length) {
    return new TypeModifier(length, null);
  }

  /** The precision and scale of a {@code numeric(p,s)}. */
  public static TypeModifier numeric(final int precision, final int scale) {
    return new TypeModifier(precision, scale);
  }

  /** The parsed form of a declaration that a property keeps, with the declaration it was parsed from; {@code modifier} is null when it cannot be applied. */
  record Parsed(Object declared, TypeModifier modifier) {
  }

  /**
   * The modifier that the property declares, {@code null} when it declares none or one that cannot be applied. A declaration is
   * parsed once, and the parsed form is kept with the property under the declaration it comes from, so a change of the custom value
   * (to another value, to {@code null}, by a schema reload) is never answered with the old parse.
   */
  public static TypeModifier of(final Property property) {
    final Object declared = property.getCustomValue(CUSTOM_KEY);
    if (declared == null)
      return null;
    if (property instanceof AbstractProperty local) {
      final Parsed kept = local.parsedTypeModifier;
      if (kept != null && kept.declared().equals(declared))
        return kept.modifier();
      final TypeModifier parsed = parse(property.getType(), declared);
      local.parsedTypeModifier = new Parsed(declared, parsed);
      return parsed;
    }
    return parse(property.getType(), declared);
  }

  /** The modifier that {@code declared} is on a property of {@code type}, {@code null} when it cannot be applied there. */
  public static TypeModifier parse(final Type type, final Object declared) {
    final String[] parts = declared.toString().split(",", -1);
    try {
      if (type == Type.STRING && parts.length == 1) {
        final int length = Integer.parseInt(parts[0].trim());
        return length >= 1 && length <= MAX_LENGTH ? length(length) : null;
      }
      if (type == Type.DECIMAL && parts.length == 2) {
        final int precision = Integer.parseInt(parts[0].trim());
        final int scale = Integer.parseInt(parts[1].trim());
        return precision >= 1 && precision <= MAX_PRECISION && Math.abs((long) scale) <= MAX_PRECISION ?
            numeric(precision, scale) : null;
      }
      return null;
    } catch (final NumberFormatException e) {
      return null;
    }
  }

  /**
   * Refuses a declaration that cannot be applied to the property, when it is set. A value that a schema file already holds is not
   * refused here (the write that meets it is, see {@link #apply}).
   *
   * @param typeName the type that declares the property
   * @throws SchemaException when {@code declared} is not a length on a STRING property or {@code precision,scale} on a DECIMAL one
   */
  static void requireUsable(final String typeName, final Property property, final Object declared) {
    if (declared != null && parse(property.getType(), declared) == null)
      throw new SchemaException(
          "The custom value " + CUSTOM_KEY + " of property '" + typeName + "." + property.getName()
              + "' cannot be applied: '" + declared + "' is not a length from 1 to " + MAX_LENGTH + " (such as '10') for a STRING property"
              + " or a precision from 1 to " + MAX_PRECISION + " and a scale (such as '5,2') for a DECIMAL one, and the property is "
              + property.getType());
  }

  /** Whether the modifier is the precision and scale of a number. */
  public boolean isNumeric() {
    return scale != null;
  }

  /** The custom value that declares this modifier. */
  public String declaration() {
    return scale == null ? Integer.toString(size) : size + "," + scale;
  }

  /**
   * The value that a column with this modifier holds when {@code value} is assigned to it. A number is rounded to the scale, half
   * away from zero. A string that is too long is cut when all the characters over the limit are spaces. A number of another class is
   * taken as a decimal: a {@code Float} or a {@code Double} goes through {@code new BigDecimal(value.toString())}, so it is rounded from
   * its shortest decimal text (the float {@code 0.1f} is {@code 0.1}, not its binary expansion), at the cost of one string per write.
   * A value of any other class, and {@code null}, are returned as they are: a stored value of the other kind (a
   * number on a {@code STRING} property, a string on a {@code DECIMAL} one) is neither converted nor checked by the modifier, and the
   * checks of the property apply to it as they do without a modifier.
   *
   * @throws ValueOutOfRangeException for a number with more than {@code p - s} digits before the point once rounded
   * @throws ValidationException      {@link ValidationException.Kind#MAX_LENGTH} for a string that is too long; the messages are
   *                                  PostgreSQL's
   */
  public Object assign(final Object value) {
    if (scale == null)
      return value instanceof String text ? cut(text) : value;
    if (value instanceof BigDecimal number)
      return round(number);
    // a number stored before the property became DECIMAL is held as another class: it is limited like one that is assigned now
    if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte)
      return round(BigDecimal.valueOf(((Number) value).longValue()));
    if ((value instanceof Double || value instanceof Float) && Double.isFinite(((Number) value).doubleValue()))
      return round(new BigDecimal(value.toString()));
    return value;
  }

  private String cut(final String text) {
    if (text.length() <= size || text.codePointCount(0, text.length()) <= size)
      return text;
    final int end = text.offsetByCodePoints(0, size);
    for (int i = end; i < text.length(); i++)
      if (text.charAt(i) != ' ')
        throw new ValidationException(ValidationException.Kind.MAX_LENGTH,
            "value too long for type character varying(" + size + ")");
    return text.substring(0, end);
  }

  private BigDecimal round(final BigDecimal number) {
    // the digits before the point, zero or negative for a number under one; known without computing with the number
    final long digits = (long) number.precision() - number.scale();
    // rounding never takes a digit away from a number that is too large, so it is refused first
    if (number.signum() != 0 && digits > (long) size - scale)
      throw overflow();
    // a number under a tenth of the last place rounds to zero, however far under it is
    final BigDecimal rounded = digits < -(long) scale ? BigDecimal.ZERO.setScale(scale) :
        number.setScale(scale, RoundingMode.HALF_UP);
    if (rounded.signum() != 0 && (long) rounded.precision() - rounded.scale() > (long) size - scale)
      throw overflow();
    // a negative scale rounds left of the point, and the result has no digits after it
    return rounded.scale() < 0 ? rounded.setScale(0) : rounded;
  }

  private ValueOutOfRangeException overflow() {
    return new ValueOutOfRangeException(
        "numeric field overflow. A field with precision " + size + ", scale " + scale + " must round to an absolute value less than "
            + (size == scale ? "1" : "10^" + (size - scale)));
  }

  /** Applies the modifier that {@code property} declares to the value that the record is about to be written with. */
  public static void apply(final MutableDocument document, final Property property) {
    final Object value = document.get(property.getName());
    if (value == null)
      return;
    final Object assigned = assigned(document, property, value);
    // equals of BigDecimal compares the scale too, which is what changes
    if (!assigned.equals(value))
      document.set(property.getName(), assigned);
  }

  /**
   * Refuses the value that the record holds when the modifier that {@code property} declares does not accept it, and changes nothing.
   * Asked after every declaration of the record's type has been applied: a later declaration of the same property (on another super
   * type) may have rounded the value past what an earlier one allows.
   */
  public static void check(final MutableDocument document, final Property property) {
    final Object value = document.get(property.getName());
    if (value != null)
      assigned(document, property, value);
  }

  private static Object assigned(final MutableDocument document, final Property property, final Object value) {
    final String column = "property '" + document.getTypeName() + "." + property.getName() + "'";
    final TypeModifier modifier = of(property);
    if (modifier == null) {
      // ALTER PROPERTY takes only a property that the type declares itself, so the command names the super type of an inherited one
      final String declaring = property instanceof AbstractProperty local ? local.owner.getName() : document.getTypeName();
      throw new ValidationException(ValidationException.Kind.TYPE,
          "The custom value " + CUSTOM_KEY + " of " + column + " cannot be applied: remove it with ALTER PROPERTY `"
              + declaring + "`.`" + property.getName() + "` CUSTOM " + CUSTOM_KEY + " = null");
    }
    try {
      return modifier.assign(value);
    } catch (final ValidationException e) {
      throw new ValidationException(e.getKind(), e.getMessage() + " (" + column + ")");
    } catch (final ValueOutOfRangeException e) {
      throw new ValueOutOfRangeException(e.getMessage() + " (" + column + ")");
    }
  }
}
