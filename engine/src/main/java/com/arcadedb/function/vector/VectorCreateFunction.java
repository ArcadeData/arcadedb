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
package com.arcadedb.function.vector;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.RandomAccess;

/**
 * vector_create(values, dimension, coordinateType) - converts a list of numbers into the primitive array of the coordinate type
 * ({@code INT8} is a {@code byte[]}, {@code INT16} a {@code short[]}, {@code INT32} an {@code int[]}, {@code INTEGER} a
 * {@code long[]}, {@code FLOAT32} a {@code float[]}, {@code FLOAT} a {@code double[]}), a {@code float[]} when none is given (#10917).
 * Used by the Cypher vector() function to create typed vector values.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class VectorCreateFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "vector_create";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return null;

    // Null propagation: if dimension is explicitly null, return null
    if (args.length >= 2 && args[1] == null)
      return null;

    final String coordinateType = args.length >= 3 && args[2] != null ? args[2].toString() : "FLOAT32";
    final Object result = switch (coordinateType) {
      case "INT8" -> toBytes(args[0]);
      case "INT16" -> toShorts(args[0]);
      case "INT32" -> toInts(args[0]);
      case "INTEGER" -> toLongs(args[0]);
      case "FLOAT" -> toDoubles(args[0]);
      case "FLOAT32" -> toFloats(args[0]);
      default -> throw new InvalidArgumentException("Unsupported vector coordinate type: " + coordinateType);
    };

    // Validate dimension if provided
    if (args.length >= 2 && args[1] != null) {
      // Issue #10850: a whole number or a type error - intValue() read 3.9 as 3 and 4294967299 as 3, so a dimension
      // the caller got wrong could match the vector
      final long expectedDimension = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "dimension");
      // Issue #14997: no upper bound, ArcadeDB vectors go past the 4096 of Neo4j (arcadedb.vectorIndex.maxDimensions)
      if (expectedDimension < 1)
        throw new InvalidArgumentException("Vector dimension must be greater than 0, found: " + expectedDimension);
      final int length = Array.getLength(result);
      if (length != expectedDimension)
        throw new InvalidArgumentException("Vector dimension mismatch: expected " + expectedDimension + " but got " + length);
    }

    return result;
  }

  private static byte[] toBytes(final Object values) {
    final List<?> source = elements(values, "INT8");
    final byte[] result = new byte[source.size()];
    for (int i = 0; i < result.length; i++)
      result[i] = (byte) wholeCoordinate(source.get(i), "INT8", Byte.MIN_VALUE, Byte.MAX_VALUE);
    return result;
  }

  private static short[] toShorts(final Object values) {
    final List<?> source = elements(values, "INT16");
    final short[] result = new short[source.size()];
    for (int i = 0; i < result.length; i++)
      result[i] = (short) wholeCoordinate(source.get(i), "INT16", Short.MIN_VALUE, Short.MAX_VALUE);
    return result;
  }

  private static int[] toInts(final Object values) {
    final List<?> source = elements(values, "INT32");
    final int[] result = new int[source.size()];
    for (int i = 0; i < result.length; i++)
      result[i] = (int) wholeCoordinate(source.get(i), "INT32", Integer.MIN_VALUE, Integer.MAX_VALUE);
    return result;
  }

  private static long[] toLongs(final Object values) {
    final List<?> source = elements(values, "INTEGER");
    final long[] result = new long[source.size()];
    for (int i = 0; i < result.length; i++)
      result[i] = wholeCoordinate(source.get(i), "INTEGER", Long.MIN_VALUE, Long.MAX_VALUE);
    return result;
  }

  private static double[] toDoubles(final Object values) {
    if (values instanceof String s) {
      // read at double precision, not through float: '[1e39]' fits a double (issue #14997)
      final String[] parts = VectorUtils.splitVectorString(s);
      final double[] result = new double[parts.length];
      for (int i = 0; i < parts.length; i++) {
        result[i] = parseDoubleToken(parts[i], "FLOAT");
        if (!Double.isFinite(result[i]))
          throw new InvalidArgumentException("Vector coordinate " + parts[i] + " is not a finite number of FLOAT");
      }
      return result;
    }
    final List<?> source = elements(values, "FLOAT");
    final double[] result = new double[source.size()];
    for (int i = 0; i < result.length; i++) {
      if (!(source.get(i) instanceof Number number))
        throw new TypeMismatchException("Vector coordinate of type FLOAT must be a number, found: " + source.get(i));
      result[i] = number.doubleValue();
      if (!Double.isFinite(result[i]))
        throw new InvalidArgumentException("Vector coordinate " + number + " is not a finite number of FLOAT");
    }
    return result;
  }

  /**
   * FLOAT32 coordinates (issue #14997): NaN and an infinity are refused, and so is a finite value past the float range, which the
   * narrowing would turn into an infinity.
   */
  private static float[] toFloats(final Object values) {
    if (values instanceof String s) {
      // Float.parseFloat rounds the decimal once, straight to the nearest float (a double first would round twice)
      final String[] parts = VectorUtils.splitVectorString(s);
      final float[] result = new float[parts.length];
      for (int i = 0; i < parts.length; i++) {
        try {
          result[i] = Float.parseFloat(parts[i]);
        } catch (final NumberFormatException e) {
          throw notANumberToken(parts[i], "FLOAT32");
        }
        if (!Float.isFinite(result[i]))
          throw notAFiniteFloat32(parts[i]);
      }
      return result;
    }
    final float[] result = VectorUtils.toFloatArray(values);
    for (int i = 0; i < result.length; i++)
      if (!Float.isFinite(result[i]))
        throw notAFiniteFloat32(sourceCoordinate(values, i, result[i]));
    return result;
  }

  /** The coordinate as the caller wrote it, for the error message: 1e39 says more than the Infinity the narrowing made of it. */
  private static Object sourceCoordinate(final Object values, final int index, final float converted) {
    if (values instanceof List<?> list)
      return list.get(index);
    if (values.getClass().isArray())
      return Array.get(values, index);
    return converted;
  }

  private static InvalidArgumentException notAFiniteFloat32(final Object coordinate) {
    return new InvalidArgumentException("Vector coordinate " + coordinate + " is not a finite number that fits FLOAT32");
  }

  private static InvalidArgumentException notANumberToken(final String token, final String type) {
    return new InvalidArgumentException("Vector coordinate of type " + type + " must be a number, found: '" + token + "'");
  }

  /** A coordinate of a vector string at double precision: a token that is no number is a data error, not a NumberFormatException. */
  private static double parseDoubleToken(final String token, final String type) {
    try {
      return Double.parseDouble(token);
    } catch (final NumberFormatException e) {
      throw notANumberToken(token, type);
    }
  }

  /**
   * The coordinates by index: a list as it is (no copy, no boxing of its own), any other form as a list that reads it. A string is read
   * token by token at the precision of the token (issue #14997): a whole number as a long, anything else as a double. Read through
   * float, as it was, '[16777217]' became 16777216 for INT32 and an INTEGER lost every digit past the 24 bits of a float mantissa.
   */
  private static List<?> elements(final Object values, final String type) {
    if (values instanceof List<?> list)
      return list instanceof RandomAccess ? list : new ArrayList<>(list);
    if (values instanceof Object[] array)
      return Arrays.asList(array);
    if (values != null && values.getClass().isArray()) {
      final int length = Array.getLength(values);
      final List<Object> result = new ArrayList<>(length);
      for (int i = 0; i < length; i++)
        result.add(Array.get(values, i));
      return result;
    }
    if (values instanceof String s) {
      final String[] parts = VectorUtils.splitVectorString(s);
      final List<Object> result = new ArrayList<>(parts.length);
      // no conditional expression here: Long against double would promote the long back to a double
      for (final String part : parts)
        if (isWholeNumberToken(part))
          result.add(parseWholeToken(part, type));
        else
          result.add(parseDoubleToken(part, type));
      return result;
    }
    // any other form the float conversion reads (it refuses what it cannot)
    final float[] floats = VectorUtils.toFloatArray(values);
    final List<Object> result = new ArrayList<>(floats.length);
    for (final float f : floats)
      result.add(f);
    return result;
  }

  /** An optional sign and decimal digits only, so the long parse is tried only where it can succeed (no exception per token). */
  private static boolean isWholeNumberToken(final String token) {
    final int length = token.length();
    int i = length > 0 && (token.charAt(0) == '-' || token.charAt(0) == '+') ? 1 : 0;
    if (i == length)
      return false;
    for (; i < length; i++) {
      final char c = token.charAt(i);
      if (c < '0' || c > '9')
        return false;
    }
    return true;
  }

  /**
   * A whole-number token as a long. Only digits fail the parse past the long range, which is past the range of every integer type: read
   * as a double instead, -9223372036854775809 would round to Long.MIN_VALUE and be taken.
   */
  private static Long parseWholeToken(final String token, final String type) {
    try {
      return Long.parseLong(token);
    } catch (final NumberFormatException e) {
      throw new InvalidArgumentException("Vector coordinate " + token + " is out of the range of " + type);
    }
  }

  /** A coordinate of an integer type: a whole number inside the range of the type, or an error (never a wrapped value). */
  private static long wholeCoordinate(final Object coordinate, final String type, final long min, final long max) {
    final Long whole = coordinate instanceof Long l ? l : coordinate instanceof Integer i ? (Long) (long) i :
        coordinate instanceof Short sh ? (Long) (long) sh : coordinate instanceof Byte b ? (Long) (long) b : null;
    if (whole != null) {
      if (whole < min || whole > max)
        throw new InvalidArgumentException("Vector coordinate " + whole + " is out of the range of " + type);
      return whole;
    }
    if (coordinate instanceof Number number) {
      final double value = number.doubleValue();
      // 2^63 is the double that (double) Long.MAX_VALUE rounds up to, which the long cast would saturate
      if (value != Math.rint(value) || Double.isInfinite(value) || value < min || value > max || value >= 0x1p63)
        throw new InvalidArgumentException("Vector coordinate " + value + " is not a whole number of " + type);
      return (long) value;
    }
    throw new TypeMismatchException("Vector coordinate of type " + type + " must be a number, found: " + coordinate);
  }
}
