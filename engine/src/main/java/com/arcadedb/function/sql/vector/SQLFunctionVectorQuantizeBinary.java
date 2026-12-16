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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.utility.NumberUtils;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Quantizes a float vector to binary (1-bit per dimension) using median threshold.
 * Reduces memory usage from 4 bytes/value to 1 bit/value (32x compression).
 * Trade-off: Extreme loss of precision, but very fast Hamming distance calculation.
 *
 * Algorithm:
 * 1. Calculate median value
 * 2. Quantize each element: bit = 1 if value >= median, else 0
 * 3. Pack bits into byte array (8 bits per byte)
 * 4. Return byte array and median for hamming distance calculation
 *
 * Returns a map with (see BinaryQuantizationResult.toMap()):
 * - packed bits as byte array
 * - median value for distance calculation
 * - original vector length for unpacking
 *
 * Example: vectorQuantizeBinary([0.1, 0.5, 0.9]) → binary representation
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionVectorQuantizeBinary extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.quantizeBinary";

  public SQLFunctionVectorQuantizeBinary() {
    super(NAME);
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
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    final Object vectorObj = params[0];

    if (vectorObj == null)
      return null;

    final float[] vector = toFloatArray(vectorObj);

    if (vector.length == 0)
      throw new CommandSQLParsingException("Vector cannot be empty");

    // Calculate median
    final float median = VectorUtils.median(vector);

    // Quantize to binary
    final int byteCount = (vector.length + 7) / 8; // Round up to nearest byte
    final byte[] packed = new byte[byteCount];

    for (int i = 0; i < vector.length; i++) {
      if (vector[i] >= median) {
        // Set bit to 1
        final int byteIndex = i / 8;
        final int bitIndex = i % 8;
        packed[byteIndex] |= 1 << bitIndex;
      }
    }

    // A map: the record itself has no representation outside the engine
    return new BinaryQuantizationResult(packed, median, vector.length).toMap();
  }


  public String getSyntax() {
    return NAME + "(<vector>)";
  }

  /**
     * Result of binary quantization containing packed bits and metadata.
     */
    public record BinaryQuantizationResult(byte[] packed, float median, int originalLength) {

    /**
     * The value {@code vector.quantizeBinary()} returns. A map, not this record, so that a client can read it and a record
     * can store it: the record reached an HTTP client as its {@code toString()} and was stored as null (issue #15000).
     */
    public Map<String, Object> toMap() {
      final Map<String, Object> map = new LinkedHashMap<>(4);
      map.put("packed", packed);
      map.put("median", median);
      map.put("originalLength", originalLength);
      return map;
    }

    /**
     * Reads a {@code vector.quantizeBinary()} result back: this record, or the map {@link #toMap()} builds, also once it has
     * been stored in a record or sent by a client. Null when the value is neither.
     * <p>
     * A map is held to the shape {@code vector.quantizeBinary()} produces: exactly the bytes {@code originalLength} bits
     * need, and the unused bits of the last byte clear. A longer length would read past the packed bits, and a stray bit
     * past the length would be counted by {@link #hammingDistance}, which gave a normalized distance above 1.
     */
    public static BinaryQuantizationResult of(final Object value) {
      if (value instanceof BinaryQuantizationResult result)
        return result;
      if (!(value instanceof Map<?, ?> map) || !map.containsKey("packed"))
        return null;
      final byte[] packed = resultBytes(map, "packed", NAME);
      // Any number: no reader computes with the median, and vector.quantizeBinary() itself answers a non-finite one for a
      // vector whose middle elements are not finite, a result its readers accepted before it became a map
      if (!(map.get("median") instanceof Number medianNumber))
        throw new CommandSQLParsingException("A " + NAME + "() result needs a number under 'median', found: " + map.get("median"));
      final float median = medianNumber.floatValue();
      // Read as a whole number, not through a float: 2.5 is no length, and a float holds no odd integer above 2^24
      int originalLength = -1;
      if (map.get("originalLength") instanceof Number number)
        try {
          originalLength = NumberUtils.toIntWhole(number);
        } catch (final ArithmeticException e) {
          // Fractional, not finite or no int: refused below
        }
      final long maxLength = Math.min(packed.length * 8L, Integer.MAX_VALUE);
      final long minLength = Math.max(1L, packed.length * 8L - 7);
      if (originalLength < minLength || originalLength > maxLength)
        throw new CommandSQLParsingException(
            "A " + NAME + "() result with " + packed.length + " packed byte(s) needs an integer originalLength in [" + minLength
                + ", " + maxLength + "], found: " + map.get("originalLength"));
      final int usedBitsOfLastByte = originalLength % 8;
      if (usedBitsOfLastByte != 0 && (packed[packed.length - 1] & 0xFF) >>> usedBitsOfLastByte != 0)
        throw new CommandSQLParsingException(
            "A " + NAME + "() result must leave the bits past its originalLength (" + originalLength
                + ") clear in the last packed byte");
      return new BinaryQuantizationResult(packed, median, originalLength);
    }

    /**
       * Calculate Hamming distance to another binary quantized vector.
       */
      public int hammingDistance(final BinaryQuantizationResult other) {
        if (this.originalLength != other.originalLength)
          throw new CommandSQLParsingException(
              "Binary quantized vectors must have same length: " + this.originalLength + " vs " + other.originalLength);

        int distance = 0;
        // Count differing bits. packed[i]/other.packed[i] are byte: mask to 8 bits before XOR so a
        // set sign bit (bit 7) does not sign-extend into the upper 24 bits of the int operands, which
        // would make bitCount() count up to 24 phantom differing bits per byte.
        for (int i = 0; i < Math.min(packed.length, other.packed.length); i++) {
          distance += Integer.bitCount((packed[i] ^ other.packed[i]) & 0xFF);
        }

        return distance;
      }
    }
}
