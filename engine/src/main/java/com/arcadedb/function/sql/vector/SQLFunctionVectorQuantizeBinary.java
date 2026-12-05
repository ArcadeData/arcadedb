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
     * been stored in a record or sent by a client. Null when the value is neither. A length the packed bits cannot hold is
     * refused, as it would read past them.
     */
    public static BinaryQuantizationResult of(final Object value) {
      if (value instanceof BinaryQuantizationResult result)
        return result;
      if (!(value instanceof Map<?, ?> map) || !map.containsKey("packed"))
        return null;
      final byte[] packed = resultBytes(map, "packed", NAME);
      final float median = resultFloat(map, "median", NAME);
      final float length = resultFloat(map, "originalLength", NAME);
      if (length < 1 || length > packed.length * 8L || length != (int) length)
        throw new CommandSQLParsingException(
            "A " + NAME + "() result needs an originalLength in [1, " + packed.length * 8L + "], found: " + map.get("originalLength"));
      return new BinaryQuantizationResult(packed, median, (int) length);
    }

    /**
       * Calculate Hamming distance to another binary quantized vector.
       */
      public int hammingDistance(final BinaryQuantizationResult other) {
        if (this.originalLength != other.originalLength)
          throw new IllegalArgumentException("Vectors must have same length");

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
