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
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Quantizes a float vector to int8 (byte) representation using min-max scaling.
 * Reduces memory usage from 4 bytes/value to 1 byte/value (4x compression).
 *
 * Algorithm:
 * 1. Find min and max values in vector
 * 2. Scale to [-128, 127] range using: quantized = round((value - min) / (max - min) * 255 - 128)
 * 3. Return byte array
 *
 * Returns both the quantized bytes and metadata for dequantization:
 * - Result is a map with keys "quantized" (byte[]), "min" (float), "max" (float)
 *
 * Example: vectorQuantizeInt8([0.1, 0.5, 0.9]) → {quantized: [...], min: 0.1, max: 0.9}
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionVectorQuantizeInt8 extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.quantizeInt8";

  public SQLFunctionVectorQuantizeInt8() {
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

    // Find min and max. A non-finite element has no position inside a [min, max] band: NaN would be skipped by the
    // comparisons (or poison min/max when first) and an infinity would stretch the band to infinity, so both are refused.
    float min = vector[0];
    float max = vector[0];
    for (int i = 0; i < vector.length; i++) {
      final float value = vector[i];
      if (!Float.isFinite(value))
        throw new CommandSQLParsingException(NAME + "() requires finite values, found " + value + " at index " + i);
      if (value < min)
        min = value;
      if (value > max)
        max = value;
    }

    // Quantize to int8 [-128, 127]
    final byte[] quantized = new byte[vector.length];

    if (min == max) {
      // All values are the same, map to 0
      for (int i = 0; i < vector.length; i++) {
        quantized[i] = 0;
      }
    } else {
      // In double: max - min of two finite floats can still overflow a float (-3e38 .. 3e38)
      final double range = (double) max - min;
      for (int i = 0; i < vector.length; i++) {
        // Scale to [0, 255] then shift to [-128, 127]
        final double normalized = ((double) vector[i] - min) / range; // [0, 1]
        final int scaled = (int) Math.round(normalized * 255.0); // [0, 255]
        final byte shifted = (byte) (scaled - 128); // Shift to [-128, 127]
        quantized[i] = shifted;
      }
    }

    // Return result with metadata for dequantization, as a map: the record itself has no representation outside the engine
    return new QuantizationResult(quantized, min, max).toMap();
  }


  public String getSyntax() {
    return NAME + "(<vector>)";
  }

  /**
   * Result object containing quantized bytes and metadata.
   */
  public record QuantizationResult(byte[] quantized, float min, float max) {

    /**
     * The value {@code vector.quantizeInt8()} returns. A map, not this record, so that a client can read it and a record can
     * store it: the record reached an HTTP client as its {@code toString()} and was stored as null (issue #15000).
     */
    public Map<String, Object> toMap() {
      final Map<String, Object> map = new LinkedHashMap<>(4);
      map.put("quantized", quantized);
      map.put("min", min);
      map.put("max", max);
      return map;
    }

    /**
     * Reads a {@code vector.quantizeInt8()} result back: this record, or the map {@link #toMap()} builds, also once it has
     * been stored in a record or sent by a client. Null when the value is neither, so the caller can try the other inputs
     * it accepts.
     */
    public static QuantizationResult of(final Object value) {
      if (value instanceof QuantizationResult result)
        return result;
      if (!(value instanceof Map<?, ?> map) || !map.containsKey("quantized"))
        return null;
      final float min = resultFloat(map, "min", NAME);
      final float max = resultFloat(map, "max", NAME);
      if (min > max)
        throw new CommandSQLParsingException("A " + NAME + "() result needs min <= max, found min=" + min + ", max=" + max);
      return new QuantizationResult(resultBytes(map, "quantized", NAME), min, max);
    }
  }
}
