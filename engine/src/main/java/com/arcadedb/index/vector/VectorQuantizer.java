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
package com.arcadedb.index.vector;

import com.arcadedb.index.IndexException;

/**
 * The INT8 and BINARY conversion of the vectors a {@link LSMVectorIndex} stores in its pages. Stateless; moved out of the
 * index unchanged (issue #15592).
 */
final class VectorQuantizer {

  private VectorQuantizer() {
  }

  /**
   * Quantizes a float vector according to the index's quantization type.
   * Returns a QuantizationResult containing the quantized data and metadata needed for dequantization.
   *
   * @param type   the quantization type of the index
   * @param vector The float vector to quantize
   *
   * @return Quantization result with quantized bytes and metadata, or null if quantization is NONE
   */
  static VectorQuantizationMetadata quantize(final VectorQuantizationType type, final float[] vector) {
    if (type == VectorQuantizationType.NONE)
      return null; // No quantization

    if (type == VectorQuantizationType.PRODUCT)
      return null; // PQ is handled separately via LSMVectorIndexPQFile, not in page storage

    if (type == VectorQuantizationType.INT8)
      return quantizeToInt8(vector);

    if (type == VectorQuantizationType.BINARY)
      return quantizeToBinary(vector);

    throw new IndexException("Unsupported quantization type: " + type);
  }

  /**
   * Quantizes a float vector to INT8 using min-max scaling.
   * Algorithm extracted from SQLFunctionVectorQuantizeInt8.
   *
   * @param vector The float vector to quantize
   *
   * @return Int8QuantizationMetadata containing quantized bytes and min/max values
   */
  static VectorQuantizationMetadata.Int8QuantizationMetadata quantizeToInt8(final float[] vector) {
    // Find min and max
    float min = vector[0];
    float max = vector[0];
    for (final float value : vector) {
      if (value < min)
        min = value;
      if (value > max)
        max = value;
    }

    // Quantize to int8 [-128, 127]
    final byte[] quantized = new byte[vector.length];
    if (min == max) {
      // All values are the same
      for (int i = 0; i < vector.length; i++) {
        quantized[i] = 0;
      }
    } else {
      // In double, as vector.quantizeInt8 computes it (issue #13597): max - min of two finite floats can overflow a float
      // (-3e38 .. 3e38), which stored every component as the code of the minimum
      final double range = (double) max - min;
      for (int i = 0; i < vector.length; i++) {
        final double normalized = ((double) vector[i] - min) / range; // [0, 1]
        final int scaled = (int) Math.round(normalized * 255.0); // [0, 255]
        final byte shifted = (byte) (scaled - 128); // [-128, 127]
        quantized[i] = shifted;
      }
    }

    return new VectorQuantizationMetadata.Int8QuantizationMetadata(quantized, min, max);
  }

  /**
   * Quantizes a float vector to BINARY using median threshold.
   * Algorithm extracted from SQLFunctionVectorQuantizeBinary.
   *
   * @param vector The float vector to quantize
   *
   * @return BinaryQuantizationMetadata containing packed bits and median value
   */
  static VectorQuantizationMetadata.BinaryQuantizationMetadata quantizeToBinary(final float[] vector) {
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

    // All bits set is how a CONSTANT vector (the all-zero one included) is stored. A vector that is not constant but
    // sits on its minimum for at least half of its components (median == minimum, e.g. [0, 0, 0, 5]) would collide with
    // it and read back as the origin, so its minimum components are put below the median instead.
    float min = vector[0];
    float max = vector[0];
    for (final float v : vector) {
      min = Math.min(min, v);
      max = Math.max(max, v);
    }
    if (min != max && median == min) {
      for (int i = 0; i < vector.length; i++)
        if (vector[i] == min)
          packed[i / 8] &= ~(1 << (i % 8));
    }

    return new VectorQuantizationMetadata.BinaryQuantizationMetadata(packed, median, vector.length);
  }

  /**
   * Dequantizes a quantized vector back to float array.
   * Algorithm extracted from SQLFunctionVectorDequantizeInt8 and similar.
   *
   * @param quantized The quantized byte array
   * @param qmeta     The quantization metadata containing min/max or median
   *
   * @return The dequantized float vector
   */
  static float[] dequantize(final byte[] quantized, final VectorQuantizationMetadata qmeta) {
    if (qmeta == null || qmeta.getType() == VectorQuantizationType.NONE)
      throw new IndexException("Cannot dequantize: no quantization metadata");

    if (qmeta.getType() == VectorQuantizationType.INT8)
      return dequantizeFromInt8(quantized, (VectorQuantizationMetadata.Int8QuantizationMetadata) qmeta);

    if (qmeta.getType() == VectorQuantizationType.BINARY)
      return dequantizeFromBinary(quantized, (VectorQuantizationMetadata.BinaryQuantizationMetadata) qmeta);

    throw new IndexException("Unsupported quantization type: " + qmeta.getType());
  }

  /**
   * Dequantizes an INT8 quantized vector back to float array.
   * Algorithm extracted from SQLFunctionVectorDequantizeInt8.
   *
   * @param quantized The quantized byte array
   * @param qmeta     The INT8 quantization metadata with min/max
   *
   * @return The dequantized float vector
   */
  static float[] dequantizeFromInt8(final byte[] quantized,
      final VectorQuantizationMetadata.Int8QuantizationMetadata qmeta) {
    final float[] result = new float[quantized.length];
    // The one definition of the reconstruction, shared with the graph build's quantized rows (issue #10543)
    QuantizedBuildVectors.dequantizeInt8(quantized, 0, quantized.length, qmeta.min, qmeta.max, result);
    return result;
  }

  /**
   * Dequantizes a BINARY quantized vector back to float array.
   * Unpacks bits and converts back to float values using the median threshold.
   *
   * @param packed The packed binary data
   * @param qmeta  The BINARY quantization metadata with median
   *
   * @return The dequantized float vector
   */
  static float[] dequantizeFromBinary(final byte[] packed,
      final VectorQuantizationMetadata.BinaryQuantizationMetadata qmeta) {
    final float[] result = new float[qmeta.originalLength];
    // One bit per dimension says "at or above the vector's own median" or "below it", i.e. the SIGN of the component
    // once the vector is centred on its median. The reconstruction is that sign at unit norm, so scoring it with
    // COSINE is a Hamming distance over the bits (cos = 1 - 2 * hamming / dimensions) and with EUCLIDEAN or DOT_PRODUCT
    // it ranks the same way. Reconstructing as `bit ? median : 0` instead lost the sign of any data centred on zero
    // and placed a record on the far side of the sphere from its own vector (issue #8960). The one definition of it is
    // shared with the graph build's quantized rows (issue #10543).
    QuantizedBuildVectors.dequantizeBinary(packed, 0, qmeta.originalLength, qmeta.median, result);
    return result;
  }
}
