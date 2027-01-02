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

import com.arcadedb.database.Database;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.NumberUtils;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntPredicate;
import java.util.logging.Level;

import static io.github.jbellis.jvector.vector.VectorUtil.cosine;
import static io.github.jbellis.jvector.vector.VectorUtil.squareL2Distance;

/**
 * Centralized utility methods for vector operations.
 * All vector computation logic (magnitude, cosine similarity, distances, etc.)
 * is consolidated here to avoid duplication across SQL and OpenCypher functions.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class VectorUtils {

  /**
   * Hard cap on the candidates a vector search asks its indexes for, per index, when it widens its fetch: whether to
   * top up an answer stale candidates left short (see {@link #searchWithStaleTopUp}) or to over-fetch for grouping.
   * About 100k RID-distance pairs is a few MB of heap, well under the budget of any realistic query.
   */
  public static final int MAX_FETCH_CANDIDATES = 100_000;

  /**
   * One-time WARNING gate for {@link #dequantizeInt8ToFloat(byte[])} on byte {@code -128} inputs.
   * Cohere/OpenAI int8 endpoints emit {@code [-127, 127]} only; encountering a {@code -128}
   * indicates a non-Cohere/OpenAI byte source where the silent clamp to {@code -127} (preserving
   * unit-norm for COSINE) is a meaningful asymmetric correction. Logged at most once per process.
   */
  private static final AtomicBoolean DEQUANTIZE_MIN128_WARNED = new AtomicBoolean(false);

  private VectorUtils() {
  }

  /**
   * Checks if a float vector is all zeros. Used to filter invalid vectors that would
   * cause NaN in cosine similarity computation.
   */
  public static boolean isZeroVector(final float[] vector) {
    for (final float v : vector)
      if (v != 0.0f)
        return false;
    return true;
  }

  /**
   * Whether JVector's COSINE can score this vector. It computes {@code sum / Math.sqrt(norm1 * norm2)} with float squared
   * norms, so a vector whose squared norm underflows or overflows a float, or whose product with another one does, scores
   * -Infinity, NaN or a flat 0. A squared norm within [2^-63, 2^63], summed in float as JVector sums it, keeps the product
   * of two of them inside the float range. The all-zero vector is outside it (issue #11635).
   */
  public static boolean hasCosineScorableNorm(final float[] vector) {
    float norm = 0f;
    for (final float v : vector)
      norm += v * v;
    return norm >= 0x1p-63f && norm <= 0x1p63f;
  }

  /**
   * Whether a dot product against a vector of the same kind stays a finite float. {@code |a . b| <= |a| |b|}, so a squared norm
   * (summed in double here, as JVector's float sum could already have overflowed) that fits a float keeps the product of two of
   * them finite; a vector over it makes every score {@code (1 + dot) / 2} an Infinity or, between two of them, a NaN. Unlike
   * {@link #hasCosineScorableNorm(float[])} there is no lower bound: a tiny vector has a well-defined (if flat) dot product.
   */
  public static boolean hasDotProductScorableNorm(final float[] vector) {
    return squaredNorm(vector) <= Float.MAX_VALUE;
  }

  /**
   * Whether DOT_PRODUCT can index this vector: not all-zero (DOT_PRODUCT requires unit vectors) and a squared norm within
   * {@link #hasDotProductScorableNorm(float[])}, in one pass over the components (issue #15131). A NaN or Infinity component
   * makes the norm NaN or Infinity, so it fails too.
   */
  public static boolean isDotProductScorable(final float[] vector) {
    final double norm = squaredNorm(vector);
    return norm > 0 && norm <= Float.MAX_VALUE;
  }

  /** {@link #isDotProductScorable(float[])} of a JVector vector, without a {@code float[]} copy. */
  public static boolean isDotProductScorable(final VectorFloat<?> vector) {
    double norm = 0;
    for (int i = 0; i < vector.length(); i++) {
      final double v = vector.get(i);
      norm += v * v;
    }
    return norm > 0 && norm <= Float.MAX_VALUE;
  }

  /** The squared norm summed in double, which a float vector cannot overflow. */
  private static double squaredNorm(final float[] vector) {
    double norm = 0;
    for (final float v : vector)
      norm += (double) v * v;
    return norm;
  }

  /** {@link #hasCosineScorableNorm(float[])} of a JVector vector, without a {@code float[]} copy. */
  public static boolean hasCosineScorableNorm(final VectorFloat<?> vector) {
    float norm = 0f;
    for (int i = 0; i < vector.length(); i++)
      norm += vector.get(i) * vector.get(i);
    return norm >= 0x1p-63f && norm <= 0x1p63f;
  }

  /** Whether every component is a finite number: no similarity can rank a NaN or an Infinity (issue #8962). */
  public static boolean isFinite(final float[] vector) {
    for (final float v : vector)
      if (!Float.isFinite(v))
        return false;
    return true;
  }

  /**
   * Checks if a JVector vector is all zeros, for callers that already hold the converted representation and
   * would otherwise have to materialize a {@code float[]} copy just to run the check.
   */
  public static boolean isZeroVector(final VectorFloat<?> vector) {
    for (int i = 0; i < vector.length(); i++)
      if (vector.get(i) != 0.0f)
        return false;
    return true;
  }

  /**
   * Dequantizes a signed int8 byte array into float values using the Cohere/OpenAI calibration
   * convention: {@code value / 127.0f}. Used on the read path when an HNSW index is built over a
   * {@link VectorEncoding#INT8}-encoded property; JVector 4.0.0-rc.8 still requires
   * {@code float32} for HNSW build/search internally (see
   * <a href="https://github.com/datastax/jvector/issues/665">datastax/jvector#665</a>). The
   * conversion is lossless within the source's int8 resolution.
   * <p>
   * Java's {@code byte} range is {@code [-128, 127]}, but the Cohere/OpenAI calibration only emits
   * {@code [-127, 127]}: a raw {@code -128} would dequantize to {@code -1.0079f} and break the
   * unit-norm assumption COSINE similarity relies on. The implementation therefore clamps
   * {@code -128} up to {@code -127} so a third-party caller passing a non-Cohere/OpenAI byte source
   * still produces well-behaved scores.
   *
   * @param int8 the signed byte vector (one byte per dimension)
   *
   * @return a float vector of the same length where each element equals
   *         {@code max(int8[i], -127) / 127.0f}
   */
  public static float[] dequantizeInt8ToFloat(final byte[] int8) {
    final float[] result = new float[int8.length];
    boolean sawMin128 = false;
    for (int i = 0; i < int8.length; i++) {
      // Java promotes byte to int for comparison and arithmetic, so the literal -127 / 127 are
      // compared against the sign-extended byte value (-128..127). The explicit (int) cast makes
      // the intent obvious: clamp the [-128] edge case up to -127 before the divide.
      final int b = (int) int8[i];
      if (b < -127)
        sawMin128 = true;
      result[i] = (b < -127 ? -127 : b) / 127.0f;
    }
    if (sawMin128 && DEQUANTIZE_MIN128_WARNED.compareAndSet(false, true))
      LogManager.instance().log(VectorUtils.class, Level.WARNING,
          """
          INT8 dequantization encountered byte value -128 and clamped it to -127 \
          (Cohere/OpenAI calibration emits [-127, 127] only). Subsequent occurrences will not be logged. \
          Verify the byte source if precise [-128, 127] handling is required.""");
    return result;
  }

  /**
   * Converts various object types to a float array.
   * Handles: float[], double[], Object[] (of Number), List (of Number), and String literal (e.g.
   * {@code "[1.0, 2.0]"}).
   * <p>
   * <b>byte[] is intentionally rejected.</b> A signed-int8 byte sequence has no inherent meaning
   * outside an {@link VectorEncoding#INT8} index context: a raw {@code byte[]} could be a binary
   * key, a stored blob, or genuine int8-quantized vector data, and silently dequantizing by
   * {@code v / 127.0f} for non-vector callers would produce nonsense floats with no error signal.
   * Callers operating in an INT8 index context must use {@link #toFloatArray(Object,VectorEncoding)}
   * (which dispatches based on the encoding) or call {@link #dequantizeInt8ToFloat(byte[])}
   * directly. SQL math/utility functions (vector.add, vector.cosineSimilarity, etc.) call this
   * non-encoded variant and therefore reject {@code byte[]} - users must dequantize first.
   *
   * @param vectorObj the object to convert
   *
   * @return float array representation
   *
   * @throws IllegalArgumentException if the input type is not supported (including {@code byte[]})
   *                                  or contains non-numeric elements
   */
  public static float[] toFloatArray(final Object vectorObj) {
    return toFloatArray(vectorObj, false);
  }

  /**
   * Variant of {@link #toFloatArray(Object)} for a Cypher vector, whose {@code byte[]} is an INT8 vector of plain integer
   * coordinates (#10917) and not a quantized one: the coordinates are widened as they are, not dequantized.
   */
  public static float[] toFloatArrayOfCoordinates(final Object vectorObj) {
    if (vectorObj instanceof byte[] b) {
      final float[] result = new float[b.length];
      for (int i = 0; i < b.length; i++)
        result[i] = b[i];
      return result;
    }
    return toFloatArray(vectorObj, false);
  }

  /**
   * Variant of {@link #toFloatArray(Object)} that maps {@code null} collection elements to
   * {@link Float#NaN} instead of throwing. Used by the validity-check functions
   * {@code vector.hasNaN} and {@code vector.hasInf} (issue #3099): an invalid SQL math op such as
   * {@code sqrt(-1.0)} is coerced to {@code NULL} inside a collection literal, so
   * {@code vector.hasNaN([1.0, sqrt(-1.0), 3.0])} must detect it as a NaN rather than crashing the
   * conversion with a {@code NullPointerException}. By substituting {@code NaN} for {@code null},
   * {@code hasNaN} naturally returns {@code true} and {@code hasInf} naturally ignores it (NaN is not
   * infinite), keeping both functions symmetric without per-function null handling.
   *
   * @param vectorObj the object to convert
   *
   * @return float array representation, with null elements replaced by {@link Float#NaN}
   */
  public static float[] toFloatArrayNaNForNull(final Object vectorObj) {
    return toFloatArray(vectorObj, true);
  }

  private static float[] toFloatArray(final Object vectorObj, final boolean nullElementAsNaN) {
    if (vectorObj instanceof float[] f)
      return f;
    if (vectorObj instanceof byte[])
      throw new IllegalArgumentException(
          """
          byte[] vector is only supported in an INT8-encoded index context. Use \
          VectorUtils.toFloatArray(value, VectorEncoding.INT8) or \
          VectorUtils.dequantizeInt8ToFloat(byte[]) explicitly.""");
    if (vectorObj instanceof double[] d) {
      final float[] result = new float[d.length];
      for (int i = 0; i < d.length; i++)
        result[i] = (float) d[i];
      return result;
    }
    if (vectorObj instanceof short[] sh) {
      final float[] result = new float[sh.length];
      for (int i = 0; i < sh.length; i++)
        result[i] = sh[i];
      return result;
    }
    if (vectorObj instanceof long[] l) {
      // Issue #4148: integer-only JSON arrays now arrive as long[] from the HTTP path.
      final float[] result = new float[l.length];
      for (int i = 0; i < l.length; i++)
        result[i] = l[i];
      return result;
    }
    if (vectorObj instanceof int[] in) {
      final float[] result = new float[in.length];
      for (int i = 0; i < in.length; i++)
        result[i] = in[i];
      return result;
    }
    if (vectorObj instanceof Object[] objArray) {
      final float[] result = new float[objArray.length];
      for (int i = 0; i < objArray.length; i++)
        result[i] = elementToFloat(objArray[i], nullElementAsNaN);
      return result;
    }
    if (vectorObj instanceof List<?> list) {
      final float[] result = new float[list.size()];
      for (int i = 0; i < list.size(); i++)
        result[i] = elementToFloat(list.get(i), nullElementAsNaN);
      return result;
    }
    if (vectorObj instanceof String s) {
      final String[] parts = splitVectorString(s);
      final float[] result = new float[parts.length];
      for (int i = 0; i < parts.length; i++)
        result[i] = Float.parseFloat(parts[i]);
      return result;
    }
    throw new IllegalArgumentException("Vector must be an array or list, found: " + vectorObj.getClass().getSimpleName());
  }

  /**
   * The elements of a vector written as a string ({@code "[1.0, 2.0]"}), unparsed, so a caller can read them at the precision it
   * needs (issue #14997: a FLOAT64 vector() reads them as doubles). Splits on commas, semicolons and/or whitespace so every
   * asString()/vector.toString() format round-trips: comma-separated (COMPACT/PYTHON/JULIA/NUMPY), space-separated (MATLAB),
   * semicolon-separated (MATLAB_COLUMN) and multi-line (PRETTY). This is intentionally lenient: a string mixing separators
   * (e.g. "1.0, 2.0; 3.0") is accepted even though no format emits one, so hand-written input parses without fuss.
   */
  public static String[] splitVectorString(final String s) {
    final String trimmed = s.trim();
    final String inner = trimmed.startsWith("[") && trimmed.endsWith("]") ? trimmed.substring(1, trimmed.length() - 1) : trimmed;
    final String cleaned = inner.trim();
    return cleaned.isEmpty() ? new String[0] : cleaned.split("[,;\\s]+");
  }

  /**
   * Converts a single collection element to a float. A {@code null} element either becomes
   * {@link Float#NaN} (when {@code nullElementAsNaN} is set, for the validity-check functions) or
   * triggers a clear {@link IllegalArgumentException} - never a {@link NullPointerException} from
   * calling {@code getClass()} on a null (issue #3099).
   */
  private static float elementToFloat(final Object elem, final boolean nullElementAsNaN) {
    if (elem instanceof Number num)
      return num.floatValue();
    if (elem == null) {
      if (nullElementAsNaN)
        return Float.NaN;
      throw new IllegalArgumentException("Vector elements must be numbers, found: null");
    }
    throw new IllegalArgumentException("Vector elements must be numbers, found: " + elem.getClass().getSimpleName());
  }

  /**
   * Human-readable string formats for a vector, shared by the {@code vector.toString()} SQL function and
   * the {@code asString()} SQL method.
   * <ul>
   *   <li>{@code COMPACT}: single line {@code [1.0, 2.0, 3.0]} (default)</li>
   *   <li>{@code PRETTY}: one element per line</li>
   *   <li>{@code PYTHON}: Python list literal {@code [1.0, 2.0, 3.0]}</li>
   *   <li>{@code MATLAB}: space-separated row vector {@code [1.0 2.0 3.0]}</li>
   *   <li>{@code MATLAB_COLUMN}: semicolon-separated column vector {@code [1.0; 2.0; 3.0]}</li>
   *   <li>{@code JULIA}: Julia vector literal {@code [1.0, 2.0, 3.0]}</li>
   *   <li>{@code NUMPY}: bare comma-separated {@code 1.0, 2.0, 3.0} (no brackets), suitable for
   *       {@code numpy.fromstring(..., sep=",")}</li>
   * </ul>
   */
  public enum StringFormat {
    COMPACT,
    PRETTY,
    PYTHON,
    MATLAB,
    MATLAB_COLUMN,
    JULIA,
    NUMPY
  }

  /**
   * Parses a (case-insensitive) format name into a {@link StringFormat}.
   *
   * @throws IllegalArgumentException with the list of supported formats when the name is unknown
   */
  public static StringFormat parseStringFormat(final String name) {
    try {
      return StringFormat.valueOf(name.toUpperCase(Locale.ROOT));
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Unknown format: " + name + ". Supported: COMPACT, PRETTY, PYTHON, MATLAB, MATLAB_COLUMN, JULIA, NUMPY");
    }
  }

  /**
   * Renders a vector to a string using the given {@link StringFormat}. An empty vector renders as
   * {@code []} (or an empty string for {@code NUMPY}).
   */
  public static String formatVector(final float[] vector, final StringFormat format) {
    if (format == StringFormat.PRETTY) {
      // PRETTY builds its own newline-delimited layout and does not use the single-line separator below.
      final StringBuilder sb = new StringBuilder("[\n");
      for (int i = 0; i < vector.length; i++) {
        sb.append("  ").append(vector[i]);
        if (i < vector.length - 1)
          sb.append(",");
        sb.append("\n");
      }
      return sb.append("]").toString();
    }

    final String separator = switch (format) {
      case MATLAB -> " ";
      case MATLAB_COLUMN -> "; ";
      default -> ", ";
    };
    final StringBuilder sb = new StringBuilder();
    for (int i = 0; i < vector.length; i++) {
      if (i > 0)
        sb.append(separator);
      sb.append(vector[i]);
    }
    // NUMPY emits a bare comma-separated list (no brackets) for numpy.fromstring(); all others bracket it.
    return format == StringFormat.NUMPY ? sb.toString() : "[" + sb + "]";
  }

  /**
   * Encoding-aware variant of {@link #toFloatArray(Object)} for callers operating in an index
   * context. When {@code encoding == INT8} a {@code byte[]} input is dequantized via
   * {@link #dequantizeInt8ToFloat(byte[])}; for any other encoding the call delegates to the
   * strict {@link #toFloatArray(Object)} and a {@code byte[]} input is rejected as in non-index
   * contexts. All other input types (float[], double[], Object[], List, String) behave the same
   * regardless of encoding.
   *
   * @param vectorObj the object to convert
   * @param encoding  the index encoding context (FLOAT32 to reject byte[], INT8 to dequantize)
   *
   * @return float array representation
   *
   * @throws IllegalArgumentException if the input type is not supported, the input is a
   *                                  {@code byte[]} but {@code encoding} is not INT8, or the
   *                                  input contains non-numeric elements
   */
  public static float[] toFloatArray(final Object vectorObj, final VectorEncoding encoding) {
    if (encoding == VectorEncoding.INT8 && vectorObj instanceof byte[] b)
      return dequantizeInt8ToFloat(b);
    return toFloatArray(vectorObj);
  }

  /**
   * Converts various object types to an int array. Handles: {@code int[]}, {@code long[]},
   * {@code Integer[]}, {@code Object[]} of {@link Number}, and {@code List} of {@link Number}.
   * Used for sparse-vector dimension indices and any other call site that needs a primitive
   * {@code int[]} from a heterogeneous JSON / SQL parameter source. Mirrors
   * {@link #toFloatArray(Object)} and includes the {@code long[]} branch for the issue #4148
   * HTTP path that now returns integer-only JSON arrays as {@code long[]}.
   *
   * @param arrayObj the object to convert
   *
   * @return int array representation
   *
   * @throws IllegalArgumentException if the input type is not supported or contains non-numeric
   *                                  elements
   */
  public static int[] toIntArray(final Object arrayObj) {
    if (arrayObj instanceof int[] in)
      return in;
    if (arrayObj instanceof long[] src) {
      final int[] out = new int[src.length];
      for (int i = 0; i < src.length; i++)
        out[i] = toIndex(src[i]);
      return out;
    }
    if (arrayObj instanceof Integer[] arr) {
      final int[] out = new int[arr.length];
      for (int i = 0; i < arr.length; i++)
        out[i] = toIndex(arr[i]);
      return out;
    }
    if (arrayObj instanceof Object[] objArray) {
      final int[] out = new int[objArray.length];
      for (int i = 0; i < objArray.length; i++)
        out[i] = toIndex(objArray[i]);
      return out;
    }
    if (arrayObj instanceof List<?> list) {
      final int[] out = new int[list.size()];
      for (int i = 0; i < out.length; i++)
        out[i] = toIndex(list.get(i));
      return out;
    }
    throw new IllegalArgumentException("Array must be int[], long[], Integer[], Object[] or List<Number>, found: "
        + (arrayObj == null ? "null" : arrayObj.getClass().getSimpleName()));
  }

  /**
   * One element of {@link #toIntArray(Object)}. A cast or {@code intValue()} read {@code 1.5} as index 1 and
   * {@code 3000000000} as a negative one, so an element that is not a whole number in the int range is refused (issue
   * #10699). {@code 2.0} is a whole number and is accepted.
   */
  private static int toIndex(final Object element) {
    if (!(element instanceof Number number))
      throw new IllegalArgumentException(
          "Array elements must be numbers, found: " + (element == null ? "null" : element.getClass().getSimpleName()));
    try {
      return NumberUtils.toIntWhole(number);
    } catch (final ArithmeticException e) {
      throw new IllegalArgumentException(
          "Array elements must be whole numbers in the int range, found: " + NumberUtils.describeRejectedNumber(number));
    }
  }

  /**
   * The median of {@code values}: the middle element in {@link Float#compare} order, or the mean of the two middle ones
   * for an even length. The same number sorting a copy and reading the middle gives, in linear time: BINARY quantization
   * takes the median of every vector it stores and of every query it answers, and sorting a 1536-dimension query was a
   * quarter of the cost of a BINARY search (issue #10968).
   *
   * @param values not empty; left untouched
   */
  public static float median(final float[] values) {
    // Selected as ints that order like Float.compare orders the floats, so every comparison is one int compare
    final int[] keys = new int[values.length];
    for (int i = 0; i < keys.length; i++)
      keys[i] = sortableKey(values[i]);
    final int upper = keys.length >>> 1;
    select(keys, upper);
    final float upperValue = fromSortableKey(keys[upper]);
    if ((keys.length & 1) == 1)
      return upperValue;
    // Everything before `upper` is at or below it, so the lower middle element is the largest of them
    int lower = keys[0];
    for (int i = 1; i < upper; i++)
      if (keys[i] > lower)
        lower = keys[i];
    final float lowerValue = fromSortableKey(lower);
    final float sum = lowerValue + upperValue;
    // Two large finite values of one sign overflow their sum, and the mean of two finite numbers was answered as an
    // infinity, which no element reaches: every bit of the BINARY code came out clear. Halve first, only then, so every
    // other input keeps the bits it always had.
    if (Float.isInfinite(sum) && Float.isFinite(lowerValue) && Float.isFinite(upperValue))
      return lowerValue / 2.0f + upperValue / 2.0f;
    return sum / 2.0f;
  }

  /**
   * An int whose signed order is {@link Float#compare}'s order of the floats: the bits of a positive float already order
   * like its value, and flipping every bit but the sign of a negative one reverses the order of its magnitude. NaN is
   * canonical first, as {@link Float#compare} has it, so it sorts after every number.
   */
  private static int sortableKey(final float value) {
    final int bits = Float.floatToIntBits(value);
    return bits ^ ((bits >> 31) & 0x7FFFFFFF);
  }

  private static float fromSortableKey(final int key) {
    return Float.intBitsToFloat(key ^ ((key >> 31) & 0x7FFFFFFF));
  }

  /**
   * Moves the {@code rank}-th smallest element of {@code a} to {@code a[rank]}, with every element before it at or below it
   * and every element after it at or above it. Quickselect on a median-of-three pivot, which falls back to sorting the
   * range it is left with once it has partitioned more often than a balanced run would, so a hostile input costs a sort
   * and never a quadratic walk.
   */
  private static void select(final int[] a, final int rank) {
    int low = 0;
    int high = a.length - 1;
    int budget = 2 * (32 - Integer.numberOfLeadingZeros(a.length));
    while (high > low) {
      if (--budget < 0) {
        Arrays.sort(a, low, high + 1);
        return;
      }
      final int middle = (low + high) >>> 1;
      if (a[middle] < a[low])
        swap(a, middle, low);
      if (a[high] < a[low])
        swap(a, high, low);
      if (a[high] < a[middle])
        swap(a, high, middle);
      final int pivot = a[middle];

      // Hoare partition: a[low..j] <= pivot <= a[j+1..high]
      int i = low - 1;
      int j = high + 1;
      while (true) {
        do
          i++;
        while (a[i] < pivot);
        do
          j--;
        while (a[j] > pivot);
        if (i >= j)
          break;
        swap(a, i, j);
      }
      if (rank <= j)
        high = j;
      else
        low = j + 1;
    }
  }

  private static void swap(final int[] a, final int i, final int j) {
    final int t = a[i];
    a[i] = a[j];
    a[j] = t;
  }

  /**
   * Calculates the magnitude (L2 norm) of a float vector.
   *
   * @param vector the vector
   *
   * @return the magnitude
   */
  public static float magnitude(final float[] vector) {
    return (float) magnitudeAsDouble(vector);
  }

  /**
   * Calculates the magnitude (L2 norm) of a float vector without narrowing it to a float (issue #13608): the magnitude of a float
   * vector can be beyond Float.MAX_VALUE, and is otherwise more precise than its float rounding. The double sum of float squares
   * can neither overflow nor underflow, so no scaling is needed.
   *
   * @param vector the vector
   *
   * @return the magnitude
   */
  public static double magnitudeAsDouble(final float[] vector) {
    return Math.sqrt(sumOfSquares(vector));
  }

  /**
   * Calculates the magnitude (L2 norm) of a double vector.
   *
   * @param vector the vector
   *
   * @return the magnitude
   */
  public static double magnitude(final double[] vector) {
    final double sum = sumOfSquares(vector);
    if (isSumOfSquaresInRange(sum))
      return Math.sqrt(sum);

    // The squares overflowed or underflowed (issue #12853): the magnitude itself may still be a double, so it is taken on the
    // vector scaled by its largest component
    final double max = Double.isNaN(sum) ? Double.NaN : maxAbs(vector);
    if (max == 0.0 || !Double.isFinite(max))
      return max;
    return max * Math.sqrt(sumOfScaledSquares(vector, max));
  }

  /**
   * Normalizes a float vector to unit length.
   *
   * @param vector the vector to normalize
   *
   * @return a new unit vector in the same direction, or the original vector if magnitude is zero
   */
  public static float[] normalize(final float[] vector) {
    // The magnitude stays in double, and each component is divided by it (issue #12853): narrowed to a float, a magnitude beyond
    // Float.MAX_VALUE turned every component into 0, and one below ~2.9e-39 has a float reciprocal of Infinity. The double sum of
    // float squares can neither overflow nor underflow, so no scaling is needed here.
    final double mag = magnitudeAsDouble(vector);
    if (mag == 0.0)
      return vector;

    final float[] result = new float[vector.length];
    for (int i = 0; i < vector.length; i++)
      result[i] = (float) (vector[i] / mag);
    return result;
  }

  /**
   * Normalizes a double vector to unit length.
   *
   * @param vector the vector to normalize
   *
   * @return a new unit vector in the same direction, or the original vector if magnitude is zero
   */
  public static double[] normalize(final double[] vector) {
    final double sum = sumOfSquares(vector);
    if (!isSumOfSquaresInRange(sum)) {
      // The squares overflowed (a component above ~1.3e154) or underflowed (all components below ~1.5e-154), issue #12853: the
      // direction is still defined, so the vector is scaled by its largest component first. A NaN or infinite component keeps
      // the result it always had (NaN, or 0 and NaN), through the plain path below.
      final double max = Double.isNaN(sum) ? Double.NaN : maxAbs(vector);
      if (max == 0.0)
        return vector;

      if (Double.isFinite(max)) {
        final double scaledMag = Math.sqrt(sumOfScaledSquares(vector, max));
        final double[] result = new double[vector.length];
        for (int i = 0; i < vector.length; i++)
          result[i] = vector[i] / max / scaledMag;
        return result;
      }
    }

    final double mag = Math.sqrt(sum);
    if (mag == 0.0)
      return vector;

    final double[] result = new double[vector.length];
    for (int i = 0; i < vector.length; i++)
      result[i] = vector[i] / mag;
    return result;
  }

  private static double sumOfSquares(final float[] vector) {
    double sum = 0.0;
    for (final float v : vector)
      sum += (double) v * v;
    return sum;
  }

  private static double sumOfSquares(final double[] vector) {
    double sum = 0.0;
    for (final double v : vector)
      sum += v * v;
    return sum;
  }

  /**
   * True when a double sum of squares neither overflowed nor lost its precision to underflow. A zero sum is out of range too: it is
   * also what squares that all underflowed add up to.
   */
  private static boolean isSumOfSquaresInRange(final double sum) {
    return sum >= Double.MIN_NORMAL && sum < Double.POSITIVE_INFINITY;
  }

  private static double maxAbs(final double[] vector) {
    double max = 0.0;
    for (final double v : vector) {
      final double abs = Math.abs(v);
      if (abs > max)
        max = abs;
    }
    return max;
  }

  private static double sumOfScaledSquares(final double[] vector, final double scale) {
    double sum = 0.0;
    for (final double v : vector) {
      final double s = v / scale;
      sum += s * s;
    }
    return sum;
  }

  /**
   * A vector prepared for the cosine: its float[] form and the two checks the cosine makes on it.
   * <p>
   * The checks are the zero-vector test and the scorable-norm test, and the cosine makes both on every vector it is
   * given. A scan that scores every record against one query vector makes them on that one vector once per record, even
   * though the vector is the same every time. Preparing the vector once turns them into a property of the vector rather
   * than of the call.
   */
  public static final class PreparedVector {
    private static final byte UNKNOWN = 0;
    private static final byte SCORABLE = 1;
    private static final byte NOT_SCORABLE = 2;

    private final float[]          values;
    private final boolean          zero;
    // Both are worked out on first use and are the same on every thread that works them out, so a race is only repeated
    // work. volatile so that a thread that sees the vector also sees all of it
    private volatile VectorFloat<?> simd;
    private volatile byte          scorableNorm = UNKNOWN;

    private PreparedVector(final float[] values, final boolean zero) {
      this.values = values;
      this.zero = zero;
    }

    /**
     * The float[] form of the vector.
     */
    public float[] values() {
      return values;
    }

    /**
     * Whether the vector is all zeros, which the cosine answers with a zero score.
     */
    public boolean isZero() {
      return zero;
    }

    /**
     * Whether the float cosine can score the vector: a squared norm that does not overflow or underflow a float (issue
     * #11635). The norm is the one JVector's cosine sums, as it sums it, so the test and the cosine cannot disagree about
     * a vector at the edge of the range; it is summed over the SIMD form, in one vectorised pass instead of a dependent chain
     * of scalar additions per element, which is what this cost per record before.
     */
    public boolean hasScorableNorm() {
      byte state = scorableNorm;
      if (state == UNKNOWN) {
        state = zero || computeScorableNorm() ? SCORABLE : NOT_SCORABLE;
        scorableNorm = state;
      }
      return state == SCORABLE;
    }

    private boolean computeScorableNorm() {
      try {
        final VectorFloat<?> form = simd();
        final float norm = VectorUtil.dotProduct(form, form);
        return norm >= 0x1p-63f && norm <= 0x1p63f;
      } catch (final Exception | AssertionError e) {
        // The scalar sum, as the cosine falls back to it. JVector asserts its answer is finite, so under -ea the overflow
        // this test exists to find is an AssertionError instead of the Infinity it is otherwise
        return hasCosineScorableNorm(values);
      }
    }

    /**
     * The JVector form of the vector, made once: the cosine reads it on every call, and a scan scores one query vector against
     * every record, so copying it into JVector's vector type per call was repeated work.
     */
    private VectorFloat<?> simd() {
      VectorFloat<?> form = simd;
      if (form == null) {
        form = VectorApiSupport.jvectorProvider().getVectorTypeSupport().createFloatVector(values);
        simd = form;
      }
      return form;
    }
  }

  /**
   * The vector, prepared for the cosine: its float[] form and the checks the cosine makes on it.
   *
   * @param values the float[] form of the vector
   *
   * @return the prepared vector
   */
  public static PreparedVector prepare(final float[] values) {
    // Issue #4583: a zero-magnitude vector yields an undefined cosine (0/0). The JVector SIMD path
    // returns NaN (and throws an AssertionError when run with -ea) while the scalar fallback below
    // returns 0.0f, so the same query could rank differently depending on whether the JVM has the
    // Vector API enabled, and NaN would poison Float.compare ordering. Guard up front and return a
    // consistent 0.0f sentinel (distance 1.0 for the 1 - score callers). isZeroVector short-circuits
    // on the first non-zero element, so this is O(1) for the common non-degenerate case.
    final boolean zero = isZeroVector(values);
    // The float cosine cannot score a vector too small or too large (issue #11635): whether it can is worked out when the
    // cosine first asks, not here, so a vector that is never scored does not pay for it
    return new PreparedVector(values, zero);
  }

  /**
   * Calculates cosine similarity between two vectors.
   * Uses JVector's SIMD-optimized implementation when available, with a scalar fallback.
   *
   * @param v1 first vector
   * @param v2 second vector
   *
   * @return cosine similarity value between -1 and 1
   */
  public static float cosineSimilarity(final float[] v1, final float[] v2) {
    return cosineSimilarity(prepare(v1), prepare(v2));
  }

  /**
   * Calculates cosine similarity between two vectors, both already prepared.
   * <p>
   * The checks the cosine makes on its arguments - the zero-vector test and the scorable-norm test - are made by
   * {@link #prepare(float[])}, so a vector prepared once does not pay for them again on every call.
   *
   * @param v1 first vector
   * @param v2 second vector
   *
   * @return cosine similarity value between -1 and 1
   */
  public static float cosineSimilarity(final PreparedVector v1, final PreparedVector v2) {
    if (v1.isZero() || v2.isZero())
      return 0.0f;
    if (!v1.hasScorableNorm() || !v2.hasScorableNorm())
      return scalarCosineSimilarity(v1.values(), v2.values());
    try {
      // JVector forms the dot product and the two norms in float, so two vectors of the same (or the opposite) direction can come
      // out a rounding step beyond 1 (or -1): the documented range is [-1, 1], and 1 - cosine is a distance that must not go negative
      return Math.max(-1.0f, Math.min(1.0f, cosine(v1.simd(), v2.simd())));
    } catch (final Exception e) {
      // Fallback to scalar implementation
      return scalarCosineSimilarity(v1.values(), v2.values());
    }
  }

  private static float scalarCosineSimilarity(final float[] v1, final float[] v2) {
    double dotProduct = 0.0;
    double normA = 0.0;
    double normB = 0.0;
    for (int i = 0; i < v1.length; i++) {
      // Cast operands to double before multiplying so the dot-product accumulates at the same
      // precision as normA/normB instead of forming a float product first (issue #4583).
      dotProduct += (double) v1[i] * v2[i];
      normA += (double) v1[i] * v1[i];
      normB += (double) v2[i] * v2[i];
    }
    final double mag = Math.sqrt(normA) * Math.sqrt(normB);
    if (mag == 0.0)
      return 0.0f;
    return (float) (dotProduct / mag);
  }

  /**
   * Calculates the dot product of two vectors.
   * Uses scalar implementation for typical vectors, JVector SIMD for large vectors (4096+).
   *
   * @param v1 first vector
   * @param v2 second vector
   *
   * @return the dot product
   */
  public static float dotProduct(final float[] v1, final float[] v2) {
    if (v1.length >= 4096) {
      try {
        final VectorizationProvider vp = VectorApiSupport.jvectorProvider();
        final VectorFloat<?> jv1 = vp.getVectorTypeSupport().createFloatVector(v1);
        final VectorFloat<?> jv2 = vp.getVectorTypeSupport().createFloatVector(v2);
        final float simd = VectorUtil.dotProduct(jv1, jv2);
        // JVector forms each product and the sum in float: a product beyond Float.MAX turns into an Infinity (and two of
        // opposite sign into a NaN) that the scalar path, widening before multiplying, does not produce. A non-finite
        // SIMD answer is the only symptom of that, so only that answer pays for the second pass (issue #12023)
        if (Float.isFinite(simd))
          return simd;
      } catch (final Exception | AssertionError e) {
        // Fallback to scalar. JVector asserts its answer is finite, so under -ea the overflow above is an AssertionError
      }
    }
    return scalarDotProduct(v1, v2);
  }

  private static float scalarDotProduct(final float[] v1, final float[] v2) {
    double result = 0.0;
    for (int i = 0; i < v1.length; i++)
      // Widen before multiplying, as scalarCosineSimilarity does: a float product overflows to Infinity for components
      // whose true inner product is an ordinary float (issue #12023)
      result += (double) v1[i] * v2[i];
    return (float) result;
  }

  /**
   * Calculates the Euclidean (L2) distance between two vectors.
   * Uses JVector's SIMD-optimized implementation when available, with a scalar fallback.
   *
   * @param v1 first vector
   * @param v2 second vector
   *
   * @return the Euclidean distance
   */
  public static float l2Distance(final float[] v1, final float[] v2) {
    try {
      final VectorizationProvider vp = VectorApiSupport.jvectorProvider();
      final VectorFloat<?> jv1 = vp.getVectorTypeSupport().createFloatVector(v1);
      final VectorFloat<?> jv2 = vp.getVectorTypeSupport().createFloatVector(v2);
      final float squaredDistance = squareL2Distance(jv1, jv2);
      // JVector squares and sums in float, so a difference beyond ~1.8e19 overflows the SQUARE although the distance
      // itself is an ordinary float (#12023), and one below ~1e-19 underflows it into the subnormal range (below ~4e-23 to zero)
      // although the distance is an ordinary float too (#14512). A subnormal square is rounded to a multiple of Float.MIN_VALUE,
      // so the n squares of the sum carry up to n * MIN_VALUE / 2 of absolute error, and that error stays below float precision
      // only when the sum is at least n * MIN_NORMAL: a fixed MIN_NORMAL floor would accept a long vector whose every square is
      // subnormal but whose sum is not. Only an answer outside that range pays for the scalar pass, and two identical vectors,
      // whose true distance is 0, pay for it as well
      if (squaredDistance >= Float.MIN_NORMAL * v1.length && squaredDistance <= Float.MAX_VALUE)
        return (float) Math.sqrt(squaredDistance);
    } catch (final Exception | AssertionError e) {
      // Fallback to scalar implementation. JVector asserts its answer is finite, so under -ea an overflow is an AssertionError
    }
    return (float) Math.sqrt(squaredL2DistanceDouble(v1, v2));
  }

  /**
   * The squared Euclidean distance computed in double: every difference is widened before it is formed, so neither the
   * difference nor its square can overflow a float on the way (issue #12023).
   */
  public static double squaredL2DistanceDouble(final float[] v1, final float[] v2) {
    double sum = 0.0;
    for (int i = 0; i < v1.length; i++) {
      final double diff = (double) v1[i] - v2[i];
      sum += diff * diff;
    }
    return sum;
  }

  /**
   * Calculates the Manhattan (L1) distance between two vectors.
   *
   * @param v1 first vector
   * @param v2 second vector
   *
   * @return the Manhattan distance
   */
  public static float manhattanDistance(final float[] v1, final float[] v2) {
    // Accumulate in double and widen before subtracting: a float difference of opposite-sign components, or a float
    // running sum, overflows to Infinity although the distance is an ordinary float (issue #12023)
    double distance = 0.0;
    for (int i = 0; i < v1.length; i++)
      distance += Math.abs((double) v1[i] - v2[i]);
    return (float) distance;
  }

  /**
   * Validates that two vectors have the same dimension.
   *
   * @param v1 first vector
   * @param v2 second vector
   *
   * @throws IllegalArgumentException if dimensions don't match
   */
  public static void validateSameDimension(final float[] v1, final float[] v2) {
    if (v1.length != v2.length)
      throw new IllegalArgumentException("Vectors must have the same dimension, found: " + v1.length + " and " + v2.length);
  }
  /**
   * Collects the sub-indexes of a type index that a search should visit, each one at most once.
   * <p>
   * All three vector entry points - {@code db.index.vector.queryNodes}, {@code vector.neighbors} and
   * {@code vector.sparseNeighbors} - run one search per sub-index and merge the answers, so a sub-index reached
   * twice contributes its records twice (issue #7057). {@link com.arcadedb.index.TypeIndex#addIndexOnBucket}
   * appends without checking, so the same sub-index really can appear twice in {@code bucketIndexes}.
   * </p>
   * <p>
   * The guard is deliberately on the sub-index <em>identity</em> rather than on its bucket id. Dropping a repeat of
   * an index already collected cannot change the answer - it is the same object, searched with the same arguments.
   * Dropping a <em>different</em> index that happens to share a bucket id could: nothing orders
   * {@code indexesOnBuckets}, so "keep the first" would be "keep whichever the schema file listed first", and if
   * that one were the stale half of a duplicated schema entry the search would silently answer from stale data.
   * Two different indexes on one bucket are therefore both searched, and the caller's own per-record deduplication
   * reduces them to one row apiece - which returns the union at its nearest distance and hides nothing.
   * </p>
   *
   * @param bucketIndexes the type index's sub-indexes, as returned by {@code TypeIndex.getIndexesOnBuckets()}
   * @param indexType     the sub-index implementation to collect; anything else is ignored
   * @param bucketAllowed tests a sub-index's associated bucket id; {@code null} accepts every bucket
   *
   * @return the sub-indexes to search, in the order given, with no index listed twice
   */
  public static <T extends IndexInternal> List<T> collectSubIndexesOnce(final IndexInternal[] bucketIndexes,
      final Class<T> indexType, final IntPredicate bucketAllowed) {
    final List<T> subIndexes = new ArrayList<>(bucketIndexes.length);
    for (final IndexInternal bucketIndex : bucketIndexes) {
      if (!indexType.isInstance(bucketIndex))
        continue;
      if (bucketAllowed != null && !bucketAllowed.test(bucketIndex.getAssociatedBucketId()))
        continue;
      // A linear scan, not a hash set: this list holds one entry per bucket of one type - a handful - on a path that
      // is about to run a whole index search per entry. A type with a bucket fan-out large enough to make the scan
      // matter would make the searches themselves matter far more first.
      if (containsSame(subIndexes, bucketIndex))
        continue;
      subIndexes.add(indexType.cast(bucketIndex));
    }
    return subIndexes;
  }

  /**
   * Refuses a search through a type index that has no usable bucket index for a bucket that holds records (issue #13347). Such an index is not valid
   * ({@link TypeIndex#isValid()}) and the engine logs it so at startup, but the sub-indexes a vector search collects are the ones the type index has, so
   * the search answered the records of the other buckets and no error: a server killed during {@code DROP INDEX} of a multi-bucket vector index leaves
   * exactly this state. A vector search has no scan to fall back on, so it refuses, as {@code lookupByKey} does (#11303).
   * <p>
   * Only a bucket the search covers counts, and only one that holds records: {@code ALTER TYPE ... BUCKET +} adds an empty bucket before its bucket
   * index, and nothing is missing from the answer in between. A bucket index that exists but is awaiting its fill ({@link IndexInternal#isAwaitingFill()})
   * does not cover its bucket: the rule is {@link TypeIndex#getBucketsWithoutFilledIndex()}, the one {@link TypeIndex#isComplete()} applies, and the
   * buckets are the index's own type's, so a type renamed or gone under a stale index still answers this error. The common, complete index costs one
   * cached {@link TypeIndex#isComplete()}.
   *
   * @param typeIndex     the index a vector search resolved
   * @param database      the database the search runs on
   * @param bucketAllowed tests a bucket id the search covers; {@code null} covers every bucket
   *
   * @throws IndexException when a covered bucket with records has no usable bucket index
   * @throws ConcurrentModificationException when the index was created after the transaction wrote to its type and misses its changes
   * (issue #14689)
   */
  public static void requireBucketIndexes(final TypeIndex typeIndex, final Database database, final IntPredicate bucketAllowed) {
    typeIndex.requireVisibleToTransaction();
    if (typeIndex.isComplete())
      return;
    List<String> missing = null;
    for (final Bucket bucket : typeIndex.getBucketsWithoutFilledIndex()) {
      if (bucketAllowed != null && !bucketAllowed.test(bucket.getFileId()))
        continue;
      if (database.countBucket(bucket.getName()) > 0) {
        if (missing == null)
          missing = new ArrayList<>(2);
        missing.add(bucket.getName());
      }
    }
    if (missing != null)
      throw new IndexException("Index '" + typeIndex.getName() + "' has no bucket index for the buckets " + missing + ", which hold records: a vector search"
          + " through it would answer only the records of the other buckets. Drop the index and create it again to repair it");
  }

  private static boolean containsSame(final List<? extends IndexInternal> collected, final IndexInternal candidate) {
    for (int i = 0; i < collected.size(); i++)
      if (collected.get(i) == candidate)
        return true;
    return false;
  }

  /**
   * One search-and-load pass of a k-NN search over one or more vector indexes, used by {@link #searchWithStaleTopUp}.
   *
   * @param <R> the answer the pass builds, one element per live candidate it kept
   */
  @FunctionalInterface
  public interface StaleAwareSearchPass<R extends List<?>> {
    /**
     * Asks every index for {@code fetchK} candidates and loads them, nearest first, keeping at most the caller's own
     * {@code k}.
     *
     * @param fetchK       the candidates to ask each index for
     * @param staleSkipped incremented once per candidate skipped because its record no longer exists, or because a filter
     *                     of the caller rejected it (the {@code SEARCH} clause, issue #10776): either way the answer is
     *                     short of a candidate the index could replace. Local to the search, no metric reads it
     * @param saturated    set to true when an index answered with all {@code fetchK} candidates, so it may hold more. Also when
     *                     a candidate was skipped because its record is not the one the index ranked while the index holds a
     *                     vector for its RID ({@link LSMVectorIndex#canBeRankedAgain}, issue #15392): a new pass ranks the record
     *                     that is there by the vector it has
     */
    R run(int fetchK, int[] staleSkipped, boolean[] saturated);
  }

  /**
   * Runs a k-NN search that loads the records its indexes answered with, topping up an answer that stale candidates left
   * short (issues #9368, #9858).
   * <p>
   * A record deleted by a commit that overlaps the search can still be in an index's answer, because the index search and
   * the record load are two reads with no snapshot between them. The pass skips such a candidate; this asks the indexes
   * again with a doubled candidate budget, so a stale entry costs a candidate and never an answer row, until the answer
   * holds {@code k} rows, no candidate was stale (the shortfall is real), no index filled its budget (each handed over
   * everything it holds), or the budget reaches {@link #MAX_FETCH_CANDIDATES}. A search that meets no stale candidate
   * makes exactly one pass.
   * <p>
   * Each pass starts from scratch rather than resuming the previous one: a commit landing between two passes can delete
   * a record the first pass kept, and the second pass skips it like any other stale candidate.
   *
   * @param k    the rows the caller asked for
   * @param pass one search-and-load pass
   *
   * @return the answer of the last pass
   */
  public static <R extends List<?>> R searchWithStaleTopUp(final int k, final StaleAwareSearchPass<R> pass) {
    int fetchK = k;
    while (true) {
      final int[] staleSkipped = new int[1];
      final boolean[] saturated = new boolean[1];
      final R result = pass.run(fetchK, staleSkipped, saturated);
      if (result.size() >= k || staleSkipped[0] == 0 || !saturated[0] || fetchK >= MAX_FETCH_CANDIDATES)
        return result;
      fetchK = (int) Math.min((long) fetchK * 2L, MAX_FETCH_CANDIDATES);
    }
  }
}
