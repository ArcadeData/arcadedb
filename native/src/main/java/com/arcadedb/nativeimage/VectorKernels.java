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
package com.arcadedb.nativeimage;

import com.oracle.svm.core.Uninterruptible;
import jdk.graal.compiler.word.Word;
import org.graalvm.nativeimage.StackValue;
import org.graalvm.nativeimage.c.function.CFunction;
import org.graalvm.nativeimage.c.function.CFunction.Transition;
import org.graalvm.nativeimage.c.type.CFloatPointer;
import org.graalvm.word.Pointer;
import org.graalvm.word.WordFactory;
import sun.misc.Unsafe;

import java.util.Objects;

/**
 * The vector distances of {@code vector-kernels.c}, on Java arrays that are not copied. The methods that hand an array to C are
 * uninterruptible and their calls make no transition, so the garbage collector cannot move the array in the meantime. A call takes about
 * a microsecond at most, which is all it can delay a collection.
 */
final class VectorKernels {
  /** The most numbers of one call: the arrays of a SQL function can have any length, and a collection must not wait for all of it. */
  private static final int STEP = 8_192;

  private VectorKernels() {
  }

  static float dot(final float[] a, final int aOffset, final float[] b, final int bOffset, final int length) {
    check(a, aOffset, b, bOffset, length);
    float sum = 0;
    for (int i = 0, count; i < length; i += count) {
      count = Math.min(STEP, length - i);
      sum += dot(a, address(aOffset + i), b, address(bOffset + i), count);
    }
    return Float.isFinite(sum) ? sum : dotInDouble(a, aOffset, b, bOffset, length);
  }

  /**
   * For a dot product that is a float although the sums of the C loop are not: its products have both signs, so a part of them can be larger
   * than all of them together, and an index accepts vectors up to the largest float. The other two distances do not need this. A sum of
   * squares is never smaller than a part of it, so it overflows only where the loop of JVector does too, and the callers handle that. The
   * vectors of a cosine have a squared length of 2^63 at most ({@code VectorUtils.hasCosineScorableNorm}). A NaN or an Infinity in a vector
   * gives the same here as in C.
   */
  private static float dotInDouble(final float[] a, final int aOffset, final float[] b, final int bOffset, final int length) {
    double sum = 0;
    for (int i = 0; i < length; i++)
      sum += (double) a[aOffset + i] * b[bOffset + i];
    return (float) sum;
  }

  static float squareDistance(final float[] a, final int aOffset, final float[] b, final int bOffset, final int length) {
    check(a, aOffset, b, bOffset, length);
    float sum = 0;
    for (int i = 0, count; i < length; i += count) {
      count = Math.min(STEP, length - i);
      sum += squareDistance(a, address(aOffset + i), b, address(bOffset + i), count);
    }
    return sum;
  }

  static float cosine(final float[] a, final int aOffset, final float[] b, final int bOffset, final int length) {
    check(a, aOffset, b, bOffset, length);
    final CFloatPointer sums = StackValue.get(3, CFloatPointer.class);
    float dot = 0;
    float aSquares = 0;
    float bSquares = 0;
    for (int i = 0, count; i < length; i += count) {
      count = Math.min(STEP, length - i);
      cosine(a, address(aOffset + i), b, address(bOffset + i), count, sums);
      dot += sums.read(0);
      aSquares += sums.read(1);
      bSquares += sums.read(2);
    }
    return (float) (dot / Math.sqrt((double) aSquares * (double) bSquares));
  }

  private static void check(final float[] a, final int aOffset, final float[] b, final int bOffset, final int length) {
    Objects.checkFromIndexSize(aOffset, length, a.length);
    Objects.checkFromIndexSize(bOffset, length, b.length);
  }

  /** Where the element is, in bytes from the start of the array object. */
  private static long address(final int index) {
    return Unsafe.ARRAY_FLOAT_BASE_OFFSET + (long) index * Float.BYTES;
  }

  @Uninterruptible(reason = "C reads the arrays: they must not move")
  private static float dot(final float[] a, final long aAddress, final float[] b, final long bAddress, final int length) {
    return dot(pointer(a, aAddress), pointer(b, bAddress), length);
  }

  @Uninterruptible(reason = "C reads the arrays: they must not move")
  private static float squareDistance(final float[] a, final long aAddress, final float[] b, final long bAddress, final int length) {
    return squareDistance(pointer(a, aAddress), pointer(b, bAddress), length);
  }

  @Uninterruptible(reason = "C reads the arrays: they must not move")
  private static void cosine(final float[] a, final long aAddress, final float[] b, final long bAddress, final int length,
      final CFloatPointer sums) {
    cosine(pointer(a, aAddress), pointer(b, bAddress), length, sums);
  }

  @Uninterruptible(reason = "the pointer is good only as long as the array cannot move", callerMustBe = true)
  private static Pointer pointer(final float[] array, final long address) {
    return Word.objectToUntrackedPointer(array).add(WordFactory.unsigned(address));
  }

  @CFunction(value = "arcadedb_vector_dot", transition = Transition.NO_TRANSITION)
  private static native float dot(Pointer a, Pointer b, int length);

  @CFunction(value = "arcadedb_vector_l2", transition = Transition.NO_TRANSITION)
  private static native float squareDistance(Pointer a, Pointer b, int length);

  @CFunction(value = "arcadedb_vector_cosine", transition = Transition.NO_TRANSITION)
  private static native void cosine(Pointer a, Pointer b, int length, CFloatPointer sums);
}
