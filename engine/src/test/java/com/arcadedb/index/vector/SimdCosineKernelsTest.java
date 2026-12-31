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

import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.vector.ArrayVectorFloat;
import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The Vector API kernels of the flat cache's cosine (issue #13274), tested directly. A broken kernel fails the start-up self
 * test and the cache then scores through jvector's own, so nothing else would notice: these tests pin both that the kernels
 * are the ones in use where the Vector API is present, and the sums they return at every offset and length around the lanes
 * and the unrolled step.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SimdCosineKernelsTest {

  private static boolean vectorApiPresent() {
    return ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent() && VectorApiSupport.isVectorApiCompiled()
        && VectorApiSupport.jvectorProvider().getVectorTypeSupport().createFloatVector(1) instanceof ArrayVectorFloat;
  }

  @Test
  void theCacheScoresACosineWithTheKernelsWhereTheVectorApiIsPresent() {
    assumeTrue(vectorApiPresent(), "the Vector API is not available to this JVM");
    assertThat(SimdCosineKernels.selfTest()).isTrue();
    assertThat(FlatVectorCache.isSimdCosine()).isTrue();
    // A cache that keeps the norms pays one long for each
    assertThat(FlatVectorCache.bytesPerVector(10)).isEqualTo(10L * Float.BYTES + 2L * Long.BYTES);
  }

  @Test
  void theKernelsReturnThePlainSumsAtEveryOffsetAndLengthAroundTheLanesAndTheStep() {
    assumeTrue(vectorApiPresent(), "the Vector API is not available to this JVM");
    final int lanes = SimdCosineKernels.LANES;
    final int step = SimdCosineKernels.STEP;
    final int[] lengths = { 1, lanes - 1, lanes, lanes + 1, step - 1, step, step + 1, step + lanes, step + lanes + 1, 2 * step - 1,
        2 * step, 2 * step + lanes + 3 };
    final int[] offsets = { 0, 1, 3, lanes, step + 5 };
    final Random random = new Random(13274);
    for (final int length : lengths) {
      if (length <= 0)
        continue;
      for (final int offset : offsets) {
        // Small integers: every sum is exact whatever order it is added in, so the kernels must match a plain loop exactly
        final float[] query = new float[length];
        final float[] data = new float[offset + length + 7];
        for (int i = 0; i < query.length; i++)
          query[i] = random.nextInt(9) - 4;
        for (int i = 0; i < data.length; i++)
          data[i] = random.nextInt(9) - 4;
        float dot = 0F;
        float norm = 0F;
        for (int i = 0; i < length; i++) {
          dot += query[i] * data[offset + i];
          norm += data[offset + i] * data[offset + i];
        }
        final String what = "length " + length + ", offset " + offset;
        assertThat(SimdCosineKernels.dot(query, data, offset, length)).as(what).isEqualTo(dot);
        assertThat(SimdCosineKernels.squaredNorm(data, offset, length)).as(what).isEqualTo(norm);
        final long both = SimdCosineKernels.dotAndSquaredNorm(query, data, offset, length);
        assertThat(Float.intBitsToFloat((int) (both >>> 32))).as(what).isEqualTo(dot);
        assertThat(Float.intBitsToFloat((int) both)).as(what).isEqualTo(norm);
      }
    }
  }

  @Test
  void theNormOfOneVectorIsTheSameNumberFromEitherKernel() {
    assumeTrue(vectorApiPresent(), "the Vector API is not available to this JVM");
    // Gaussian components, where the order of the additions shows in the last bits: a vector scored from its page and the
    // same vector scored from the cache must still be scored on the same norm
    final Random random = new Random(7);
    for (final int length : new int[] { 3, 100, 768, 1536 }) {
      // another order of the additions shows on one vector out of five
      final float[][] queries = new float[50][length];
      final float[][] data = new float[queries.length][length + 11];
      for (int v = 0; v < queries.length; v++) {
        for (int i = 0; i < queries[v].length; i++)
          queries[v][i] = (float) random.nextGaussian();
        for (int i = 0; i < data[v].length; i++)
          data[v][i] = (float) random.nextGaussian();
      }
      // The JVM does not promise the order in which the lanes are added, and it changes when a kernel goes from interpreted to
      // compiled: while only one of the two is compiled the last bit can differ. Kernels that add in another order never agree
      int different = queries.length;
      for (int attempt = 0; attempt < 1_000 && different > 0; attempt++)
        different = countDifferent(queries, data, 11, length);
      assertThat(different).as("vectors of length " + length + " with another number from the other kernel").isZero();
    }
  }

  private static int countDifferent(final float[][] queries, final float[][] data, final int offset, final int length) {
    int different = 0;
    for (int v = 0; v < queries.length; v++) {
      final long both = SimdCosineKernels.dotAndSquaredNorm(queries[v], data[v], offset, length);
      if (Float.intBitsToFloat((int) both) != SimdCosineKernels.squaredNorm(data[v], offset, length)
          || Float.intBitsToFloat((int) (both >>> 32)) != SimdCosineKernels.dot(queries[v], data[v], offset, length))
        ++different;
    }
    return different;
  }
}
