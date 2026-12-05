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
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.ArrayByteSequence;
import io.github.jbellis.jvector.vector.ArraySliceByteSequence;
import io.github.jbellis.jvector.vector.VectorUtilSupport;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ForkJoinPool;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

/**
 * The vector kernels that {@link EuclideanPQScores} calls take a code as a sequence over a whole array (issue #15216, found on
 * main by CI). {@link PQVectors#get(int)} hands a code out as a slice of the chunk that holds it, and jvector's Panama kernels
 * cast the argument to {@link ArrayByteSequence}: on a CPU whose preferred vector width is 256 bits or more, the build of every
 * PRODUCT index of 8 subspaces or more failed with {@code ClassCastException: ArraySliceByteSequence cannot be cast to
 * ArrayByteSequence}, while on a narrower CPU (Apple silicon, 128 bits) the default kernels read through the interface and the
 * same code passed. A test on the real kernels is therefore green or red by the machine it runs on, so this one wraps the
 * kernels and refuses what the Panama ones refuse, on every machine.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class EuclideanPQScoresKernelInputTest {
  private static final VectorTypeSupport VTS = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  private static final int DIMENSIONS = 64;
  private static final int SUBSPACES  = 16;
  private static final int N          = 400;

  @Test
  void everyKernelOfTheScoreFunctionsIsGivenWholeArraySequences() {
    final Random rnd = new Random(15216);
    final List<VectorFloat<?>> list = new ArrayList<>(N);
    for (int i = 0; i < N; i++) {
      final float[] v = new float[DIMENSIONS];
      for (int j = 0; j < DIMENSIONS; j++)
        v[j] = (float) (rnd.nextGaussian() + 0.5);
      list.add(VTS.createFloatVector(v));
    }
    final RandomAccessVectorValues values = new ListRandomAccessVectorValues(list, DIMENSIONS);
    final ProductQuantization pq = ProductQuantization.compute(values, SUBSPACES, 32, true);
    final PQVectors codes = PQVectors.encodeAndBuild(pq, N, values, ForkJoinPool.commonPool());
    assertThat(codes.get(0)).as("the codes jvector hands out are slices, which is what the kernels refuse")
        .isInstanceOf(ArraySliceByteSequence.class);

    final VectorUtilSupport kernels = refusingSlices(VectorApiSupport.jvectorProvider().getVectorUtilSupport());
    final VectorFloat<?>[] decoded = new VectorFloat<?>[N];
    for (int node = 0; node < N; node++) {
      decoded[node] = VTS.createFloatVector(DIMENSIONS);
      pq.decode(codes.get(node), decoded[node]);
    }
    final VectorFloat<?> query = list.get(7);
    final int fixed = 3;
    final int anchor = 5;

    // A function shares its table with the next one the same provider gives this thread: each is read before the next is taken.
    // The reference is the squared distance to the vector a code decodes to, which no state of jvector's own functions touches.
    final ScoreFunction.ApproximateScoreFunction scores = EuclideanPQScores.scoreFunctionFor(codes, query, kernels);
    final BuildScoreProvider provider = EuclideanPQScores.buildScoreProvider(codes, kernels);
    for (int node = 0; node < N; node++)
      assertOnTheEngineScale(scores.similarityTo(node), squared(query, decoded[node]), "score function, node " + node);

    final ScoreFunction fromQuery = provider.searchProviderFor(query).scoreFunction();
    for (int node = 0; node < N; node++)
      assertOnTheEngineScale(fromQuery.similarityTo(node), squared(query, decoded[node]), "build search from a query, node " + node);

    final ScoreFunction fromNode = provider.searchProviderFor(fixed).scoreFunction();
    for (int node = 0; node < N; node++)
      if (node != fixed)
        assertOnTheEngineScale(fromNode.similarityTo(node), squared(decoded[fixed], decoded[node]), "build search from a node, node " + node);

    final ScoreFunction diversity = provider.diversityScoreFunctionFor(anchor);
    final ScoreFunction diversityOfProvider = provider.diversityProviderFor(anchor).scoreFunction();
    for (int node = 0; node < N; node++)
      if (node != anchor) {
        assertOnTheEngineScale(diversity.similarityTo(node), squared(decoded[anchor], decoded[node]), "diversity function, node " + node);
        assertOnTheEngineScale(diversityOfProvider.similarityTo(node), squared(decoded[anchor], decoded[node]),
            "diversity provider, node " + node);
      }
  }

  private static double squared(final VectorFloat<?> a, final VectorFloat<?> b) {
    double sum = 0;
    for (int i = 0; i < DIMENSIONS; i++) {
      final double d = a.get(i) - b.get(i);
      sum += d * d;
    }
    return sum;
  }

  /** The engine's score is {@code 1 / d^2} of the squared distance. */
  private static void assertOnTheEngineScale(final float engine, final double squared, final String what) {
    assertThat((double) engine).as(what).isCloseTo(1.0 / squared, withinPercentage(0.5));
  }

  /** The kernels of {@code real}, but any code a call hands them that is not a sequence over a whole array fails the call. */
  private static VectorUtilSupport refusingSlices(final VectorUtilSupport real) {
    return (VectorUtilSupport) Proxy.newProxyInstance(VectorUtilSupport.class.getClassLoader(), new Class<?>[] { VectorUtilSupport.class },
        (proxy, method, args) -> {
          if (args != null)
            for (final Object arg : args)
              if (arg instanceof ByteSequence<?>)
                assertThat(arg).as("the code handed to %s", method.getName()).isInstanceOf(ArrayByteSequence.class);
          try {
            return method.invoke(real, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }
}
