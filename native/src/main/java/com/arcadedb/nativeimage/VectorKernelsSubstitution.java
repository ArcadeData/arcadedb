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

import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;
import io.github.jbellis.jvector.vector.ArrayVectorFloat;
import io.github.jbellis.jvector.vector.types.VectorFloat;

/**
 * JVector's scalar provider, the one a native image runs (#10072), with its six distance methods replaced by {@link VectorKernels}: the
 * graph build and every search spend most of their time in them. Its other methods stay as they are.
 */
@TargetClass(className = "io.github.jbellis.jvector.vector.DefaultVectorUtilSupport")
final class VectorKernelsSubstitution {
  @Substitute
  public float dotProduct(final VectorFloat<?> a, final VectorFloat<?> b) {
    return VectorKernels.dot(((ArrayVectorFloat) a).get(), 0, ((ArrayVectorFloat) b).get(), 0, a.length());
  }

  @Substitute
  public float dotProduct(final VectorFloat<?> a, final int aOffset, final VectorFloat<?> b, final int bOffset, final int length) {
    return VectorKernels.dot(((ArrayVectorFloat) a).get(), aOffset, ((ArrayVectorFloat) b).get(), bOffset, length);
  }

  @Substitute
  public float cosine(final VectorFloat<?> a, final VectorFloat<?> b) {
    return VectorKernels.cosine(((ArrayVectorFloat) a).get(), 0, ((ArrayVectorFloat) b).get(), 0, a.length());
  }

  @Substitute
  public float cosine(final VectorFloat<?> a, final int aOffset, final VectorFloat<?> b, final int bOffset, final int length) {
    return VectorKernels.cosine(((ArrayVectorFloat) a).get(), aOffset, ((ArrayVectorFloat) b).get(), bOffset, length);
  }

  @Substitute
  public float squareDistance(final VectorFloat<?> a, final VectorFloat<?> b) {
    return VectorKernels.squareDistance(((ArrayVectorFloat) a).get(), 0, ((ArrayVectorFloat) b).get(), 0, a.length());
  }

  @Substitute
  public float squareDistance(final VectorFloat<?> a, final int aOffset, final VectorFloat<?> b, final int bOffset, final int length) {
    return VectorKernels.squareDistance(((ArrayVectorFloat) a).get(), aOffset, ((ArrayVectorFloat) b).get(), bOffset, length);
  }
}
