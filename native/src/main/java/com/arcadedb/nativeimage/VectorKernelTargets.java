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

/** Keep the image build policy independent of GraalVM so that ordinary CI can exercise it. */
final class VectorKernelTargets {
  private VectorKernelTargets() {
  }

  static boolean useDispatch(final boolean amd64, final boolean windows, final String march, final String compiler,
      final int major) {
    // v3 already has AVX2. Dispatch can cost more than it saves for short vectors.
    // The selector uses cpuid.h, and GCC before 8 lacks -mprefer-vector-width.
    return amd64 && !windows && "compatibility".equals(march) && major >= 8
        && ("gcc".equals(compiler) || "clang".equals(compiler));
  }
}
