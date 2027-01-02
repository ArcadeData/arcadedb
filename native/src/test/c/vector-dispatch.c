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
/* Compile the selector at the baseline so that the synthetic feature checks also run on an older x86-64 CPU. */
#include <assert.h>
#include <math.h>
#include <stdio.h>
#define ARCADEDB_DISPATCH
#include "vector-kernels.c"

static void check_masks(void) {
  const unsigned features = (1u << 12) | (1u << 27) | (1u << 28);
  const unsigned avx2 = (1u << 3) | (1u << 5) | (1u << 8);
  const unsigned avx512 = (1u << 16) | (1u << 17) | (1u << 28) | (1u << 30) | (1u << 31);
  const unsigned all = avx2 | avx512;
  assert(supported_width(features, all, 0xe6) == 512);
  assert(supported_width(features, avx2, 0xe6) == 256);
  assert(supported_width(features, all, 6) == 256);
  assert(supported_width(features, 0, 0xe6) == 128);
  for (unsigned bit = 1; bit; bit <<= 1) {
    if (features & bit)
      assert(supported_width(features ^ bit, all, 0xe6) == 128);
    if (avx512 & bit)
      assert(supported_width(features, all ^ bit, 0xe6) == 256);
    if (6 & bit)
      assert(supported_width(features, all, 0xe6 ^ bit) == 128);
    if (0xe0 & bit)
      assert(supported_width(features, all, 0xe6 ^ bit) == 256);
  }
  assert(supported_width(features, all ^ (1u << 5), 0xe6) == 128);
}

/* Odd offsets, tails and a full chunk. Compare against independent double sums. */
static void check_distances(int n) {
  float a[8193], b[8195], sums[3];
  double dot = 0, l2 = 0, x = 0, y = 0;
  for (int i = 0; i < n; ++i) {
    const double f = a[i + 1] = (float) ((i * 17 % 227) - 113) / 128;
    const double g = b[i + 3] = (float) ((i * 7 % 83) - 41) / 64;
    dot += f * g;
    l2 += (f - g) * (f - g);
    x += f * f;
    y += g * g;
  }
  arcadedb_vector_cosine(a + 1, b + 3, n, sums);
  const double expected[] = { dot, l2, dot, x, y };
  const double got[] = { arcadedb_vector_dot(a + 1, b + 3, n), arcadedb_vector_l2(a + 1, b + 3, n), sums[0], sums[1], sums[2] };
  for (int i = 0; i < 5; ++i)
    assert(fabs(expected[i] - got[i]) < 1e-4 * (1 + fabs(expected[i])));
  /* Modern build hosts normally bypass the compatibility implementation. Exercise it directly as well. */
  arcadedb_vector_cosine_base(a + 1, b + 3, n, sums);
  const double base[] = { arcadedb_vector_dot_base(a + 1, b + 3, n), arcadedb_vector_l2_base(a + 1, b + 3, n), sums[0], sums[1], sums[2] };
  for (int i = 0; i < 5; ++i)
    assert(fabs(expected[i] - base[i]) < 1e-4 * (1 + fabs(expected[i])));
  /* An AVX-512 host skips the AVX2 implementation in the public calls above. */
  if (vector_width() >= 256) {
    arcadedb_vector_cosine_avx2(a + 1, b + 3, n, sums);
    const double avx2[] = { arcadedb_vector_dot_avx2(a + 1, b + 3, n), arcadedb_vector_l2_avx2(a + 1, b + 3, n),
        sums[0], sums[1], sums[2] };
    for (int i = 0; i < 5; ++i)
      assert(fabs(expected[i] - avx2[i]) < 1e-4 * (1 + fabs(expected[i])));
  }
}

int main(void) {
  check_masks();
  const int sizes[] = { 0, 1, 7, 8, 15, 16, 31, 32, 33, 64, 127, 128, 255, 256, 767, 768, 1536, 8191, 8192 };
  for (unsigned i = 0; i < sizeof sizes / sizeof sizes[0]; ++i)
    check_distances(sizes[i]);
  printf("Vector distance checks passed (%d-bit target)\n", vector_width());
  return 0;
}
