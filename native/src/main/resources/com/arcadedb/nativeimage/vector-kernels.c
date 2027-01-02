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

/*
 * The vector distances of a native image, compiled and linked into it by VectorKernelsFeature. Plain C without intrinsics:
 * arcadedb_vector_dot, arcadedb_vector_l2 (squared), and arcadedb_vector_cosine, which gives the dot product and the squared lengths of a
 * and b.
 */
#ifdef _MSC_VER

/* Microsoft's compiler makes SIMD instructions of a sum in its simplest form only, and with /fp:fast, which allows it to split the sum. */

float arcadedb_vector_dot(const float *a, const float *b, int n) {
  float s = 0;
  for (int i = 0; i < n; i++)
    s += a[i] * b[i];
  return s;
}

float arcadedb_vector_l2(const float *a, const float *b, int n) {
  float s = 0;
  for (int i = 0; i < n; i++) {
    const float d = a[i] - b[i];
    s += d * d;
  }
  return s;
}

void arcadedb_vector_cosine(const float *a, const float *b, int n, float *out) {
  float s = 0, x = 0, y = 0;
  for (int i = 0; i < n; i++) {
    s += a[i] * b[i];
    x += a[i] * a[i];
    y += b[i] * b[i];
  }
  out[0] = s;
  out[1] = x;
  out[2] = y;
}

#else

/* Every sum is kept in LANES separate sums, so the compiler may use SIMD instructions without reordering any addition. */
#define LANES 32

static float total(const float *s) {
  float t = 0;
  for (int l = 0; l < LANES; l++)
    t += s[l];
  return t;
}

float arcadedb_vector_dot(const float *a, const float *b, int n) {
  float s[LANES] = {0};
  int i = 0;
  for (; i <= n - LANES; i += LANES)
    for (int l = 0; l < LANES; l++)
      s[l] += a[i + l] * b[i + l];
  for (int l = 0; i < n; i++, l++)
    s[l] += a[i] * b[i];
  return total(s);
}

float arcadedb_vector_l2(const float *a, const float *b, int n) {
  float s[LANES] = {0};
  int i = 0;
  for (; i <= n - LANES; i += LANES)
    for (int l = 0; l < LANES; l++) {
      const float d = a[i + l] - b[i + l];
      s[l] += d * d;
    }
  for (int l = 0; i < n; i++, l++) {
    const float d = a[i] - b[i];
    s[l] += d * d;
  }
  return total(s);
}

void arcadedb_vector_cosine(const float *a, const float *b, int n, float *out) {
  float s[LANES] = {0}, x[LANES] = {0}, y[LANES] = {0};
  int i = 0;
  for (; i <= n - LANES; i += LANES)
    for (int l = 0; l < LANES; l++) {
      s[l] += a[i + l] * b[i + l];
      x[l] += a[i + l] * a[i + l];
      y[l] += b[i + l] * b[i + l];
    }
  for (int l = 0; i < n; i++, l++) {
    s[l] += a[i] * b[i];
    x[l] += a[i] * a[i];
    y[l] += b[i] * b[i];
  }
  out[0] = total(s);
  out[1] = total(x);
  out[2] = total(y);
}

#endif
