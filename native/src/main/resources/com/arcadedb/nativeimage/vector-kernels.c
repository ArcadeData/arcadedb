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
#if defined(ARCADEDB_DISPATCH)
#define arcadedb_vector_dot arcadedb_vector_dot_base
#define arcadedb_vector_l2 arcadedb_vector_l2_base
#define arcadedb_vector_cosine arcadedb_vector_cosine_base
#elif defined(ARCADEDB_AVX2)
#define arcadedb_vector_dot arcadedb_vector_dot_avx2
#define arcadedb_vector_l2 arcadedb_vector_l2_avx2
#define arcadedb_vector_cosine arcadedb_vector_cosine_avx2
#elif defined(ARCADEDB_AVX512)
#define arcadedb_vector_dot arcadedb_vector_dot_avx512
#define arcadedb_vector_l2 arcadedb_vector_l2_avx512
#define arcadedb_vector_cosine arcadedb_vector_cosine_avx512
#endif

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

#if defined(ARCADEDB_DISPATCH)
/*
 * This translation unit has the image's minimum ISA. The other objects contain the same loops compiled for wider registers.
 * Check the OS register state as well as CPUID. A guest can see AVX2 without FMA, or AVX-512F without the other subsets.
 * No IFUNC, dynamic loader or allocation: this also runs in a fully static image with the GC waiting.
 */
#ifdef _MSC_VER
#include <intrin.h>
#else
#include <cpuid.h>
#endif

static unsigned cpu_leaf(unsigned leaf, unsigned *b, unsigned *c) {
#ifdef _MSC_VER
  int regs[4];
  __cpuidex(regs, leaf, 0);
  *b = (unsigned) regs[1];
  *c = (unsigned) regs[2];
  return (unsigned) regs[0];
#else
  unsigned a, d;
  __cpuid_count(leaf, 0, a, *b, *c, d);
  return a;
#endif
}

static int supported_width(unsigned features, unsigned extended, unsigned state) {
  const unsigned avx = (1u << 27) | (1u << 28) | (1u << 12); /* OSXSAVE, AVX, FMA */
  if ((features & avx) != avx || (state & 6) != 6 || !(extended & (1u << 5))) /* XMM, YMM, AVX2 */
    return 128;
#ifdef _MSC_VER
  /* /arch:AVX2 can also enable BMI instructions. */
  if (!(extended & (1u << 3)) || !(extended & (1u << 8)))
    return 128;
#endif
  const unsigned avx512 = (1u << 16) | (1u << 17) | (1u << 28) | (1u << 30) | (1u << 31); /* F, DQ, CD, BW, VL */
  return (state & 0xe0) == 0xe0 && (extended & avx512) == avx512 ? 512 : 256;
}

static int detect_width(void) {
  unsigned b, c, unused;
  if (cpu_leaf(0, &b, &c) < 7)
    return 128;
  cpu_leaf(1, &b, &c);
  if (!(c & (1u << 27))) /* Never execute XGETBV without OSXSAVE. */
    return 128;
#ifdef _MSC_VER
  const unsigned state = (unsigned) _xgetbv(0);
#else
  unsigned state, high;
  __asm__ volatile ("xgetbv" : "=a"(state), "=d"(high) : "c"(0));
#endif
  cpu_leaf(7, &b, &unused);
  return supported_width(c, b, state);
}

/* Concurrent first callers may both probe. No thread waits for another thread to finish initialization. */
static int vector_width(void) {
#ifdef _MSC_VER
  static volatile long cached;
  /* An aligned 32-bit read is atomic on x64. Keep locked operations off the hot path. */
  long width = cached;
  if (!width) {
    width = detect_width();
    _InterlockedExchange(&cached, width);
  }
#else
  static int cached;
  int width = __atomic_load_n(&cached, __ATOMIC_RELAXED);
  if (!width) {
    width = detect_width();
    __atomic_store_n(&cached, width, __ATOMIC_RELAXED);
  }
#endif
  return width;
}

#define DECLARE(suffix) \
  float arcadedb_vector_dot_##suffix(const float *, const float *, int); \
  float arcadedb_vector_l2_##suffix(const float *, const float *, int); \
  void arcadedb_vector_cosine_##suffix(const float *, const float *, int, float *)
DECLARE(avx2);
DECLARE(avx512);

#undef arcadedb_vector_dot
#undef arcadedb_vector_l2
#undef arcadedb_vector_cosine

float arcadedb_vector_dot(const float *a, const float *b, int n) {
  const int width = vector_width();
  if (width == 512)
    return arcadedb_vector_dot_avx512(a, b, n);
  if (width == 256)
    return arcadedb_vector_dot_avx2(a, b, n);
  return arcadedb_vector_dot_base(a, b, n);
}

float arcadedb_vector_l2(const float *a, const float *b, int n) {
  const int width = vector_width();
  if (width == 512)
    return arcadedb_vector_l2_avx512(a, b, n);
  if (width == 256)
    return arcadedb_vector_l2_avx2(a, b, n);
  return arcadedb_vector_l2_base(a, b, n);
}

void arcadedb_vector_cosine(const float *a, const float *b, int n, float *out) {
  const int width = vector_width();
  if (width == 512)
    arcadedb_vector_cosine_avx512(a, b, n, out);
  else if (width == 256)
    arcadedb_vector_cosine_avx2(a, b, n, out);
  else
    arcadedb_vector_cosine_base(a, b, n, out);
}
#endif
