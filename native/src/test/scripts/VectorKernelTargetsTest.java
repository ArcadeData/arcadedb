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

import static com.arcadedb.nativeimage.VectorKernelTargets.useDispatch;

/** Run with assertions enabled by check-vector.sh, without installing GraalVM. */
public final class VectorKernelTargetsTest {
  public static void main(final String[] args) {
    if (!VectorKernelTargetsTest.class.desiredAssertionStatus())
      throw new IllegalStateException("Run with -ea");
    assert useDispatch(true, false, "compatibility", "gcc", 8);
    assert useDispatch(true, false, "compatibility", "clang", 18);
    assert !useDispatch(true, false, "compatibility", "gcc", 7);
    assert !useDispatch(true, false, "compatibility", "clang", 7);
    assert !useDispatch(true, false, "compatibility", "other", 17);
    assert !useDispatch(true, false, "compatibility", null, 17);
    assert !useDispatch(true, true, "compatibility", "clang", 18);
    assert !useDispatch(true, true, "compatibility", "cl", 19);
    assert !useDispatch(false, false, "compatibility", "gcc", 15);
    assert !useDispatch(false, false, "armv8-a", "clang", 18);
    assert !useDispatch(true, false, "x86-64-v3", "gcc", 15);
    assert !useDispatch(true, false, "x86-64-v4", "gcc", 15);
    assert !useDispatch(true, false, null, "gcc", 15);
  }
}
