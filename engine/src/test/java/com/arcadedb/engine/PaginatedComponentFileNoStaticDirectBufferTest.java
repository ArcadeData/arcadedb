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
package com.arcadedb.engine;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.Buffer;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15325: {@link PaginatedComponentFile} kept the zeros it fills a gap with in a static direct buffer. In a GraalVM
 * native image a direct buffer is native memory taken with malloc at class initialization, and nothing frees it when the
 * isolate is torn down, so every process that embeds the engine as a native library leaked it (64 KiB, reported by the
 * macOS leaks tool). A static buffer of the class must live on the heap.
 */
class PaginatedComponentFileNoStaticDirectBufferTest {

  @Test
  void noStaticFieldHoldsADirectBuffer() throws IllegalAccessException {
    final List<String> staticBuffers = new ArrayList<>();
    final List<String> directBuffers = new ArrayList<>();

    for (final Field field : PaginatedComponentFile.class.getDeclaredFields()) {
      if (!Modifier.isStatic(field.getModifiers()) || !Buffer.class.isAssignableFrom(field.getType()))
        continue;
      field.setAccessible(true);
      final Buffer buffer = (Buffer) field.get(null);
      staticBuffers.add(field.getName());
      if (buffer != null && buffer.isDirect())
        directBuffers.add(field.getName());
    }

    // GUARDS THE REFLECTION ITSELF: THE GAP-FILLING ZEROS ARE STILL A STATIC BUFFER, SO THE CHECK BELOW LOOKS AT SOMETHING
    assertThat(staticBuffers).contains("ZEROS");
    assertThat(directBuffers).as("static direct buffers of PaginatedComponentFile (native memory never freed)").isEmpty();
  }
}
