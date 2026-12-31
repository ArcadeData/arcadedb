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
package com.arcadedb.e2e;

/**
 * The image under test, apart from {@link ArcadeContainerTemplate} so that a test starting its own containers does not start
 * the shared one by reading it.
 */
public final class TestImage {
  public static final String  NAME   = System.getProperty("arcadedb.test.image",
      System.getenv().getOrDefault("ARCADEDB_DOCKER_IMAGE", "arcadedata/arcadedb:latest"));
  /**
   * Whether the image runs the native binary: {@code -Darcadedb.test.native=true|false}, else guessed from the TAG only
   * ({@code latest-native}, {@code <version>-native-<arch>}), so a registry or repository name containing "-native" does
   * not count. The native image does not bundle Gremlin.
   */
  public static final boolean NATIVE = Boolean.parseBoolean(
      System.getProperty("arcadedb.test.native", String.valueOf(tagOf(NAME).contains("native"))));

  private TestImage() {
  }

  /** The tag of an image reference: what follows the last ':' after the last '/', or "" when there is none. */
  static String tagOf(final String image) {
    final int colon = image.lastIndexOf(':');
    return colon > image.lastIndexOf('/') ? image.substring(colon + 1) : "";
  }
}
