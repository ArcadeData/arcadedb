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
package com.arcadedb.index;

/**
 * A definition an index factory refuses while it creates the index, for something only the factory can check: an analyzer class
 * that does not exist or is no analyzer. The checks that need nothing but the statement (a property type the index cannot hold, a
 * unique full-text or geospatial index, a reserved property name) run before the build and stay the plain
 * {@link IllegalArgumentException} they are (issue #12809).
 * <p>
 * An {@link IllegalArgumentException}, so every caller keeps catching it; the type lets an index build tell a refusal of what the
 * caller wrote from a failure of the build, wherever it sits in the cause chain.
 */
public class InvalidIndexDefinitionException extends IllegalArgumentException {
  public InvalidIndexDefinitionException(final String message) {
    super(message);
  }

  public InvalidIndexDefinitionException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
