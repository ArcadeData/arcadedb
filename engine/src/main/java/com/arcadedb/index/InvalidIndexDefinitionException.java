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
 * A definition an index type refuses: a property type it cannot index, a unique full-text or geospatial index, a reserved property name, an analyzer class that does not exist. An {@link IllegalArgumentException}, as it was, so every
 * caller keeps catching it; the type lets an index build tell a refusal of what the caller wrote from a failure of the build.
 */
public class InvalidIndexDefinitionException extends IllegalArgumentException {
  public InvalidIndexDefinitionException(final String message) {
    super(message);
  }

  public InvalidIndexDefinitionException(final String message, final Throwable cause) {
    super(message, cause);
  }
}
