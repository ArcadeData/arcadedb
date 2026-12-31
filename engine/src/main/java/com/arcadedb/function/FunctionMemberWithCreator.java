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
package com.arcadedb.function;

import com.arcadedb.serializer.json.JSONObject;

/**
 * A function, or a library of functions, stored in the schema with the name of the user who created it. The schema sets the name when
 * the function is defined or imported and reads it back from the schema file. It is an optional field there: an older version ignores
 * it, and drops it when it saves the schema.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public abstract class FunctionMemberWithCreator {
  public static final String CREATOR = "creator";

  private String creator;

  /** The name of the user who created it, {@code null} when none is recorded. */
  public String getCreator() {
    return creator;
  }

  /** Set by the schema, before the function or the library is published. */
  public void setCreator(final String creator) {
    this.creator = creator;
  }

  /** Adds the creator to the definition of this function or library, when one is recorded. */
  public void writeCreator(final JSONObject json) {
    if (creator != null)
      json.put(CREATOR, creator);
  }
}
