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
package com.arcadedb.schema;

import com.arcadedb.serializer.json.JSONObject;

import java.util.List;
import java.util.Map;

/**
 * An index the last load left out of the schema, on some buckets of its type or on all of them, because the first page of its file is
 * lost (issues #10046, #16253). No component stands for it: only the definitions the schema file keeps, one per bucket.
 *
 * @param name              the name of the logical index: the one the user gave it, or the one derived from the type
 * @param typeName          the type that declares the index
 * @param propertyNames     the indexed properties
 * @param indexType         the kind of the index
 * @param unique            whether the index enforces a UNIQUE constraint, which it does not on the buckets listed here
 * @param definitionsByFile the persisted definition of each lost bucket index, by the name of its file
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public record UnavailableIndex(String name, String typeName, List<String> propertyNames, Schema.INDEX_TYPE indexType, boolean unique,
                               Map<String, JSONObject> definitionsByFile) {
  /** Whether {@code index} is this very index: of the same family, on the same properties of the same type. */
  boolean isSameIndexAs(final String otherTypeName, final List<String> otherPropertyNames, final Schema.INDEX_TYPE otherType) {
    return typeName.equals(otherTypeName) && propertyNames.equals(otherPropertyNames)
        && LocalSchema.sameIndexFamily(indexType, otherType);
  }
}
