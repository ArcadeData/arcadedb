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
package com.arcadedb.query.opencypher.procedures.meta;

import java.util.List;

/**
 * Procedure: meta.subGraph(config) (issue #13994)
 * <p>
 * {@link MetaGraph} narrowed by the config, as APOC's {@code apoc.meta.subGraph}: {@code includeLabels} / {@code excludeLabels} (aliases
 * {@code labels} / {@code excludes}) keep the labels, and with them the relationships between kept labels; {@code includeRels} (alias
 * {@code rels}) keeps the listed relationship types and every kept node; {@code excludeRels} and {@code sample} do not narrow the answer,
 * as in APOC 5.26. LlamaIndex's {@code Neo4jPropertyGraphStore.refresh_schema} calls it with an empty config.
 * </p>
 */
public class MetaSubGraph extends MetaGraph {
  public static final String NAME = "meta.subGraph";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public String getDescription() {
    return "Returns a virtual graph of the labels and relationship types in the database, with their counts, narrowed by the config";
  }

  @Override
  boolean narrowsByConfig() {
    return true;
  }
}
