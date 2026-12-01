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
package com.arcadedb.integration.importer;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class AnalyzedSchema {
  private final Map<String, AnalyzedEntity> entities = new LinkedHashMap<>();
  private final Map<String, List<String>>  headerNames = new LinkedHashMap<>();
  private final long                        maxValueSampling;

  public AnalyzedSchema(final long maxValueSampling) {
    this.maxValueSampling = maxValueSampling;
  }

  public AnalyzedEntity getOrCreateEntity(final String entityName, final AnalyzedEntity.EntityType entityType) {
    return entities.computeIfAbsent(entityName, n -> new AnalyzedEntity(n, entityType, maxValueSampling));
  }

  public void endParsing() {
    for (final AnalyzedEntity entity : entities.values())
      for (final AnalyzedProperty property : entity.getProperties())
        property.endParsing();
  }

  public Collection<AnalyzedEntity> getEntities() {
    return entities.values();
  }

  /**
   * Remembers the column names the header of the source of {@code entityName} declares. They exist even when no row ever
   * created the entity, or when the rows sampled by the analysis left a column without a property.
   */
  public void setHeaderNames(final String entityName, final List<String> names) {
    headerNames.put(entityName, List.copyOf(names));
  }

  /** @return the column names the header declares, {@code null} when the analysis saw no header */
  public List<String> getHeaderNames(final String entityName) {
    return headerNames.get(entityName);
  }

  public AnalyzedEntity getEntity(final String name) {
    return entities.get(name);
  }
}
