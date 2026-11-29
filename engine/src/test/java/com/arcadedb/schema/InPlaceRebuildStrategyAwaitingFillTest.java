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

import com.arcadedb.TestHelper;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link InPlaceRebuildStrategy#repairsMissingBucketIndexes()} restates which bucket index kinds keep the awaiting-fill flag
 * ({@link IndexInternal#setAwaitingFill}). The two must agree for every kind rebuilt in place: a kind that claims the repair but
 * cannot keep the flag fails REBUILD INDEX with "cannot await a fill" (issue #13350), and a kind that keeps the flag but denies the
 * repair is dropped and created again for nothing.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class InPlaceRebuildStrategyAwaitingFillTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(strings = { "LSM_TREE", "HASH", "FULL_TEXT", "GEOSPATIAL", "LSM_VECTOR" })
  void repairsMissingBucketIndexesAgreesWithTheAwaitingFillFlag(final String kind) {
    final String typeName = "Doc_" + kind;
    database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
    final String indexName;
    if (kind.equals("LSM_VECTOR")) {
      database.command("sql", "CREATE PROPERTY " + typeName + ".p ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON " + typeName + " (p) LSM_VECTOR METADATA { \"dimensions\": 2, \"similarity\": \"EUCLIDEAN\" }");
    } else {
      database.command("sql", "CREATE PROPERTY " + typeName + ".p STRING");
      database.command("sql", "CREATE INDEX ON " + typeName + " (p) " + (kind.equals("LSM_TREE") ? "NOTUNIQUE" : kind.equals("HASH") ?
          "NOTUNIQUE_HASH" : kind));
    }
    indexName = typeName + "[p]";

    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(indexName);
    final IndexInternal onBucket = typeIndex.getIndexesOnBuckets()[0];
    final InPlaceRebuildStrategy strategy = InPlaceRebuildStrategy.of(onBucket);
    assertThat(strategy).as("the scan still reaches the strategy of a %s bucket index", kind).isNotNull();

    boolean keepsTheFlag;
    try {
      onBucket.setAwaitingFill(true);
      keepsTheFlag = onBucket.isAwaitingFill();
      onBucket.setAwaitingFill(false);
    } catch (final UnsupportedOperationException e) {
      keepsTheFlag = false;
    }

    assertThat(strategy.repairsMissingBucketIndexes()).as("%s: repairsMissingBucketIndexes() vs setAwaitingFill()", kind)
        .isEqualTo(keepsTheFlag);
  }
}
