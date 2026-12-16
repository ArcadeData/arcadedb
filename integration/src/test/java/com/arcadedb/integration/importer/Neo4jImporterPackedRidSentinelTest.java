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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.integration.TestHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Found while working on issue #15210: the Neo4j importer packs the RID of every vertex into a long and keeps it in a map
 * whose "not found" answer is {@code Long.MIN_VALUE}. The packing used all 64 bits, so the first record of the bucket whose
 * id has only the top bucket bit set (bucket 512 with the default 10 bucket bits) packed to exactly {@code Long.MIN_VALUE}:
 * the vertex was created, and every relationship naming it was skipped as "vertex not found". A position past the bits
 * left to it was truncated silently, attaching the relationships of the vertex to another record.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Neo4jImporterPackedRidSentinelTest {
  private static final String DB_PATH = "target/databases/neo4j-packed-rid-sentinel";

  @BeforeEach
  @AfterEach
  void cleanUp() {
    TestHelper.checkActiveDatabases();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
  }

  @Test
  void noRecordPacksToTheMissingMarker() {
    try (final Database db = new DatabaseFactory(DB_PATH).create()) {
      final Neo4jImporter importer = new Neo4jImporter(db, new ImporterContext());

      // THE RECORD THAT USED TO PACK TO Long.MIN_VALUE, AND THE CORNERS OF THE RANGE
      for (final RID rid : new RID[] { new RID(512, 0), new RID(0, 0), new RID(1023, 0), new RID(1023, (1L << 53) - 1),
          new RID(512, 123_456_789L) }) {
        final long packed = importer.packRID(rid);
        assertThat(packed).isNotEqualTo(Neo4jImporter.LongLongMap.EMPTY);
        assertThat(packed).isNotNegative();
        assertThat(importer.unpackRID(packed)).isEqualTo(rid);
      }

      // NOT TRUNCATED INTO ANOTHER RECORD
      assertThatThrownBy(() -> importer.packRID(new RID(1, 1L << 53))).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("exceeds");
      assertThatThrownBy(() -> importer.packRID(new RID(1024, 0))).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("exceeds");
    }
  }
}
