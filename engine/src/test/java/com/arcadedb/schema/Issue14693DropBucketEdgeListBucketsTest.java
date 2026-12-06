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
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.DatabaseChecker;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14693: {@code DROP BUCKET} of a bucket that was attached to a vertex type also drops the two edge-list buckets the type
 * made for it, as {@code DROP TYPE} does for the buckets of a vertex type. {@code CHECK DATABASE} then reports no unreferenced file.
 */
class Issue14693DropBucketEdgeListBucketsTest extends TestHelper {

  @Test
  void dropBucketDropsItsEdgeListBuckets() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isTrue();

    database.command("sql", "ALTER TYPE V BUCKET -eb");
    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isFalse();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();
    assertNoUnreferencedFile();

    // the name can be used again, also by another vertex type
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "CREATE VERTEX TYPE W");
    database.command("sql", "ALTER TYPE W BUCKET +eb");
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertNoUnreferencedFile();
  }

  /** The detached bucket keeps its edge-list buckets, but the type no longer counts them among its involved buckets. */
  @Test
  void detachedEdgeListBucketsLeaveTheInvolvedBucketsOfTheType() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    assertThat(involvedBucketNames("V")).contains("eb_out_edges", "eb_in_edges");

    database.command("sql", "ALTER TYPE V BUCKET -eb");

    assertThat(involvedBucketNames("V")).doesNotContain("eb", "eb_out_edges", "eb_in_edges");
    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
  }

  @Test
  void dropAfterAReopen() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "ALTER TYPE V BUCKET +eb");
    database.command("sql", "ALTER TYPE V BUCKET -eb");

    reopenDatabase();
    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isFalse();
    assertThat(database.getSchema().existsBucket("eb_in_edges")).isFalse();
    assertNoUnreferencedFile();
  }

  /** A bucket with the name of an edge-list bucket that a type owns is user data: it stays. */
  @Test
  void bucketOwnedByATypeStays() {
    database.command("sql", "CREATE BUCKET eb");
    database.command("sql", "CREATE BUCKET eb_out_edges");
    database.command("sql", "CREATE DOCUMENT TYPE D BUCKET eb_out_edges");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET x = 1"));

    database.command("sql", "DROP BUCKET eb");

    assertThat(database.getSchema().existsBucket("eb_out_edges")).isTrue();
    assertThat(database.countType("D", false)).isEqualTo(1L);
  }

  private String[] involvedBucketNames(final String typeName) {
    return database.getSchema().getType(typeName).getInvolvedBuckets().stream().map(Bucket::getName).toArray(String[]::new);
  }

  @SuppressWarnings("unchecked")
  private void assertNoUnreferencedFile() {
    final Map<String, Object> result = new DatabaseChecker(database).setVerboseLevel(0).check();
    assertThat((Collection<String>) result.get("unreferencedFiles")).isEmpty();
  }
}
