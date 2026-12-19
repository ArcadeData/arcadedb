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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Keyset pagination by record id, {@code SELECT FROM T WHERE @rid > :last LIMIT n}, is a scan of the bucket with a filter.
 * The scan used to start at the first record of the bucket and load every record before the bound only for the filter to
 * reject it, so the page at position p cost p records and paging through a type of N records cost N squared / page size.
 * The scan now starts at the page the bound lies in.
 * <p>
 * The cost is counted in records the scan reads (the database's {@code readRecord} counter), not in time.
 */
class RidRangeScanTest extends TestHelper {
  private static final int RECORDS = 20_000;

  private static long recordsRead(final Database db) {
    return (long) db.getStats().get("readRecord");
  }

  private List<RID> load(final String type, final int buckets) {
    database.getSchema().createDocumentType(type, buckets);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(type).set("id", i).save();
    });
    final List<RID> rids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM " + type)) {
      while (rs.hasNext())
        rids.add(rs.next().getProperty("r"));
    }
    rids.sort(Comparator.naturalOrder());
    return rids;
  }

  private List<RID> rids(final String sql, final Object... args) {
    return identities(database.query("sql", sql, args));
  }

  private List<RID> rids(final String sql, final Map<String, Object> args) {
    return identities(database.query("sql", sql, args));
  }

  private static List<RID> identities(final ResultSet resultSet) {
    final List<RID> out = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext())
        out.add(resultSet.next().getIdentity().get());
    }
    return out;
  }

  @Test
  void aKeysetPageNearTheEndOfTheBucketDoesNotReadTheRecordsBeforeIt() {
    final List<RID> all = load("Tail", 1);
    final RID last = all.get(RECORDS - 51);

    final long before = recordsRead(database);
    final List<RID> page = rids("SELECT FROM Tail WHERE @rid > " + last + " LIMIT 100");
    final long read = recordsRead(database) - before;

    assertThat(page).containsExactlyElementsOf(all.subList(RECORDS - 50, RECORDS));
    assertThat(read).as("records read to serve the last page of %d", RECORDS).isLessThan(RECORDS / 4);
  }

  @Test
  void anUpperBoundStopsTheScanAtItsPage() {
    final List<RID> all = load("Head", 1);
    final RID bound = all.get(50);

    final long before = recordsRead(database);
    final List<RID> page = rids("SELECT FROM Head WHERE @rid < " + bound);
    final long read = recordsRead(database) - before;

    assertThat(page).containsExactlyElementsOf(all.subList(0, 50));
    assertThat(read).as("records read below position 50 of %d", RECORDS).isLessThan(RECORDS / 4);
  }

  @Test
  void aBoundBoundToAParameterNarrowsTheScanToo() {
    final List<RID> all = load("Param", 1);
    final RID last = all.get(RECORDS - 11);

    final long before = recordsRead(database);
    final List<RID> page = rids("SELECT FROM Param WHERE @rid > ? LIMIT 100", last);
    final long read = recordsRead(database) - before;

    assertThat(page).containsExactlyElementsOf(all.subList(RECORDS - 10, RECORDS));
    assertThat(read).isLessThan(RECORDS / 4);
  }

  @Test
  void everyBoundaryOfEveryOperatorAnswersWhatAFullScanAnswers() {
    final List<RID> all = load("Edges", 1);
    final int perPage = ((LocalBucket) database.getSchema().getType("Edges").getBuckets(false).getFirst()).getMaxRecordsInPage();
    final List<Integer> indexes = new ArrayList<>(List.of(0, 1, 2, RECORDS - 2, RECORDS - 1));
    // The records on either side of a page boundary: the scan skips whole pages, so a bound lying on one is what can go wrong
    for (int i = 1; i < all.size(); i++)
      if (all.get(i).getPosition() % perPage <= 1 || all.get(i).getPosition() % perPage == perPage - 1)
        indexes.add(i);

    for (final int i : indexes) {
      final RID bound = all.get(i);
      assertThat(rids("SELECT FROM Edges WHERE @rid > " + bound)).as("> %s", bound).containsExactlyElementsOf(all.subList(i + 1, RECORDS));
      assertThat(rids("SELECT FROM Edges WHERE @rid >= " + bound)).as(">= %s", bound).containsExactlyElementsOf(all.subList(i, RECORDS));
      assertThat(rids("SELECT FROM Edges WHERE @rid < " + bound)).as("< %s", bound).containsExactlyElementsOf(all.subList(0, i));
      assertThat(rids("SELECT FROM Edges WHERE @rid <= " + bound)).as("<= %s", bound).containsExactlyElementsOf(all.subList(0, i + 1));
    }

    final RID from = all.get(perPage + 3);
    final RID to = all.get(3 * perPage - 1);
    assertThat(rids("SELECT FROM Edges WHERE @rid >= " + from + " AND @rid < " + to + " AND id >= 0"))
        .containsExactlyElementsOf(all.subList(perPage + 3, 3 * perPage - 1));
  }

  @Test
  void aTypeOfSeveralBucketsKeepsTheBoundsOfEachBucket() {
    final List<RID> all = load("Spread", 4);
    for (final int i : new int[] { 0, 7, RECORDS / 3, RECORDS / 2, RECORDS - 1 }) {
      final RID bound = all.get(i);
      assertThat(rids("SELECT FROM Spread WHERE @rid > " + bound)).as("> %s", bound).containsExactlyInAnyOrderElementsOf(all.subList(i + 1, RECORDS));
      assertThat(rids("SELECT FROM Spread WHERE @rid <= " + bound)).as("<= %s", bound).containsExactlyInAnyOrderElementsOf(all.subList(0, i + 1));
    }
    final RID low = all.get(RECORDS / 4);
    final RID high = all.get(3 * RECORDS / 4);
    assertThat(rids("SELECT FROM Spread WHERE @rid > " + low + " AND @rid < " + high))
        .containsExactlyInAnyOrderElementsOf(all.subList(RECORDS / 4 + 1, 3 * RECORDS / 4));
  }

  /**
   * A parallel scan (#8523) hands every bucket step a page range of its own: the {@code @rid} bounds are intersected with
   * it, so a range that lies wholly outside the bounds reads nothing and the rows are still the sequential scan's.
   */
  @Test
  void theBoundsIntersectThePageRangeOfAParallelScan() {
    // Units of two pages, so the few pages of the fixture are cut in many ranges scanned in parallel
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    final List<RID> all = load("Units", 1);
    final int perPage = ((LocalBucket) database.getSchema().getType("Units").getBuckets(false).getFirst()).getMaxRecordsInPage();
    assertThat(RECORDS / perPage).as("pages of the fixture").isGreaterThanOrEqualTo(4);

    final RID last = all.get(RECORDS - 51);
    final String keyset = "SELECT FROM Units WHERE @rid > " + last + " LIMIT 100";
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + keyset)) {
      assertThat(rs.next().<String>getProperty("executionPlanAsString")).contains("(parallel)");
    }

    final long before = recordsRead(database);
    final List<RID> page = rids(keyset);
    final long read = recordsRead(database) - before;
    assertThat(page).containsExactlyElementsOf(all.subList(RECORDS - 50, RECORDS));
    assertThat(read).as("records read to serve the last page of %d in parallel", RECORDS).isLessThan(RECORDS / 4);

    // Bounds that start inside one range and end inside another, and bounds on the first and last record
    for (final int[] range : new int[][] { { perPage + 3, 3 * perPage - 1 }, { 1, 2 * perPage }, { 0, RECORDS - 1 },
        { 2 * perPage - 1, 2 * perPage } })
      assertThat(rids("SELECT FROM Units WHERE @rid >= " + all.get(range[0]) + " AND @rid < " + all.get(range[1])))
          .as("[%s, %s)", all.get(range[0]), all.get(range[1]))
          .containsExactlyElementsOf(all.subList(range[0], range[1]));
    assertThat(rids("SELECT FROM Units WHERE @rid <= " + all.get(perPage))).containsExactlyElementsOf(all.subList(0, perPage + 1));
  }

  /**
   * A bound past the last page of the bucket, {@code Long.MAX_VALUE} as "to the end of the bucket" included, names a page
   * number no {@code int} holds: the scan must run to the end of the bucket (or, for a lower bound, find nothing) rather than
   * stop at the page the number wraps to.
   */
  @Test
  void aBoundFarPastTheEndOfTheBucketDoesNotWrapToOneOfItsPages() {
    final List<RID> all = load("Far", 1);
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType("Far").getBuckets(false).getFirst();
    final long perPage = bucket.getMaxRecordsInPage();
    final long[] positions = { Long.MAX_VALUE, // page + 1 wraps to 0 when the records per page are a power of two
        perPage << 32, // page 2^32, which wraps to the first page
        (perPage << 32) + perPage, perPage * Integer.MAX_VALUE, RECORDS * 100L };

    // Units of two pages, so the parallel runs intersect the bounds with the page range of each unit
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    for (final boolean parallel : new boolean[] { false, true }) {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, parallel);
      try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT FROM Far WHERE @rid >= " + all.getFirst())) {
        assertThat(rs.next().<String>getProperty("executionPlanAsString").contains("(parallel)")).isEqualTo(parallel);
      }
      for (final long position : positions) {
        final RID bound = new RID(bucket.getFileId(), position);
        for (final String target : new String[] { "Far", "BUCKET:" + bucket.getName() }) {
          final String select = "SELECT FROM " + target + " WHERE @rid ";
          assertThat(rids(select + "<= ?", bound)).as("%s <= %s", target, bound).containsExactlyElementsOf(all);
          assertThat(rids(select + "< ?", bound)).as("%s < %s", target, bound).containsExactlyElementsOf(all);
          assertThat(rids(select + "> ?", bound)).as("%s > %s", target, bound).isEmpty();
          assertThat(rids(select + ">= ?", bound)).as("%s >= %s", target, bound).isEmpty();
        }
      }
    }
  }

  /** The same statement text executed with another bound must not read the buckets the first bound selected. */
  @Test
  void aBoundParameterIsResolvedByEveryExecutionOfATypeOfSeveralBuckets() {
    final List<RID> all = load("Cached", 4);
    for (final int i : new int[] { RECORDS - 51, 50, RECORDS / 2, 0 }) {
      assertThat(rids("SELECT FROM Cached WHERE @rid > ?", all.get(i))).as("> %s", all.get(i))
          .containsExactlyInAnyOrderElementsOf(all.subList(i + 1, RECORDS));
      assertThat(rids("SELECT FROM Cached WHERE @rid < :bound", Map.of("bound", all.get(i)))).as("< %s", all.get(i))
          .containsExactlyInAnyOrderElementsOf(all.subList(0, i));
    }

    // The source of a DELETE is planned, and cached, the same way
    for (final int i : new int[] { 10, RECORDS / 2 })
      database.transaction(() -> database.command("sql", "DELETE FROM Cached WHERE @rid < ?", all.get(i)).close());
    assertThat(rids("SELECT FROM Cached")).containsExactlyInAnyOrderElementsOf(all.subList(RECORDS / 2, RECORDS));
  }

  @Test
  void aBucketTargetStartsAndEndsAtThePagesOfItsBounds() {
    final List<RID> all = load("Direct", 1);
    final Bucket bucket = database.getSchema().getType("Direct").getBuckets(false).getFirst();
    final RID last = all.get(RECORDS - 51);
    final RID first = all.get(50);

    for (final String target : new String[] { "BUCKET:" + bucket.getName(), "BUCKET:" + bucket.getFileId() }) {
      // Twice with different bounds under the same text: a cached plan must resolve the bound of its own execution
      final String keyset = "SELECT FROM " + target + " WHERE @rid > ? LIMIT 100";
      long before = recordsRead(database);
      assertThat(rids(keyset, last)).containsExactlyElementsOf(all.subList(RECORDS - 50, RECORDS));
      assertThat(recordsRead(database) - before).as("last page of %s", target).isLessThan(RECORDS / 4);
      assertThat(rids(keyset, first)).containsExactlyElementsOf(all.subList(51, 151));

      before = recordsRead(database);
      assertThat(rids("SELECT FROM " + target + " WHERE @rid < ?", first)).containsExactlyElementsOf(all.subList(0, 50));
      assertThat(recordsRead(database) - before).as("first page of %s", target).isLessThan(RECORDS / 4);

      assertThat(rids("SELECT FROM " + target + " WHERE @rid > ? ORDER BY @rid DESC", last))
          .containsExactlyElementsOf(all.subList(RECORDS - 50, RECORDS).reversed());
      assertThat(rids("SELECT FROM " + target + " WHERE @rid > ? OR id < 3", last)).hasSize(53);
    }
  }

  @Test
  void aListOfBucketsReadsOnlyTheBucketsAndPagesTheBoundsName() {
    final List<RID> all = load("Listed", 2);
    final List<Bucket> buckets = database.getSchema().getType("Listed").getBuckets(false);
    final String target = "BUCKET:[" + buckets.get(0).getName() + "," + buckets.get(1).getName() + "]";

    // The last records of the second bucket: the first bucket lies wholly before the bound
    long before = recordsRead(database);
    assertThat(rids("SELECT FROM " + target + " WHERE @rid > ?", all.get(RECORDS - 51)))
        .containsExactlyInAnyOrderElementsOf(all.subList(RECORDS - 50, RECORDS));
    assertThat(recordsRead(database) - before).isLessThan(RECORDS / 4);

    // The same with the order reversed, and the first records of the first bucket, with the second one wholly after the bound
    assertThat(rids("SELECT FROM " + target + " WHERE @rid > ? ORDER BY @rid DESC", all.get(RECORDS - 51)))
        .containsExactlyElementsOf(all.subList(RECORDS - 50, RECORDS).reversed());
    before = recordsRead(database);
    assertThat(rids("SELECT FROM " + target + " WHERE @rid < ?", all.get(50))).containsExactlyInAnyOrderElementsOf(all.subList(0, 50));
    assertThat(recordsRead(database) - before).isLessThan(RECORDS / 4);

    for (final int i : new int[] { 0, RECORDS / 3, RECORDS / 2 - 1, RECORDS / 2, RECORDS - 1 })
      assertThat(rids("SELECT FROM " + target + " WHERE @rid >= ?", all.get(i)))
          .containsExactlyInAnyOrderElementsOf(all.subList(i, RECORDS));
  }

  @Test
  void aBoundOnAnotherPropertyOrAnOrOfBoundsIsStillDecidedByTheFilter() {
    final List<RID> all = load("Other", 1);
    final RID bound = all.get(RECORDS - 101);
    assertThat(rids("SELECT FROM Other WHERE @rid > " + bound + " OR id < 3"))
        .containsExactlyInAnyOrderElementsOf(concat(all.subList(0, 3), all.subList(RECORDS - 100, RECORDS)));
    assertThat(rids("SELECT FROM Other WHERE NOT (@rid <= " + bound + ")")).containsExactlyElementsOf(all.subList(RECORDS - 100, RECORDS));
  }

  private static List<RID> concat(final List<RID> a, final List<RID> b) {
    final List<RID> out = new ArrayList<>(a);
    out.addAll(b);
    return out;
  }
}
