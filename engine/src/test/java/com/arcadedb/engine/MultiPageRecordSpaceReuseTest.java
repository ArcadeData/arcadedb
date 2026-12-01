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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deleting records that span several pages and inserting others of the same size must reuse the freed pages: a bucket
 * whose live content stays the same must not grow with every insert. The insert of a record too big for a page searched
 * the free-space map for room for the whole record (or half of it) and asked the page it chose to promise that room for
 * its head chunk, which no page can: every reused page was refused and dropped from the map, and the head chunk went to a
 * new page.
 */
class MultiPageRecordSpaceReuseTest extends TestHelper {
  private static final String TYPE       = "Big";
  // one page of the default 64 KB bucket plus a bit: the head chunk fills a page, a second chunk carries the rest
  private static final int    RECORD_LEN = 70_000;
  private static final int    LIVE       = 40;

  private static byte[] content(final int seed) {
    final byte[] b = new byte[RECORD_LEN];
    new Random(seed).nextBytes(b);
    return b;
  }

  private LocalBucket bucket() {
    return (LocalBucket) database.getSchema().getType(TYPE).getBuckets(false).getFirst();
  }

  private void churn(final int rounds, final int deletesPerTransaction, final int allowedGrowthInPages) {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create();

    final RID[] rids = new RID[LIVE];
    final int[] seeds = new int[LIVE];
    database.transaction(() -> {
      for (int i = 0; i < LIVE; i++) {
        seeds[i] = i;
        rids[i] = database.newDocument(TYPE).set("b", content(i)).save().getIdentity();
      }
    });
    final int loadedPages = bucket().getTotalPages();

    final Random random = new Random(7);
    for (int round = 0; round < rounds; round++)
      database.transaction(() -> {
        for (int k = 0; k < deletesPerTransaction; k++) {
          final int victim = random.nextInt(LIVE);
          database.deleteRecord(rids[victim].asDocument());
          final int seed = nextSeed();
          seeds[victim] = seed;
          rids[victim] = database.newDocument(TYPE).set("b", content(seed)).save().getIdentity();
        }
      });

    assertThat(bucket().getTotalPages())
        .as("the live content is %d records of %d bytes before and after %d rounds, so the bucket may not keep growing "
            + "(it had %d pages once loaded)", LIVE, RECORD_LEN, rounds, loadedPages)
        .isLessThanOrEqualTo(loadedPages + allowedGrowthInPages);

    // count(@rid) scans the records: countType() would answer from the bucket counter without looking at them
    assertThat(database.query("sql", "select count(@rid) as c from " + TYPE).next().<Long>getProperty("c")).isEqualTo((long) LIVE);
    for (int i = 0; i < LIVE; i++) {
      final byte[] stored = rids[i].asDocument().getBinary("b");
      assertThat(Arrays.equals(stored, content(seeds[i]))).as("record %s keeps its content", rids[i]).isTrue();
    }
  }

  private int seedCounter = LIVE;

  private int nextSeed() {
    return seedCounter++;
  }

  @Test
  void deleteThenInsertInSeparateTransactionsReusesTheFreedPages() {
    churn(150, 1, 6);
  }

  @Test
  void deleteThenInsertInBatchesReusesTheFreedPages() {
    churn(30, 8, 30);
  }

  @Test
  void aReusedPageTakesTheHeadChunkOfAMultiPageRecord() {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create();
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(TYPE).set("b", content(1)).save().getIdentity());
    final int pages = bucket().getTotalPages();
    database.transaction(() -> database.deleteRecord(rid[0].asDocument()));

    final MutableDocument[] again = new MutableDocument[1];
    database.transaction(() -> again[0] = database.newDocument(TYPE).set("b", content(2)).save());

    assertThat(bucket().getTotalPages()).as("both pages of the deleted record are free for the new one").isEqualTo(pages);
    assertThat(Arrays.equals(again[0].getIdentity().asDocument().getBinary("b"), content(2))).isTrue();
  }
}
