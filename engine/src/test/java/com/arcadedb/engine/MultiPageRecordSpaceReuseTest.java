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
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.NeedRetryException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deleting records that span several pages and inserting others of the same size must reuse the freed pages: a bucket
 * whose live content stays the same must not grow with every insert. The insert of a record too big for a page searched
 * the free-space map for room for the whole record (or half of it) and asked the page it chose to promise that room for
 * its head chunk, which no page can: every reused page was refused and dropped from the map, and the head chunk went to a
 * new page. The chunks that follow the head of a chain of more than about two pages searched for the whole remainder, or
 * half of it, which no page offers either, so each of them opened a new page too.
 */
class MultiPageRecordSpaceReuseTest extends TestHelper {
  private static final String TYPE       = "Big";
  // one page of the default 64 KB bucket plus a bit: the head chunk fills a page, a second chunk carries the rest
  private static final int    RECORD_LEN = 70_000;
  private static final int    LIVE       = 40;
  private static final int    ATTEMPTS   = 50;

  /**
   * A set of live records of one type, held in one bucket, whose slots are replaced one by one. A record is described by its
   * seed (its bytes are drawn from it) and its length, so any of them can be checked byte by byte at any time.
   */
  private final class LiveSet {
    private final String        type;
    private final int[]         lengths;
    private final RID[]         rids;
    private final int[]         seeds;
    private final int[]         lens;
    private final AtomicInteger nextSeed;

    private LiveSet(final String type, final int count, final int... lengths) {
      this.type = type;
      this.lengths = lengths;
      this.rids = new RID[count];
      this.seeds = new int[count];
      this.lens = new int[count];
      this.nextSeed = new AtomicInteger(count);

      database.getSchema().buildDocumentType().withName(type).withTotalBuckets(1).create();
      database.transaction(() -> {
        for (int i = 0; i < count; i++) {
          seeds[i] = i;
          lens[i] = lengthOf(i);
          rids[i] = insert(i, lens[i]);
        }
      });
    }

    private int lengthOf(final int seed) {
      return lengths[seed % lengths.length];
    }

    private RID insert(final int seed, final int length) {
      return database.newDocument(type).set("b", content(seed, length)).save().getIdentity();
    }

    private LocalBucket bucket() {
      return (LocalBucket) database.getSchema().getType(type).getBuckets(false).getFirst();
    }

    /** Deletes the records of {@code slots} and inserts, for each, a new one in the same transaction. */
    private void replace(final int... slots) {
      final int[] newSeeds = new int[slots.length];
      final int[] newLens = new int[slots.length];
      final RID[] newRids = new RID[slots.length];
      for (int k = 0; k < slots.length; k++) {
        newSeeds[k] = nextSeed.getAndIncrement();
        newLens[k] = lengthOf(newSeeds[k]);
      }
      // the lambda may run again after a conflict, so the state of the set is only touched once the transaction committed
      database.transaction(() -> {
        for (int k = 0; k < slots.length; k++) {
          database.deleteRecord(rids[slots[k]].asDocument());
          newRids[k] = insert(newSeeds[k], newLens[k]);
        }
      }, false, ATTEMPTS);
      for (int k = 0; k < slots.length; k++) {
        rids[slots[k]] = newRids[k];
        seeds[slots[k]] = newSeeds[k];
        lens[slots[k]] = newLens[k];
      }
    }

    /** Gives the record of {@code slot} the new length, as an update. */
    private void resize(final int slot, final int length) {
      final int seed = nextSeed.getAndIncrement();
      database.transaction(() -> {
        final MutableDocument doc = rids[slot].asDocument().modify();
        doc.set("b", content(seed, length));
        doc.save();
      }, false, ATTEMPTS);
      seeds[slot] = seed;
      lens[slot] = length;
    }

    /** The RIDs a save hands out stay bound to the database that created them: once it is reopened, plain ones are needed. */
    private void rebindToTheReopenedDatabase() {
      for (int i = 0; i < rids.length; i++)
        rids[i] = new RID(rids[i].getBucketId(), rids[i].getPosition());
    }

    private void verifySlot(final int slot) {
      final byte[] stored = rids[slot].asDocument().getBinary("b");
      assertThat(stored).as("record %s keeps its content", rids[slot]).isEqualTo(content(seeds[slot], lens[slot]));
    }

    private void verifyAll() {
      // count(@rid) scans the records: countType() would answer from the bucket counter without looking at them
      assertThat(database.query("sql", "select count(@rid) as c from " + type).next().<Long>getProperty("c")).isEqualTo(
          (long) rids.length);
      for (int i = 0; i < rids.length; i++)
        verifySlot(i);
    }

    /** {@code count} distinct slots, so that a transaction never deletes a record it inserted itself. */
    private int[] pickSlots(final Random random, final int count) {
      final List<Integer> all = new ArrayList<>(rids.length);
      for (int i = 0; i < rids.length; i++)
        all.add(i);
      final int[] slots = new int[count];
      for (int k = 0; k < count; k++)
        slots[k] = all.remove(random.nextInt(all.size()));
      return slots;
    }
  }

  private static byte[] content(final int seed, final int length) {
    final byte[] b = new byte[length];
    new Random(seed).nextBytes(b);
    return b;
  }

  private void churn(final int rounds, final int deletesPerTransaction, final int allowedGrowthInPages, final int... lengths) {
    final LiveSet live = new LiveSet(TYPE, LIVE, lengths);
    final int loadedPages = live.bucket().getTotalPages();

    final Random random = new Random(7);
    for (int round = 0; round < rounds; round++)
      live.replace(live.pickSlots(random, deletesPerTransaction));

    assertThat(live.bucket().getTotalPages())
        .as("the live content is %d records of %s bytes before and after %d rounds, so the bucket may not keep growing "
            + "(it had %d pages once loaded)", LIVE, Arrays.toString(lengths), rounds, loadedPages)
        .isLessThanOrEqualTo(loadedPages + allowedGrowthInPages);

    live.verifyAll();
  }

  @Test
  void deleteThenInsertInSeparateTransactionsReusesTheFreedPages() {
    churn(150, 1, 6, RECORD_LEN);
  }

  @Test
  void deleteThenInsertInBatchesReusesTheFreedPages() {
    churn(30, 8, 30, RECORD_LEN);
  }

  /** A remainder bigger than a page: the head chunk fills one page, then two pages of chunks follow. */
  @Test
  void recordsOfThreePagesReuseTheFreedPages() {
    churn(60, 1, 10, 150_000);
  }

  /** The chain has a head, two chunks that fill a page each and a tail: the pages of a chain of four are all to be reused. */
  @Test
  void recordsOfFourPagesReuseTheFreedPages() {
    churn(60, 1, 10, 200_000);
  }

  @Test
  void recordsOfSeveralPagesDeletedAndInsertedInBatchesReuseTheFreedPages() {
    churn(20, 6, 40, 150_000, 200_000);
  }

  /** Records that fit a page, that need two and that need several, together: whatever a delete frees, an insert may take. */
  @Test
  void recordsOfMixedSizesReuseTheFreedPages() {
    churn(120, 2, 30, 300, 10_000, 70_000, 130_000, 190_000, 40_000, 250_000, 64_000);
  }

  @Test
  void aReusedPageTakesTheHeadChunkOfAMultiPageRecord() {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create();
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(TYPE).set("b", content(1, RECORD_LEN)).save().getIdentity());
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType(TYPE).getBuckets(false).getFirst();
    final int pages = bucket.getTotalPages();
    database.transaction(() -> database.deleteRecord(rid[0].asDocument()));

    final MutableDocument[] again = new MutableDocument[1];
    database.transaction(() -> again[0] = database.newDocument(TYPE).set("b", content(2, RECORD_LEN)).save());

    assertThat(bucket.getTotalPages()).as("both pages of the deleted record are free for the new one").isEqualTo(pages);
    assertThat(again[0].getIdentity().asDocument().getBinary("b")).isEqualTo(content(2, RECORD_LEN));
  }

  /** Every page of a chain of four is free again after the delete, and the same chain written again takes exactly those. */
  @Test
  void aChainOfSeveralPagesIsWrittenAgainOnTheSamePages() {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create();
    final int length = 200_000;
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(TYPE).set("b", content(1, length)).save().getIdentity());
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType(TYPE).getBuckets(false).getFirst();
    final int pages = bucket.getTotalPages();
    assertThat(pages).as("the record is a chain of several pages").isGreaterThanOrEqualTo(4);

    for (int round = 0; round < 5; round++) {
      database.transaction(() -> database.deleteRecord(rid[0].asDocument()));
      final int seed = 10 + round;
      database.transaction(() -> rid[0] = database.newDocument(TYPE).set("b", content(seed, length)).save().getIdentity());

      assertThat(bucket.getTotalPages()).as("round %d: the pages of the deleted chain are free for the new one", round)
          .isEqualTo(pages);
      assertThat(rid[0].asDocument().getBinary("b")).isEqualTo(content(seed, length));
    }
  }

  /**
   * The chunks an update adds to a record that outgrows its page are searched like the ones of an insert: a record that
   * grows to three pages and shrinks again, over and over, leaves the pages it used for the next one.
   */
  @Test
  void aRecordGrownOverSeveralPagesByUpdatesAndShrunkAgainReusesThePages() {
    final LiveSet live = new LiveSet(TYPE, LIVE, 2_000);
    final int loadedPages = live.bucket().getTotalPages();

    final Random random = new Random(11);
    for (int round = 0; round < 60; round++) {
      final int slot = random.nextInt(LIVE);
      for (final int length : new int[] { 150_000, 70_000, 200_000, 2_000 }) {
        live.resize(slot, length);
        live.verifySlot(slot);
      }
    }

    assertThat(live.bucket().getTotalPages())
        .as("the live content is %d records of 2000 bytes again after 60 rounds of growing one to 200000 and back "
            + "(it had %d pages once loaded)", LIVE, loadedPages)
        .isLessThanOrEqualTo(loadedPages + 10);
    live.verifyAll();
  }

  /** A record deleted and inserted again at every size where a record stops fitting a page and starts being a chain. */
  @Test
  void recordsAroundTheCapacityOfAPageReuseTheFreedPages() {
    database.getSchema().buildDocumentType().withName("Probe").withTotalBuckets(1).create();
    final LocalBucket probe = (LocalBucket) database.getSchema().getType("Probe").getBuckets(false).getFirst();
    // what an empty page of the bucket offers a record: the room behind its header and its record table
    final int room = probe.getPageSize() - BasePage.PAGE_HEADER_SIZE - LocalBucket.PAGE_RECORD_TABLE_OFFSET
        - probe.getMaxRecordsInPage() * Binary.INT_SERIALIZED_SIZE;

    final Random random = new Random(3);
    for (int delta = -80; delta <= 40; delta++) {
      final int length = room + delta;
      final LiveSet live = new LiveSet("Around" + (delta + 80), 5, length);
      final int loadedPages = live.bucket().getTotalPages();
      for (int round = 0; round < 12; round++)
        live.replace(live.pickSlots(random, 1));
      assertThat(live.bucket().getTotalPages())
          .as("5 live records of %d bytes (%d around the room of an empty page) before and after 12 rounds, "
              + "it had %d pages once loaded", length, delta, loadedPages)
          .isLessThanOrEqualTo(loadedPages + 2);
      live.verifyAll();
    }
  }

  /**
   * Writers that delete and insert big records at the same time, each taking the pages the others just freed: a page that one
   * of them was promised is refused to the others, and the content of every record is what its writer wrote, whatever
   * pages it landed on (the integrity check that ends every test of this class looks at the chains too).
   * <p>
   * The size of the bucket is deliberately not asserted here: a writer that loses a page-level conflict is rolled back and
   * runs again, and what its first attempt took from the free-space map and the page numbers it reserved are not given back
   * (#14739, #14427), so the bucket of concurrent writers grows with their conflicts whatever the allocator does with the
   * pages that were freed. Without conflicts it does not: the same writers under one lock grow it by 2 pages in 800 rounds.
   */
  @Test
  void concurrentDeletesAndInsertsOfBigRecordsKeepTheContentOfEveryRecord() throws Exception {
    final int threads = 4;
    final int roundsPerThread = 25;
    final LiveSet live = new LiveSet(TYPE, LIVE, RECORD_LEN, 150_000, 130_000, 2_000, 200_000);

    final List<Throwable> errors = new CopyOnWriteArrayList<>();
    final List<Thread> workers = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      final int thread = t;
      final Thread worker = new Thread(() -> {
        final Random random = new Random(100 + thread);
        // every writer owns the slots congruent to its number: they do not delete each other's records, they only share pages
        for (int round = 0; round < roundsPerThread && errors.isEmpty(); round++) {
          final int slot = thread + threads * random.nextInt(LIVE / threads);
          try {
            live.replace(slot);
          } catch (final NeedRetryException e) {
            // the transaction gave up after its attempts and the record is untouched: the next round starts from it
          } catch (final Throwable e) {
            errors.add(e);
          }
        }
      });
      workers.add(worker);
      worker.start();
    }
    for (final Thread worker : workers)
      worker.join();

    assertThat(errors).isEmpty();
    live.verifyAll();
  }

  /** What a reused page holds is on disk: the records read the same after the database was closed and opened again. */
  @Test
  void theRecordsOnReusedPagesReadTheSameAfterTheDatabaseIsReopened() {
    final LiveSet live = new LiveSet(TYPE, LIVE, RECORD_LEN, 150_000, 200_000);
    final Random random = new Random(5);
    for (int round = 0; round < 40; round++)
      live.replace(live.pickSlots(random, 2));
    final int pages = live.bucket().getTotalPages();

    reopenDatabase();
    live.rebindToTheReopenedDatabase();

    assertThat(live.bucket().getTotalPages()).isEqualTo(pages);
    live.verifyAll();
  }

  /**
   * The churn only ever reached the WAL when the process died: the chains written on pages that were freed by earlier deletes
   * are replayed from it, and every record reads as it was committed.
   */
  @Test
  void theChainsWrittenOnReusedPagesAreRecoveredFromTheWalAfterACrash() {
    final LiveSet live = new LiveSet(TYPE, LIVE, RECORD_LEN, 150_000, 200_000);
    // the load reaches the disk with the close, the churn below the WAL only
    reopenDatabase();
    live.rebindToTheReopenedDatabase();
    assertThat(PageManager.INSTANCE.getFlushThread().setSuspended(database, true))
        .as("flush suspension must engage or the pages could reach disk, invalidating the test").isTrue();

    final Random random = new Random(9);
    for (int round = 0; round < 30; round++)
      live.replace(live.pickSlots(random, 2));
    final int pages = live.bucket().getTotalPages();

    ((DatabaseInternal) database).kill();
    reopenDatabase();
    live.rebindToTheReopenedDatabase();

    assertThat(live.bucket().getTotalPages()).isEqualTo(pages);
    live.verifyAll();
  }
}
