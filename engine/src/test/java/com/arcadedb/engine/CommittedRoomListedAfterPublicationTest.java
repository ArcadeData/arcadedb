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

import com.arcadedb.database.Binary;
import com.arcadedb.database.BucketPageLayoutTestSupport;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15287: the room a commit gives back to a bucket page (a delete, a shrink) is listed in the free-space statistics only
 * once the commit has published the page.
 * <p>
 * The commit used to list it in its first phase, while every other transaction still read the page as it was before the commit.
 * An allocation that probed the page in that window found the deleted records still there, took the entry for an over-statement
 * and lowered it, and nothing listed the page again once the commit published it: under concurrent writers the pages a commit
 * emptied stayed empty while the bucket kept growing. The window is opened here by driving the two commit phases by hand.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CommittedRoomListedAfterPublicationTest extends BucketPageLayoutTestSupport {
  private static final String TYPE         = "Freed";
  private static final int    RECORDS      = 18;
  private static final int    DELETED      = 12;
  private static final int    RECORD_SIZE  = 3_000;
  /** Fits page 0 once the deletes are published, and neither it nor its half fits page 0 before. */
  private static final int    REQUEST_SIZE = 30_000;

  private LocalBucket bucket;
  private List<RID>   rids;

  @BeforeEach
  void fillFirstPage() {
    database.transaction(() -> database.getSchema().createDocumentType(TYPE, 1).createProperty("v", Type.STRING));
    bucket = bucketOf(TYPE);
    rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        rids.add(database.newDocument(TYPE).set("v", String.valueOf((char) ('a' + i)).repeat(RECORD_SIZE)).save().getIdentity());
    });
    for (final RID rid : rids)
      assertThat(pageOf(rid)).as("the fixture keeps every record on page 0").isZero();
    assertThat(committedRoomOfFirstPage()).as("neither the request nor its half fits page 0 before the deletes")
        .isLessThan(REQUEST_SIZE / 2);
  }

  /**
   * The window itself: an allocation of another transaction probes page 0 between the two phases of the commit that empties it.
   * Once the commit is published the entry of page 0 is the room the page has, and the next record that needs it lands there.
   */
  @Test
  void anAllocationBetweenTheTwoPhasesDoesNotDropTheRoomTheCommitGivesBack() {
    database.begin();
    for (int i = 0; i < DELETED; i++)
      rids.get(i).asDocument().delete();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
    assertThat(phase1).isNotNull();

    // Another transaction asks for room while the deletes are measured but not published: page 0 still holds every record
    final RID[] probed = new RID[1];
    inAnotherThread(() -> {
      database.begin();
      try {
        probed[0] = database.newDocument(TYPE).set("v", "p".repeat(REQUEST_SIZE)).save().getIdentity();
      } finally {
        database.rollback();
      }
    });
    assertThat(pageOf(probed[0])).as("page 0 cannot take the record before the publication").isNotZero();

    tx.commit2ndPhase(phase1);

    final int room = committedRoomOfFirstPage();
    assertThat(room).as("the published deletes leave room for the record").isGreaterThan(REQUEST_SIZE + 32);
    assertThat(bucket.getFreeSpaceHintForPage(0)).as("the room the commit gave back is listed once it is published").isEqualTo(room);

    final RID[] placed = new RID[1];
    database.transaction(() -> placed[0] = database.newDocument(TYPE).set("v", "n".repeat(REQUEST_SIZE)).save().getIdentity());
    assertThat(pageOf(placed[0])).as("the next record that needs the room reuses page 0").isZero();
    checkDatabase();
  }

  /** A commit that never publishes leaves no room in the statistics that the page does not have. */
  @Test
  void aCommitThatIsNotPublishedListsNoRoom() {
    final int hintBefore = bucket.getFreeSpaceHintForPage(0);

    database.begin();
    for (int i = 0; i < DELETED; i++)
      rids.get(i).asDocument().delete();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    assertThat(tx.commit1stPhase(true)).isNotNull();
    tx.rollback();

    assertThat(bucket.getFreeSpaceHintForPage(0)).as("the entry of page 0 is the one it had before the commit").isEqualTo(hintBefore)
        .isLessThanOrEqualTo(committedRoomOfFirstPage());
    for (final RID rid : rids)
      database.transaction(() -> assertThat(rid.asDocument(true).getString("v")).hasSize(RECORD_SIZE));
    checkDatabase();
  }

  /**
   * A commit the replication layer publishes ends with {@code concludeCommitWithoutPublishing}, after the apply thread wrote the
   * entry's WAL bytes into the pages: the room phase 1 measured is listed, as the publication on the committing thread lists it.
   */
  @Test
  void aCommitPublishedByTheReplicationLayerListsTheRoomOnceTheEntryIsApplied() {
    database.begin();
    for (int i = 0; i < DELETED; i++)
      rids.get(i).asDocument().delete();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
    assertThat(phase1).isNotNull();
    assertThat(bucket.getFreeSpaceHintForPage(0)).as("nothing is listed before the publication").isEqualTo(-1);

    // What the apply thread of a cluster does with the entry, while the committing thread still holds its file locks
    final WALFile.WALTransaction entry = walTransactionOf(phase1.result.toByteArray());
    final Map<Integer, Integer> recordDeltas = new HashMap<>(tx.getBucketRecordDelta());
    inAnotherThread(() -> ((DatabaseInternal) database).getTransactionManager().applyChanges(entry, recordDeltas, false));

    tx.concludeCommitWithoutPublishing();

    final int room = committedRoomOfFirstPage();
    assertThat(room).isGreaterThan(REQUEST_SIZE + 32);
    assertThat(bucket.getFreeSpaceHintForPage(0)).as("the room the applied entry gave back").isEqualTo(room);
    checkDatabase();
  }

  /**
   * The same conclusion before the entry was applied locally (the wait for the local apply timed out): the pages still read as
   * they were, so the room is not listed, or the first allocation that probed the page would drop it as an over-statement.
   */
  @Test
  void aCommitConcludedBeforeTheLocalApplyListsNoRoom() {
    database.begin();
    for (int i = 0; i < DELETED; i++)
      rids.get(i).asDocument().delete();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    assertThat(tx.commit1stPhase(true)).isNotNull();

    tx.concludeCommitWithoutPublishing();

    assertThat(bucket.getFreeSpaceHintForPage(0)).as("page 0 still holds every record").isEqualTo(-1);
  }

  /** Decodes the WAL bytes of a phase 1 as the replication layer does before it applies them. */
  private static WALFile.WALTransaction walTransactionOf(final byte[] data) {
    final ByteBuffer buffer = ByteBuffer.wrap(data);
    final WALFile.WALTransaction tx = new WALFile.WALTransaction();
    tx.txId = buffer.getLong();
    tx.timestamp = buffer.getLong();
    final int pageCount = buffer.getInt();
    buffer.getInt(); // segment size
    tx.pages = new WALFile.WALPage[pageCount];
    for (int i = 0; i < pageCount; i++) {
      final WALFile.WALPage page = new WALFile.WALPage();
      page.fileId = buffer.getInt();
      page.pageNumber = buffer.getInt();
      page.changesFrom = buffer.getInt();
      page.changesTo = buffer.getInt();
      page.currentPageVersion = buffer.getInt();
      page.currentPageSize = buffer.getInt();
      final byte[] content = new byte[page.changesTo - page.changesFrom + 1];
      buffer.get(content);
      page.currentContent = new Binary(content);
      tx.pages[i] = page;
    }
    return tx;
  }

  /** The ordinary commit, both phases on the same thread with nothing in between: the room is listed as it always was. */
  @Test
  void anOrdinaryCommitListsTheRoomItGivesBack() {
    database.transaction(() -> {
      for (int i = 0; i < DELETED; i++)
        rids.get(i).asDocument().delete();
    });

    assertThat(bucket.getFreeSpaceHintForPage(0)).isEqualTo(committedRoomOfFirstPage()).isGreaterThan(REQUEST_SIZE + 32);
    checkDatabase();
  }

  /**
   * Issue #15843: a merge that replays nothing on the page (its only record was created and deleted again) publishes no page, and the
   * statistics keep the room the concurrent commit left: neither what was measured on the image the merge replaced, nor what the
   * discarded insert claimed.
   */
  @Test
  void aMergeThatChangesNothingKeepsTheRoomOfTheConcurrentCommit() {
    // the ending of the replication layer accepts a measurement by the page version, the embedded one takes the last
    for (final boolean replicated : new boolean[] { true, false }) {
      database.begin();
      final RID own = database.newDocument(TYPE).set("v", "x".repeat(200)).save().getIdentity();
      assertThat(pageOf(own)).isZero();
      own.asDocument().delete();
      final int from = replicated ? 0 : DELETED / 2;
      inAnotherThread(() -> database.transaction(() -> {
        for (int i = from; i < from + DELETED / 2; i++)
          rids.get(i).asDocument().delete();
      }));
      final int version = committedVersionOfFirstPage();

      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
      assertThat(phase1.modifiedPages).as("the merge left the page as it was").isEmpty();
      if (replicated)
        tx.concludeCommitWithoutPublishing();
      else
        tx.commit2ndPhase(phase1);

      assertThat(committedVersionOfFirstPage()).isEqualTo(version);
      assertThat(bucket.getFreeSpaceHintForPage(0)).as("replicated=%s", replicated).isEqualTo(committedRoomOfFirstPage());
    }
    checkDatabase();
  }

  private int committedVersionOfFirstPage() {
    try {
      return ((DatabaseInternal) database).getPageManager()
          .getMostRecentVersionOfPage(new PageId(database, bucket.getFileId(), 0), bucket.getPageSize());
    } catch (final Exception e) {
      throw new AssertionError(e);
    }
  }

  private int pageOf(final RID rid) {
    return (int) (rid.getPosition() / bucket.getMaxRecordsInPage());
  }

  /** The free tail of page 0 as the newest commit left it, measured on the committed image. */
  private int committedRoomOfFirstPage() {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    try {
      final ImmutablePage page = pageManager.getImmutablePage(new PageId(database, bucket.getFileId(), 0), bucket.getPageSize(), false,
          false);
      final int contentEnd = bucket.packedContentEnd(page, page.readShort(LocalBucket.PAGE_RECORD_COUNT_IN_PAGE_OFFSET));
      assertThat(contentEnd).as("a committed page is packed").isPositive();
      return page.getMaxContentSize() - contentEnd;
    } catch (final Exception e) {
      throw new AssertionError(e);
    }
  }
}
