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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.engine.PageId;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14558: the pin journal a lookup of a REPEATABLE_READ transaction records its attempt in, so an attempt that a commit
 * overlapped releases the pages IT pinned and none of those an earlier statement pinned.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TransactionPinRecordingIssue14558Test extends TestHelper {
  private static final int RECORDS = 60;
  private static final int PAD     = 3_000;

  private final List<RID> rids = new ArrayList<>();

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().buildDocumentType().withName("Wide").withTotalBuckets(1).create();
      type.createProperty("n", Type.INTEGER);
      type.createProperty("pad", Type.STRING);
      final String pad = "x".repeat(PAD);
      for (int i = 0; i < RECORDS; i++)
        rids.add(database.newDocument("Wide").set("n", i).set("pad", pad).save().getIdentity());
    });
  }

  private TransactionContext tx() {
    return ((DatabaseInternal) database).getTransaction();
  }

  private PageId pageOf(final RID rid) {
    return rid.getPageId(database);
  }

  private boolean pinned(final RID rid) {
    return tx().getPinnedPage(pageOf(rid)) != null;
  }

  private void read(final RID rid) {
    database.lookupByRID(rid, true);
  }

  /** Three records on three different pages of the bucket. */
  private RID[] threePages() {
    final RID first = rids.getFirst();
    RID second = null;
    RID third = null;
    for (final RID rid : rids) {
      if (second == null && !pageOf(rid).equals(pageOf(first)))
        second = rid;
      else if (second != null && third == null && !pageOf(rid).equals(pageOf(first)) && !pageOf(rid).equals(pageOf(second)))
        third = rid;
    }
    assertThat(second).as("a second page").isNotNull();
    assertThat(third).as("a third page").isNotNull();
    return new RID[] { first, second, third };
  }

  @Test
  void releasesTheOnesPinnedSinceTheMarkAndKeepsTheEarlierOnes() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      read(r[0]);
      final int mark = tx().beginPinRecording();
      assertThat(mark).isNotEqualTo(TransactionContext.NOT_RECORDING);
      try {
        read(r[1]);
        read(r[2]);
        assertThat(pinned(r[1])).isTrue();
        assertThat(pinned(r[2])).isTrue();

        tx().releasePinsSince(mark);

        assertThat(pinned(r[0])).as("pinned before the recording").isTrue();
        assertThat(pinned(r[1])).isFalse();
        assertThat(pinned(r[2])).isFalse();
      } finally {
        tx().endPinRecording(mark);
      }
    } finally {
      database.rollback();
    }
  }

  @Test
  void aPageReadAgainAfterTheReleaseIsPinnedAgain() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final int mark = tx().beginPinRecording();
      try {
        read(r[1]);
        tx().releasePinsSince(mark);
        assertThat(pinned(r[1])).isFalse();

        // the attempt repeats: what it pins now is released by the next overlap, not kept by the previous one
        read(r[1]);
        assertThat(pinned(r[1])).isTrue();
        tx().releasePinsSince(mark);
        assertThat(pinned(r[1])).isFalse();
      } finally {
        tx().endPinRecording(mark);
      }
    } finally {
      database.rollback();
    }
  }

  @Test
  void recordingsNestAndTheInnerOneLeavesTheOuterOnesPagesAlone() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final int outer = tx().beginPinRecording();
      try {
        read(r[0]);
        final int inner = tx().beginPinRecording();
        try {
          read(r[1]);
          tx().releasePinsSince(inner);
          assertThat(pinned(r[0])).as("the outer recording's").isTrue();
          assertThat(pinned(r[1])).isFalse();
        } finally {
          tx().endPinRecording(inner);
        }
        // the inner one ended: the outer one still records what comes next, and still holds what it pinned before
        read(r[2]);
        tx().releasePinsSince(outer);
        assertThat(pinned(r[0])).isFalse();
        assertThat(pinned(r[2])).isFalse();
      } finally {
        tx().endPinRecording(outer);
      }
    } finally {
      database.rollback();
    }
  }

  @Test
  void nothingIsRecordedOutsideARecording() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final int first = tx().beginPinRecording();
      read(r[0]);
      tx().endPinRecording(first);

      read(r[1]);
      final int second = tx().beginPinRecording();
      try {
        // neither page was pinned inside this recording: a release keeps both
        tx().releasePinsSince(second);
        assertThat(pinned(r[0])).isTrue();
        assertThat(pinned(r[1])).isTrue();
      } finally {
        tx().endPinRecording(second);
      }
    } finally {
      database.rollback();
    }
  }

  @Test
  void aReadCommittedTransactionPinsNothingAndRecordsNothing() {
    final RID[] r = threePages();
    database.begin();
    try {
      final int mark = tx().beginPinRecording();
      assertThat(mark).isEqualTo(TransactionContext.NOT_RECORDING);
      read(r[0]);
      assertThat(pinned(r[0])).isFalse();
      // both are no-ops for the mark of a transaction that pins nothing
      tx().releasePinsSince(mark);
      tx().endPinRecording(mark);
    } finally {
      database.rollback();
    }
  }

  @Test
  void aRecordingEndedByTheTransactionDoesNotLeakIntoTheNextOne() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    tx().beginPinRecording();
    read(r[0]);
    // a lookup that never reached its finally: the transaction ends with the recording open
    database.rollback();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      read(r[1]);
      // the journal and the count of recordings of the previous transaction are gone: the first recording of this one starts at zero
      final int mark = tx().beginPinRecording();
      assertThat(mark).isZero();
      try {
        read(r[2]);
        tx().releasePinsSince(mark);
        assertThat(pinned(r[1])).as("pinned before the recording").isTrue();
        assertThat(pinned(r[2])).isFalse();
      } finally {
        tx().endPinRecording(mark);
      }

      // and that one was the only recording: the journal is dropped with it, so a page pinned now is not in the next one
      read(r[2]);
      final int next = tx().beginPinRecording();
      try {
        assertThat(next).isZero();
      } finally {
        tx().endPinRecording(next);
      }
    } finally {
      database.rollback();
    }
  }

  @Test
  void unpinPageOfReleasesTheOnePageOfTheRecord() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      read(r[0]);
      read(r[1]);

      tx().unpinPageOf(r[1].getBucketId(), r[1].getPosition());

      assertThat(pinned(r[0])).isTrue();
      assertThat(pinned(r[1])).isFalse();

      // a bucket that does not exist is no page to release
      tx().unpinPageOf(9_999, 0);
      assertThat(pinned(r[0])).isTrue();
    } finally {
      database.rollback();
    }
  }

  @Test
  void aPageTheTransactionModifiedIsNeverReleased() {
    final RID[] r = threePages();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final int mark = tx().beginPinRecording();
      try {
        database.lookupByRID(r[1], true).asDocument().modify().set("n", 12_345).save();
        read(r[2]);

        tx().releasePinsSince(mark);
        tx().unpinPageOf(r[1].getBucketId(), r[1].getPosition());

        assertThat(pinned(r[2])).isFalse();
        assertThat(pinned(r[1])).as("the page the transaction modified").isTrue();
        // the transaction still reads its own write
        assertThat(database.lookupByRID(r[1], true).asDocument().getInteger("n")).isEqualTo(12_345);
      } finally {
        tx().endPinRecording(mark);
      }
    } finally {
      database.rollback();
    }
  }
}
