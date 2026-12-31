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
import com.arcadedb.exception.WALVersionGapException;
import com.arcadedb.index.sparsevector.SparsePostingLog;
import com.arcadedb.index.vector.LSMVectorIndexMutable;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15587: {@link TransactionManager#applyChanges} tells the components whose pages it writes through {@link PageApplyListener},
 * whatever their class. Each test applies a hand-made entry over files whose listeners record the calls they receive.
 */
class PageApplyListenerTest extends TestHelper {
  private static final int PAGE_SIZE = 1_024;

  private final List<String> calls = new ArrayList<>();

  /** The files of the fixture hold no real content. */
  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return false;
  }

  @Test
  void callsComeInOrder() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), true);

    apply(page(file, 0, 1), page(file, 1, 1));

    assertThat(calls).containsExactly("A started", "A page 0", "A page 1", "A entry [0, 1]", "A concluded");
  }

  @Test
  void twoFilesOfOneListenerAreOneEntry() throws Exception {
    final RecordingListener shared = new RecordingListener("A", 0, true);
    final RecordedComponent first = component("a", shared, true);
    final RecordedComponent second = component("b", shared, true);
    final RecordedComponent other = component("c", null, false);

    apply(page(first, 0, 1), page(other, 0, 1), page(second, 5, 1), page(first, 1, 1));

    assertThat(calls).containsExactly("A started", "A page 0", "A page 5", "A page 1", "A entry [0, 5, 1]", "A concluded");
  }

  @Test
  void aFileThatDoesNotAnnounceCausesNoStart() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), false);

    apply(page(file, 0, 1));

    assertThat(calls).containsExactly("A page 0", "A entry [0]");
  }

  @Test
  void aFailedApplyConcludesAndDeliversNoEntry() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), true);

    // the second page is more than one version ahead
    assertThatThrownBy(() -> apply(page(file, 0, 1), page(file, 1, 5))).isInstanceOf(WALVersionGapException.class);

    assertThat(calls).containsExactly("A started", "A page 0", "A concluded");
  }

  @Test
  void aLookupThatThrowsLeavesNothingStarted() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), true);
    final RecordedComponent broken = component("b", null, true);
    broken.failure = new IllegalStateException("no listener");

    assertThatThrownBy(() -> apply(page(file, 0, 1), page(broken, 0, 1))).isSameAs(broken.failure);

    assertThat(calls).isEmpty();
  }

  @Test
  void listenersAreCalledInTheirOrder() throws Exception {
    final RecordedComponent late = component("a", new RecordingListener("LATE", 1, false), false);
    final RecordedComponent early = component("b", new RecordingListener("EARLY", 0, false), false);
    final RecordedComponent earlyToo = component("c", new RecordingListener("EARLY2", 0, false), false);

    apply(page(late, 0, 1), page(early, 0, 1), page(earlyToo, 0, 1));

    assertThat(calls).containsExactly("LATE page 0", "EARLY page 0", "EARLY2 page 0", "EARLY entry []", "EARLY2 entry []", "LATE entry []");
  }

  @Test
  void aSupersededPageIsNotReported() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), false);
    apply(page(file, 0, 1));
    apply(page(file, 0, 2));
    calls.clear();

    apply(page(file, 0, 1), page(file, 1, 1));
    assertThat(calls).containsExactly("A page 1", "A entry [1]");

    calls.clear();
    apply(page(file, 0, 1));
    assertThat(calls).as("no page applied, no entry").isEmpty();
  }

  @Test
  void aPageAtItsSameVersionIsReportedAsSuch() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), false);
    apply(page(file, 0, 1));
    calls.clear();

    apply(page(file, 0, 1));

    assertThat(calls).containsExactly("A page 0 again", "A entry [0]");
  }

  @Test
  void aComponentNoLongerInTheSchemaIsSkipped() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), true);
    ((DatabaseInternal) database).getSchema().getEmbedded().removeFile(file.getFileId());

    apply(page(file, 0, 1));

    assertThat(calls).isEmpty();
  }

  /** The replay of the database's own WAL runs before anything can read: nobody is told it starts, and the entry says what it is. */
  @Test
  void theReplayOfTheOwnWALIsNotAnnounced() throws Exception {
    final RecordedComponent file = component("a", new RecordingListener("A", 0, true), true);
    final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
    final Field replayThread = TransactionManager.class.getDeclaredField("ownWALReplayThread");
    replayThread.setAccessible(true);

    replayThread.set(transactionManager, Thread.currentThread());
    try {
      apply(page(file, 0, 1));
    } finally {
      replayThread.set(transactionManager, null);
    }

    assertThat(calls).containsExactly("A page 0", "A recovered entry [0]");
  }

  /** The ranks in production: the postings of an entry are decoded before its vectors. */
  @Test
  void postingLogsGoBeforeVectorIndexes() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 1");
      database.command("sql", "CREATE PROPERTY Doc.tokens ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY Doc.weights ARRAY_OF_FLOATS");
      database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Doc (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }");
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA { \"dimensions\": 4, \"similarity\": \"EUCLIDEAN\" }");
    });
    database.transaction(() -> database.newDocument("Doc").set("tokens", new int[] { 1, 2 }).set("weights", new float[] { 0.5f, 0.5f })
        .set("embedding", new float[] { 1, 2, 3, 4 }).save());

    int postings = Integer.MIN_VALUE;
    int vectors = Integer.MIN_VALUE;
    final DatabaseInternal db = (DatabaseInternal) database;
    for (final ComponentFile file : db.getFileManager().getFiles()) {
      final Component component = file != null ? db.getSchema().getFileByIdIfExists(file.getFileId()) : null;
      if (component instanceof SparsePostingLog)
        postings = Math.max(postings, component.getPageApplyListener().applyOrder());
      else if (component instanceof LSMVectorIndexMutable)
        vectors = component.getPageApplyListener().applyOrder();
    }
    assertThat(postings).as("the sparse index has a posting log").isNotEqualTo(Integer.MIN_VALUE);
    assertThat(vectors).isGreaterThan(postings);
  }

  /** The applied image is final, so the read cache shares its array: a copy of the whole page per page of every replicated entry otherwise. */
  @Test
  void readersShareTheAppliedImageInsteadOfACopy() throws Exception {
    final MutablePage[] applied = new MutablePage[1];
    final RecordedComponent file = component("a", new PageApplyListener() {
      @Override
      public void pageApplied(final MutablePage page, final boolean sameVersion) {
        applied[0] = page;
      }
    }, false);

    apply(page(file, 0, 1));

    final ImmutablePage read = ((DatabaseInternal) database).getPageManager().getImmutablePage(applied[0].getPageId(), PAGE_SIZE, false, true);
    assertThat(read.getContent().array()).isSameAs(applied[0].getContent().array());
    assertThatThrownBy(() -> applied[0].writeByte(0, (byte) 1)).as("a shared image cannot be written any more")
        .isInstanceOf(IllegalStateException.class);

    // The next entry on the page works on its own copy: a reader that holds the former image keeps it
    final byte[] former = read.getContent().array().clone();
    final WALFile.WALPage next = page(file, 0, 2);
    next.currentContent = new Binary(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
    apply(next);
    assertThat(read.getContent().array()).isEqualTo(former);
  }

  /** The delta of a replicated page is a view of the entry it came with, not an array of its own. */
  @Test
  void aDeltaThatIsAViewOfALargerArrayWritesOnlyItsOwnBytes() throws Exception {
    final RecordedComponent file = component("a", null, false);
    final byte[] entry = new byte[2 * PAGE_SIZE];
    for (int i = 0; i < entry.length; i++)
      entry[i] = (byte) (i % 100 + 1);

    final WALFile.WALPage page = page(file, 0, 1);
    page.currentContent = new Binary(ByteBuffer.wrap(entry).slice(50, 8));
    apply(page);

    final ImmutablePage read = ((DatabaseInternal) database).getPageManager()
        .getImmutablePage(new PageId(database, file.getFileId(), 0), PAGE_SIZE, false, true);
    final byte[] written = new byte[10];
    read.readByteArray(0, written);
    assertThat(written).containsExactly(51, 52, 53, 54, 55, 56, 57, 58, 0, 0);
  }

  private RecordedComponent component(final String name, final PageApplyListener listener, final boolean announces) throws IOException {
    final DatabaseInternal db = (DatabaseInternal) database;
    final RecordedComponent component = new RecordedComponent(db, name, listener, announces);
    db.getSchema().getEmbedded().registerFile(component);
    return component;
  }

  private void apply(final WALFile.WALPage... pages) {
    final WALFile.WALTransaction entry = new WALFile.WALTransaction();
    entry.txId = 1;
    entry.timestamp = System.currentTimeMillis();
    entry.pages = pages;
    ((DatabaseInternal) database).getTransactionManager().applyChanges(entry, Collections.emptyMap(), false);
  }

  private long visibleVersion(final MutablePage page) {
    try {
      return ((DatabaseInternal) database).getPageManager().getImmutablePage(page.getPageId(), PAGE_SIZE, false, true).getVersion();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static WALFile.WALPage page(final RecordedComponent component, final int pageNumber, final int version) {
    final byte[] content = new byte[8];
    final WALFile.WALPage page = new WALFile.WALPage();
    page.fileId = component.getFileId();
    page.pageNumber = pageNumber;
    page.currentPageVersion = version;
    page.changesFrom = BasePage.PAGE_HEADER_SIZE;
    page.changesTo = BasePage.PAGE_HEADER_SIZE + content.length - 1;
    page.currentPageSize = BasePage.PAGE_HEADER_SIZE + content.length;
    page.currentContent = new Binary(content);
    return page;
  }

  private static final class RecordedComponent extends PaginatedComponent {
    private final PageApplyListener listener;
    private final boolean           announces;
    private       RuntimeException  failure;

    private RecordedComponent(final DatabaseInternal database, final String name, final PageApplyListener listener,
        final boolean announces) throws IOException {
      super(database, name, database.getDatabasePath() + "/" + name, "recorded", ComponentFile.MODE.READ_WRITE, PAGE_SIZE, 0);
      this.listener = listener;
      this.announces = announces;
    }

    @Override
    public PageApplyListener getPageApplyListener() {
      if (failure != null)
        throw failure;
      return listener;
    }

    @Override
    public boolean announcesPageApply() {
      return announces;
    }
  }

  private final class RecordingListener implements PageApplyListener {
    private final String  name;
    private final int     order;
    private final boolean needsPages;

    private RecordingListener(final String name, final int order, final boolean needsPages) {
      this.name = name;
      this.order = order;
      this.needsPages = needsPages;
    }

    @Override
    public void replicatedApplyStarted() {
      calls.add(name + " started");
    }

    @Override
    public void pageApplied(final MutablePage page, final boolean sameVersion) {
      assertThat(visibleVersion(page)).as("the page is visible as written").isEqualTo(page.getVersion());
      calls.add(name + " page " + page.getPageId().getPageNumber() + (sameVersion ? " again" : ""));
    }

    @Override
    public boolean needsAppliedPages() {
      return needsPages;
    }

    @Override
    public void entryApplied(final List<MutablePage> pages, final boolean recovery) {
      calls.add(name + (recovery ? " recovered" : "") + " entry " + pages.stream().map(page -> page.getPageId().getPageNumber()).toList());
    }

    @Override
    public int applyOrder() {
      return order;
    }

    @Override
    public void replicatedApplyConcluded() {
      calls.add(name + " concluded");
    }
  }
}
