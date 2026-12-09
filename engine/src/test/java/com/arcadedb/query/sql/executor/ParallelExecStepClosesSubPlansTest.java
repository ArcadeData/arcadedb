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
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexCompacted;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement whose plan is a PARALLEL step (an index read plus the scan for the records the index does not hold, or several
 * index reads joined by an OR) stopped short of exhaustion by a LIMIT must release the index cursor of the branch it was
 * reading when its result set is closed. {@code ParallelExecStep} closed none of its branches, so the cursor stayed
 * registered on the compacted index file until the garbage collector reached it (#5662 closed the same hole in SubQueryStep).
 */
class ParallelExecStepClosesSubPlansTest extends TestHelper {
  private static final String TYPE_NAME = "ParallelClose";
  private static final int    RECORDS   = 600;

  private LSMTreeIndexCompacted compacted;

  @BeforeEach
  void compactedFixture() throws IOException, InterruptedException {
    // explicit compaction only, so the sub-index appears exactly when this test asks for it
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);

    final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create();
    type.createProperty("value", Integer.class);
    // a small page size so the compacted output spans several pages, i.e. a real series a cursor walks lazily
    database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "value" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false)
        .withPageSize(1024).create();

    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(TYPE_NAME).set("value", i).save();
    });

    final LSMTreeIndex index = (LSMTreeIndex) database.getSchema().getType(TYPE_NAME).getAllIndexes(false).iterator().next()
        .getIndexesOnBuckets()[0];
    if (index.scheduleCompaction())
      index.compact();

    compacted = index.getMutableIndex().getSubIndex();
    assertThat(compacted).as("the fixture must produce a compacted sub-index, otherwise no series cursor is ever opened")
        .isNotNull();
    assertThat(compacted.countActiveCursors()).as("no scan has run yet").isZero();
  }

  @Test
  void orderByDescendingWithALimitReleasesTheIndexCursor() {
    final int rows = drain("SELECT FROM " + TYPE_NAME + " ORDER BY value DESC LIMIT 3");

    assertThat(rows).isEqualTo(3);
    assertThat(compacted.countActiveCursors()).as("the closed result set must not leave the index scan registered").isZero();
  }

  @Test
  void orderByWithSkipAndLimitReleasesTheIndexCursor() {
    final int rows = drain("SELECT FROM " + TYPE_NAME + " ORDER BY value SKIP 5 LIMIT 3");

    assertThat(rows).isEqualTo(3);
    assertThat(compacted.countActiveCursors()).as("the closed result set must not leave the index scan registered").isZero();
  }

  @Test
  void orWithALimitReleasesTheIndexCursor() {
    final int rows = drain("SELECT FROM " + TYPE_NAME + " WHERE value < 5 OR value > 590 LIMIT 3");

    assertThat(rows).isEqualTo(3);
    assertThat(compacted.countActiveCursors()).as("the closed result set must not leave the index scan registered").isZero();
  }

  @Test
  void aResultSetClosedBeforeItsFirstRowReleasesTheIndexCursor() {
    final ResultSet result = database.query("sql", "SELECT FROM " + TYPE_NAME + " ORDER BY value DESC LIMIT 3");
    assertThat(result.hasNext()).isTrue();
    assertThat(compacted.countActiveCursors()).as("the scan is open while the rows are being read").isPositive();
    result.close();

    assertThat(compacted.countActiveCursors()).as("the closed result set must not leave the index scan registered").isZero();
  }

  /**
   * One branch failing to close must not strand the branches behind it, nor the step before the PARALLEL: they hold index
   * cursors of their own. The first failure surfaces once everything was released.
   */
  @Test
  void aBranchThatFailsToCloseDoesNotStrandTheOthers() {
    final CommandContext context = new BasicCommandContext();
    final List<String> closed = new ArrayList<>();
    final RuntimeException firstFailure = new IllegalStateException("branch0 failed");
    final RuntimeException laterFailure = new IllegalStateException("previous failed");

    final ParallelExecStep step = new ParallelExecStep(
        List.of(new RecordingPlan("branch0", closed, firstFailure), new RecordingPlan("branch1", closed, null)), context);
    step.setPrevious(new RecordingStep(context, closed, laterFailure));

    assertThatThrownBy(step::close).isSameAs(firstFailure);
    assertThat(closed).containsExactly("branch0", "branch1", "previous");
  }

  /** Minimal plan that records its own release and can be told to fail while doing so. */
  private static class RecordingPlan implements InternalExecutionPlan {
    private final String           name;
    private final List<String>     closed;
    private final RuntimeException failure;

    RecordingPlan(final String name, final List<String> closed, final RuntimeException failure) {
      this.name = name;
      this.closed = closed;
      this.failure = failure;
    }

    @Override
    public void close() {
      closed.add(name);
      if (failure != null)
        throw failure;
    }

    @Override
    public ResultSet fetchNext(final int n) {
      return new InternalResultSet();
    }

    @Override
    public void reset(final CommandContext context) {
    }

    @Override
    public boolean canBeCached() {
      return false;
    }

    @Override
    public List<ExecutionStep> getSteps() {
      return List.of();
    }

    @Override
    public String prettyPrint(final int depth, final int indent) {
      return name;
    }

    @Override
    public Result toResult() {
      return null;
    }
  }

  /** The step before the PARALLEL, recording its release. */
  private static class RecordingStep extends AbstractExecutionStep {
    private final List<String>     closed;
    private final RuntimeException failure;

    RecordingStep(final CommandContext context, final List<String> closed, final RuntimeException failure) {
      super(context);
      this.closed = closed;
      this.failure = failure;
    }

    @Override
    public ResultSet syncPull(final CommandContext context, final int nRecords) {
      return new InternalResultSet();
    }

    @Override
    public void close() {
      closed.add("previous");
      if (failure != null)
        throw failure;
    }
  }

  private int drain(final String sql) {
    int rows = 0;
    try (final ResultSet result = database.query("sql", sql)) {
      while (result.hasNext()) {
        result.next();
        ++rows;
      }
    }
    return rows;
  }
}
