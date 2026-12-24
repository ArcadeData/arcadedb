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
package com.arcadedb.index.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.log.WarningCapture;
import com.arcadedb.log.WarningCapture.LogLine;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A vector index whose pages hold no live vector is the most ordinary state there is: it has just been created, or
 * every record it covered has been deleted. The graph rebuild used to report both at SEVERE, and to blame a database
 * close it had never checked for. SEVERE is the level operators page on, so two of them per index creation is how a
 * class gets filtered out of alerting right before it has something real to say.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LSMVectorIndexEmptyRebuildLogTest extends TestHelper {

  private static final int DIMENSIONS = 8;

  @Test
  void creatingAnEmptyVectorIndexReportsNothingAtWarningOrAbove() {
    final List<LogLine> lines = WarningCapture.capture(Level.WARNING, () -> database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS + "}");
    }));

    // The claim the old message made, checked against the state it claimed it from.
    assertThat(database.isOpen()).isTrue();
    assertRebuildIsNotAlarming(lines);
  }

  /**
   * The same for an index that had vectors and lost them all: the pages are full of tombstones, so the live set the
   * rebuild computes is empty exactly as it is for a fresh index.
   */
  @Test
  void emptyingAVectorIndexReportsNothingAtWarningOrAbove() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS + "}");
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO Doc SET name = ?, embedding = ?", "v" + i, vector(i));
    });

    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    database.transaction(() -> database.command("sql", "DELETE FROM Doc"));

    final List<LogLine> lines = WarningCapture.capture(Level.WARNING, index::buildVectorGraphNow);

    assertThat(database.isOpen()).isTrue();
    assertRebuildIsNotAlarming(lines);
  }

  /**
   * Nothing at all, not merely nothing at SEVERE. Asserting only the absence of SEVERE would leave the other half of
   * the fix unguarded: a routine empty index reported at WARNING is still a line an operator has to triage, and the
   * WARNING arm of the rebuild is reserved for the one case that is a real disagreement between pages and memory.
   */
  private static void assertRebuildIsNotAlarming(final List<LogLine> lines) {
    assertThat(lines)
        .as("An empty vector index is a routine state and must not be reported at WARNING or above")
        .isEmpty();
  }

  private LSMVectorIndex vectorIndex() {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Doc[embedding]");
    return (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  private static float[] vector(final int seed) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = (seed + 1) * (i + 1) / 10f;
    return v;
  }

  /*
   * An LSM_VECTOR index on a property only some records carry. Its pages always yield fewer vectors than its
   * bucket has records, so the issue #3722 cross-check scanned the whole bucket and logged a WARNING on every graph build,
   * to recover nothing. A scan that recovered nothing is now not repeated until the index is loaded again, and only a scan
   * that recovered something is a WARNING.
   */

  private static final int    VECTORS             = 20;
  private static final int    WITHOUT_VECTOR      = 100;
  private static final String SCAN_MESSAGE        = "Falling back to document scan";
  private static final String UNREACHABLE_MESSAGE = "Graph build left ";

  private final Random random = new Random(11938);

  private record ScanLogLine(Level level, String message) {
  }

  // Regression: #11938
  @Test
  void aSparseIndexScansItsBucketOncePerLoadAndOnlyARecoveryWarns() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("Doc", 1).createProperty("vector", Type.ARRAY_OF_FLOATS);
      database.command("sql",
          "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", similarity: 'EUCLIDEAN'}");
      for (int i = 0; i < VECTORS; i++)
        database.newDocument("Doc").set("vector", vector()).save();
      for (int i = 0; i < WITHOUT_VECTOR; i++)
        database.newDocument("Doc").set("name", "no vector " + i).save();
    });

    final float[] added = vector();
    final RID[] addedRid = new RID[1];
    final List<ScanLogLine> builds = capture(() -> {
      index().buildVectorGraphNow();
      // A write and a second build: the pages still yield far fewer vectors than the bucket has records
      database.transaction(() -> addedRid[0] = database.newDocument("Doc").set("vector", added).save().getIdentity());
      index().buildVectorGraphNow();
    });

    assertThat(scans(builds)).as("one document scan per load of the index, not one per build (issue #11938)").isEqualTo(1);
    // Less the nodes a build left unreachable and re-queued on purpose (issue #7190): no outcome of the document scan
    assertThat(builds.stream().filter(l -> l.level() == Level.WARNING).map(ScanLogLine::message)
        .filter(m -> !m.startsWith(UNREACHABLE_MESSAGE)))
        .as("a scan that recovered nothing is no WARNING").isEmpty();
    database.transaction(() -> assertThat(index().findNeighborsFromVector(added, 1).stream().map(Pair::getFirst))
        .as("the second build, without the scan, still indexed the new vector").containsExactly(addedRid[0]));

    // A fresh load of the index cross-checks its pages again
    reopenDatabase();
    final List<ScanLogLine> afterReopen = capture(() -> index().buildVectorGraphNow());
    assertThat(scans(afterReopen)).as("the cross-check still reaches the document scan once the index is loaded again")
        .isEqualTo(1);
  }

  private LSMVectorIndex index() {
    return (LSMVectorIndex) database.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
        .getIndexesOnBuckets()[0];
  }

  private static long scans(final List<ScanLogLine> log) {
    return log.stream().filter(l -> l.message().contains(SCAN_MESSAGE)).count();
  }

  /** The lines the vector index logged while {@code action} ran, at every level. */
  private static List<ScanLogLine> capture(final Runnable action) {
    final List<ScanLogLine> lines = new CopyOnWriteArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
          final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
          final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16,
          final Object arg17) {
        if (requester instanceof LSMVectorIndex && message != null)
          lines.add(new ScanLogLine(level, message));
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object... args) {
        if (requester instanceof LSMVectorIndex && message != null)
          lines.add(new ScanLogLine(level, message));
      }

      @Override
      public void flush() {
      }
    });
    try {
      action.run();
    } finally {
      LogManager.instance().setLogger(previous);
    }
    return lines;
  }

  private float[] vector() {
    final float[] v = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      v[d] = random.nextFloat();
    return v;
  }
}
