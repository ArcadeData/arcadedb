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
package com.arcadedb.integration.exporter;

import java.util.concurrent.atomic.AtomicLong;

public class ExporterContext {
  public final AtomicLong documents      = new AtomicLong();
  public final AtomicLong vertices       = new AtomicLong();
  public final AtomicLong edges          = new AtomicLong();
  /**
   * Records that threw while being serialized and were skipped rather than aborting the whole export
   * (issue #6471). Incremented by the format implementation's per-record catch blocks; {@link Exporter}
   * surfaces a non-zero count as a failing outcome once the export completes.
   */
  public final AtomicLong skippedRecords = new AtomicLong();
  /**
   * Whether an overwrite with {@link #skippedRecords} was not published, so the file at the target is still the previous export
   * (issue #15976). {@link Exporter} words the failure accordingly: that file is not the incomplete one.
   */
  public       boolean    previousExportKept;
  /**
   * Edges left out of the export because a vertex of theirs is not in it (issue #14636): the vertices are walked before the edges,
   * and a vertex committed in between is not in the file while its edges are found by the later walk. An edge written without its
   * vertex is a line the importer refuses, with its records half loaded, so it is left out and counted here instead.
   * <p>
   * Reported, never fatal, and apart from {@link #skippedRecords}: nothing went wrong with the record, the file is consistent
   * without it, and the edge was not there when the vertices were walked. The same count holds the edges whose vertex a type filter
   * left out, for the same reason: the file would name a vertex it does not hold. So does it hold the edges {@code includeRecords}
   * names without one of their vertices, when it names a vertex at all (issue #15117).
   */
  public final AtomicLong skippedEdges = new AtomicLong();
  /**
   * Edges left out of the export because a vertex of theirs is in a linked database (issue #15819): the export holds one database, and an
   * imported one has no link. Reported as {@code linkedEdges}, never fatal, as {@link #skippedEdges} is.
   */
  public final AtomicLong linkedEdges = new AtomicLong();
  /**
   * TIMESERIES types whose samples are in the export but INCOMPLETE, because a downsample replaced the rows the
   * walk had not reached yet and the engine refused to mix two resolutions (issue #8166).
   * <p>
   * Counted beside {@link #skippedRecords} rather than instead of it - the export must still end as a failed
   * outcome - but reported separately because the two are different shapes, which the review of PR #8197 asked
   * to have written down. A skipped record produced NO output: it threw while being serialized and nothing of it
   * reached the file. A partial type has rows on disk under its own name, every one of them real, just fewer
   * than the type holds and at a finer resolution than the store now keeps. A consumer that reads
   * {@code skippedRecords > 0} as "there is nothing for this" would be wrong about a type named here, so it is
   * named here.
   */
  public final AtomicLong partialTimeSeriesTypes = new AtomicLong();
  /**
   * TIMESERIES samples written to the export (issue #7032). A TimeSeries type owns no record bucket, so its rows
   * are counted here rather than under {@link #documents}.
   */
  public final AtomicLong timeSeriesSamples = new AtomicLong();
  /**
   * Sealed TIMESERIES blocks a retention pass removed from under the export's own read (issue #8166).
   * <p>
   * Counted and reported rather than made a failure, unlike {@link #skippedRecords}. Retention dropping blocks
   * older than the policy while a long export runs is legitimate, and the samples in them are genuinely gone
   * rather than somewhere else - so the export is not incomplete against the database as it now stands, it is
   * merely not the snapshot an operator reading the summary may assume. What it must not be is SILENT, which is
   * what it was: the engine already counted the blocks, and the only reader of that count anywhere in the tree
   * was the PromQL/HTTP metrics surface, while {@code EXPORT DATABASE} passed no metrics at all.
   * <p>
   * The other way a block can leave the directory mid-read - a DOWNSAMPLE coarsening it - does not reach this
   * counter: the engine raises {@code TimeSeriesWalkCoarsenedException} for it, because those rows were replaced
   * rather than removed and no mixed-resolution answer is a consistent one.
   */
  public final AtomicLong vanishedTimeSeriesBlocks = new AtomicLong();
  public       long       startedOn;
  public       long       lastLapOn;
  public       long       lastDocuments;
  public       long       lastVertices;
  public       long       lastEdges;
}
