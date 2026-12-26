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
package com.arcadedb.gremlin.integration.exporter.format;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.gremlin.ArcadeGraph;
import com.arcadedb.gremlin.io.graphson.ArcadeGraphSONValuesModule;
import com.arcadedb.integration.exporter.ExportException;
import com.arcadedb.integration.exporter.ExporterContext;
import com.arcadedb.integration.exporter.ExporterSettings;
import com.arcadedb.integration.exporter.format.AbstractExporterFormat;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.serializer.json.JSONObject;
import org.apache.tinkerpop.gremlin.structure.io.IoCore;

import java.io.File;
import java.io.OutputStream;

public class GraphSONExporterFormat extends AbstractExporterFormat {
  public static final String     NAME       = "graphson";
  protected final     JSONObject sharedJson = new JSONObject();

  public GraphSONExporterFormat(final DatabaseInternal database, final ExporterSettings settings, final ExporterContext context, final ConsoleLogger logger) {
    super(database, settings, context, logger);
  }

  @Override
  public void exportDatabase() throws Exception {
    final File file = new File(settings.file);
    // NO ensureParentDirectory HERE: 'file' is the UNRESOLVED settings.file, which for a 'file://' target names a
    // different (bogus) parent than the archive actually goes in. claimExportFile creates the real one, from the
    // resolved path, right before it takes the claim in it.
    refuseExistingTarget(file);

    if (database.isTransactionActive())
      throw new ExportException("Transaction in progress found");

    logger.logLine(0, "Exporting database to '%s'...", settings.file);

    final File exportFile;
    if (settings.file.startsWith("file://"))
      exportFile = new File(settings.file.substring("file://".length()));
    else
      exportFile = new File(settings.file);

    // CLAIMED BEFORE THE GRAPH IS OPENED: A REFUSED CLAIM THEN LEAVES NOTHING OPEN TO CLOSE, RATHER THAN LEAKING
    // AN ArcadeGraph THAT NOTHING IN THIS METHOD EVER CLOSES ON ANY PATH (issue #7644 review)
    final File lock = claimExportFile(exportFile);
    File tempFile = null;
    boolean committed = false;
    // openShared: the caller owns the database lifecycle, so closing this graph must not close it
    try (final ArcadeGraph graph = ArcadeGraph.openShared(database)) {
      // Written to a temp file beside the target and renamed onto it only once complete, so a failure half way
      // leaves no archive under the requested name and never truncates a previous export (issue #15976)
      tempFile = createTempExportFile(exportFile);
      try (final OutputStream out = openCompressedOutput(tempFile)) {
        // TinkerPop's gx types and ArcadeDB's own: without them the typed writer refused the whole export at the first Byte,
        // Short, BigDecimal, date or byte[] value (issue #10202)
        graph.io(IoCore.graphson()).writer().mapper(ArcadeGraphSONValuesModule.mapper(graph)).create().writeGraph(out, graph);
      }
      commitExportFile(tempFile, exportFile);
      committed = true;
    } finally {
      if (!committed)
        deleteTempExportFile(tempFile);
      releaseExportFile(lock);
    }
  }

  @Override
  public String getName() {
    return NAME;
  }
}
