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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.integration.exporter.format.AbstractExporterFormat;
import com.arcadedb.integration.exporter.format.JsonlExporterFormat;
import com.arcadedb.integration.importer.ConsoleLogger;

import java.lang.reflect.InvocationTargetException;
import java.util.*;

public class Exporter {
  protected ExporterSettings       settings           = new ExporterSettings();
  protected ExporterContext        context            = new ExporterContext();
  protected DatabaseInternal       database;
  protected Timer                  timer;
  protected ConsoleLogger          logger;
  protected AbstractExporterFormat formatImplementation;
  protected boolean                closeDatabaseAtEnd = true;

  public Exporter(final String[] args) {
    settings.parseParameters(args);
  }

  /**
   * Exports a database the caller holds open, which is left open.
   * <p>
   * Call {@link #exportDatabase()} on a thread with no transaction open on that database: the export writes the database as
   * committed and does not preserve a transaction of the calling thread (the JSONL format rolls it back, GraphML and GraphSON
   * refuse to run inside one). The {@code EXPORT DATABASE} statement runs the export on a thread of its own for this reason
   * (issue #14622).
   */
  public Exporter(final Database database, final String file) {
    this.database = (DatabaseInternal) database;
    this.settings.file = file;
    this.closeDatabaseAtEnd = false;
  }

  public static void main(final String[] args) {
    new Exporter(args).exportDatabase();
    System.exit(0);
  }

  public void setSettings(final Map<String, String> parameters) {
    if (parameters != null)
      for (final Map.Entry<String, String> entry : parameters.entrySet())
        settings.parseParameter(entry.getKey(), entry.getValue());
  }

  public Exporter setFormat(final String format) {
    settings.format = format;
    return this;
  }

  public Exporter setOverwrite(final boolean overwrite) {
    settings.overwriteFile = overwrite;
    return this;
  }

  /** Deflate level of the export file, 0 (stored, no compression) to 9 (smallest). The default is 6. */
  public Exporter setCompressionLevel(final int compressionLevel) {
    settings.compressionLevel = ExporterSettings.checkIntSetting("compressionLevel", String.valueOf(compressionLevel),
        compressionLevel, 0, 9);
    return this;
  }

  /**
   * Compression threads: -1 (the default) automatic, 0 the single-threaded {@code GZIPOutputStream}, N a pool of N. Every
   * value writes one standard gzip member.
   */
  public Exporter setCompressionThreads(final int compressionThreads) {
    settings.compressionThreads = ExporterSettings.checkIntSetting("compressionThreads", String.valueOf(compressionThreads),
        compressionThreads, -1, ExporterSettings.MAX_COMPRESSION_THREADS);
    return this;
  }

  public Map<String, Object> exportDatabase() {
    try {
      startExporting();

      openDatabase();

      formatImplementation = createFormatImplementation();
      if (!formatImplementation.supportsRecordFilters() && (settings.includeTypes != null || settings.excludeTypes != null
          || settings.includeRecords != null))
        throw new ExportException("The '" + formatImplementation.getName()
            + "' format always exports the whole database: includeTypes, excludeTypes and includeRecords are supported by the '"
            + JsonlExporterFormat.NAME + "' format only");
      formatImplementation.exportDatabase();

      long elapsedInSecs = (System.currentTimeMillis() - context.startedOn) / 1000;
      if (elapsedInSecs == 0)
        elapsedInSecs = 1;

      final long totalRecords = context.vertices.get() + context.edges.get() + context.documents.get();
      final long skippedRecords = context.skippedRecords.get();

      if (skippedRecords > 0)
        logger.errorLine(
            "Database export completed with errors: %,d record(s) could not be serialized and were skipped (see the log above for the per-record errors)",
            skippedRecords);
      else
        logger.logLine(0,//
            "Database exported successfully: %,d records exported in %s secs (%,d records/secs %,d documents %,d vertices %,d edges %,d timeseries samples)",
//
            totalRecords, elapsedInSecs, totalRecords / elapsedInSecs, context.documents.get(), context.vertices.get(),
            context.edges.get(), context.timeSeriesSamples.get());

      // RETURN STATISTICS
      final Map<String, Object> result = new LinkedHashMap<>();
      if (totalRecords > 0)
        result.put("totalRecords", totalRecords);
      result.put("elapsedInSecs", elapsedInSecs);
      if (context.documents.get() > 0)
        result.put("documents", context.documents.get());
      if (context.vertices.get() > 0)
        result.put("vertices", context.vertices.get());
      if (context.edges.get() > 0)
        result.put("edges", context.edges.get());
      if (context.timeSeriesSamples.get() > 0)
        result.put("timeSeriesSamples", context.timeSeriesSamples.get());
      // Reported, never fatal - see ExporterContext.vanishedTimeSeriesBlocks for why retention removing blocks
      // under a running export is not the same kind of gap a skipped record is (issue #8166).
      if (context.vanishedTimeSeriesBlocks.get() > 0)
        result.put("vanishedTimeSeriesBlocks", context.vanishedTimeSeriesBlocks.get());
      // Reported ALONGSIDE skippedRecords, which is also incremented for each of these and is what fails the
      // export: this names which of them left partial rows in the file rather than none at all.
      if (context.partialTimeSeriesTypes.get() > 0)
        result.put("partialTimeSeriesTypes", context.partialTimeSeriesTypes.get());
      // Reported, never fatal: the file holds every edge between the vertices it holds - see ExporterContext.skippedEdges (issue #14636)
      if (context.skippedEdges.get() > 0) {
        result.put("skippedEdges", context.skippedEdges.get());
        logger.logLine(0,
            "Database export left out %,d edge(s) with a vertex that is not in the file: created after the vertices were exported (the database was being written to), or left out by a type filter or by includeRecords",
            context.skippedEdges.get());
      }
      if (context.linkedEdges.get() > 0) {
        result.put("linkedEdges", context.linkedEdges.get());
        logger.logLine(0,
            "Database export left out %,d edge(s) into linked databases: an export holds one database. Back up the linked databases together to keep them",
            context.linkedEdges.get());
      }
      if (skippedRecords > 0)
        result.put("skippedRecords", skippedRecords);

      // A skipped record means the export file is incomplete: the archive was still written on a best-effort
      // basis (issue #6471), but the operation as a whole must not report success, or the gap goes unnoticed
      // until the missing records are needed. Symmetric to the importer's default "abort" outcome on a bad row.
      if (skippedRecords > 0)
        throw new ExportException(
            "Database export completed with %,d record(s) skipped because they could not be serialized: %s"
                .formatted(skippedRecords, context.previousExportKept ?
                    "the new export was not published and the previous export was kept" :
                    "the exported file is incomplete"));

      return result;

    } catch (final ExportException e) {
      throw e;
    } catch (final Exception e) {
      throw new ExportException("Error on writing to '" + settings.file + "'", e);
    } finally {
      // stopExporting() cancels the progress Timer, whose thread is NOT a daemon, so it has to run whenever
      // startExporting() ran - which is unconditionally. Gating it behind "the database was opened" left the
      // timer alive on exactly the path where the database could NOT be opened, and a live non-daemon thread
      // keeps the JVM up: the CLI reported the failure and then hung forever (issue #7903). closeDatabase() is
      // the one that needs the null check, and it makes it itself.
      stopExporting();
      closeDatabase();
    }
  }

  protected void startExporting() {
    if (logger == null)
      logger = new ConsoleLogger(settings.verboseLevel);

    context.startedOn = context.lastLapOn = System.currentTimeMillis();

    timer = new Timer();
    timer.schedule(new TimerTask() {
      @Override
      public void run() {
        printProgress();
      }
    }, 5000, 5000);
  }

  protected void stopExporting() {
    if (timer != null)
      timer.cancel();
  }

  protected void openDatabase() {
    if (database != null && database.isOpen())
      return;

    final DatabaseFactory factory = new DatabaseFactory(settings.databaseURL);

    // Throws rather than logging and returning: returning here left `database` null, the export ran on it anyway,
    // and the first thing the format did with it raised a NullPointerException naming neither the database nor the
    // reason (issue #7903). Same shape as Backup.openDatabase().
    if (!factory.exists())
      throw new ExportException("Database '%s' not found".formatted(settings.databaseURL));

    logger.logLine(0, "Opening database '%s'...", settings.databaseURL);
    database = (DatabaseInternal) factory.open();
  }

  protected void printProgress() {
    if (settings.verboseLevel < 2)
      return;

    try {
      long deltaInSecs = (System.currentTimeMillis() - context.lastLapOn) / 1000;
      if (deltaInSecs == 0)
        deltaInSecs = 1;

      logger.logLine(2,//
          "- Status update: %,d documents (%,d/sec) - %,d vertices (%,d/sec) - %,d edges (%,d/sec)",//
          context.documents.get(), (context.documents.get() - context.lastDocuments) / deltaInSecs,//
          context.vertices.get(), (context.vertices.get() - context.lastVertices) / deltaInSecs,//
          context.edges.get(), (context.edges.get() - context.lastEdges) / deltaInSecs);

      context.lastLapOn = System.currentTimeMillis();

      context.lastDocuments = context.documents.get();
      context.lastVertices = context.vertices.get();
      context.lastEdges = context.edges.get();

    } catch (final Exception e) {
      logger.errorLine("Error on print statistics: " + e.getMessage());
    }
  }

  protected void closeDatabase() {
    if (database != null) {
      if (database.isTransactionActive())
        database.commit();
      if (closeDatabaseAtEnd)
        database.close();
    }
  }

  protected AbstractExporterFormat createFormatImplementation() {
    switch (settings.format.toLowerCase(Locale.ENGLISH)) {
    case JsonlExporterFormat.NAME:
      return new JsonlExporterFormat(database, settings, context, logger);

    case "graphml":
      return gremlinExporterFormat("graphml", "com.arcadedb.gremlin.integration.exporter.format.GraphMLExporterFormat");

    case "graphson":
      return gremlinExporterFormat("graphson", "com.arcadedb.gremlin.integration.exporter.format.GraphSONExporterFormat");

    default:
      throw new ExportException("Format '" + settings.format + "' not supported");
    }
  }

  /**
   * The exporter for a format the optional {@code arcadedb-gremlin} module supplies, resolved by name because
   * {@code arcadedb-integration} deliberately does not depend on it.
   * <p>
   * The mirror of {@code SourceDiscovery}'s import-side lookup, and it had the mirror defect: each {@code case}
   * logged {@code SEVERE} and then ran off the end of its own block, so {@code case "graphml"} FELL THROUGH into
   * {@code case "graphson"}. With the module absent both lookups fail together and only the log misleads - it
   * reports about graphson for a graphml request - but with the module present and only {@code GraphMLExporterFormat}
   * failing to construct, the fall-through returned a GraphSONExporterFormat and wrote a GraphSON archive into the
   * file the operator named {@code .graphml} (issue #7781). One {@code return} per format makes that unreachable by
   * construction, and the refusal names the format actually requested plus the module that supplies it.
   */
  @SuppressWarnings("unchecked")
  private AbstractExporterFormat gremlinExporterFormat(final String format, final String className) {
    try {
      final Class<AbstractExporterFormat> clazz = (Class<AbstractExporterFormat>) Class.forName(className);
      return clazz.getConstructor(DatabaseInternal.class, ExporterSettings.class, ExporterContext.class, ConsoleLogger.class)
          .newInstance(database, settings, context, logger);
    } catch (final InstantiationException | IllegalAccessException | InvocationTargetException | NoSuchMethodException |
                   ClassNotFoundException | ClassCastException e) {
      // ClassCastException too - see SourceDiscovery.gremlinFormatImporter() for why the unchecked cast needs it.
      throw new ExportException(
          "Cannot export in '" + format + "' format: its exporter is provided by the optional arcadedb-gremlin module, "
              + "which is not available on this classpath", e);
    }
  }
}
