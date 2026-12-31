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
package com.arcadedb.integration.restore;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.integration.importer.ConsoleLogger;
import com.arcadedb.integration.restore.format.AbstractRestoreFormat;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.integration.restore.format.FullRestoreFormat;
import com.arcadedb.utility.ProgressCallback;
import com.arcadedb.utility.UrlRedaction;

import java.util.Locale;
import java.util.Timer;

public class Restore {
  protected RestoreSettings       settings = new RestoreSettings();
  protected DatabaseInternal      database;
  protected Timer                 timer;
  protected ConsoleLogger         logger;
  protected AbstractRestoreFormat formatImplementation;
  protected ProgressCallback      progressCallback;

  public Restore(final String[] args) {
    settings.parseParameters(args);
  }

  public Restore(final String file, final String databaseURL) {
    settings.inputFileURL = file;
    settings.databaseDirectory = databaseURL;
  }

  public static void main(final String[] args) {
    final String rootPath = GlobalConfiguration.SERVER_ROOT_PATH.getValueAsString();
    if (rootPath == null)
      GlobalConfiguration.SERVER_ROOT_PATH.setValue(".");

    new Restore(args).restoreDatabase();
    System.exit(0);
  }

  public void restoreDatabase() {
    try {
      if (logger == null)
        logger = new ConsoleLogger(settings.verboseLevel);

      formatImplementation = createFormatImplementation();
      formatImplementation.setProgressCallback(progressCallback);
      formatImplementation.restoreDatabase();

    } catch (final Exception e) {
      throw new RestoreException(
          "Error during restore of database from file '" + UrlRedaction.redact(settings.inputFileURL) + "'", e);
    }
  }

  public Restore setVerboseLevel(final int verboseLevel) {
    settings.verboseLevel = verboseLevel;
    return this;
  }

  /**
   * Restore threads: -1 automatic, 0 the legacy single-threaded stream walk, N a pool of N. Overrides
   * {@link com.arcadedb.GlobalConfiguration#RESTORE_THREADS}. Ignored, with a fallback to the sequential walk, when
   * the archive cannot be opened for random access: an http(s) URL or an encrypted archive.
   */
  public Restore setRestoreThreads(final int restoreThreads) {
    settings.restoreThreads = RestoreSettings.checkIntSetting("restoreThreads", restoreThreads, -1,
        RestoreSettings.MAX_RESTORE_THREADS);
    return this;
  }

  public Restore setLogger(final ConsoleLogger logger) {
    this.logger = logger;
    return this;
  }

  /**
   * Receives {@code ("Restoring files", 1, 1, entriesDone, entriesTotal)} as the archive is extracted, where
   * {@code entriesTotal} is {@code -1} on the sequential walk, which only learns an entry when it reaches it
   * (issue #7385).
   * <p>
   * The server's control plane installs an {@link com.arcadedb.engine.OperationProgress} here so that
   * {@code GET /api/v1/progress/&#123;database&#125;}, the console and Studio show a real percentage while a
   * restore runs instead of nothing at all. Implementations must be cheap and non-blocking: on the parallel path
   * this is called from the extraction workers, one call per archive entry.
   */
  public Restore setProgressCallback(final ProgressCallback progressCallback) {
    this.progressCallback = progressCallback;
    return this;
  }

  /**
   * Overrides {@link com.arcadedb.GlobalConfiguration#SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS} for this restore. The
   * server command handler calls this reflectively with the value it already validated the URL against, so the
   * fetch cannot land on a stricter-or-looser answer than the pre-check that accepted the command (issue #6381).
   */
  /**
   * The settings overlay this restore's remote fetch reads its timeouts from - a server's own
   * {@code ContextConfiguration}. Mirrors {@link #setAllowLocalUrls(boolean)}: the caller resolves it against its
   * configuration because a fresh restore has no database to ask (PR #7755 review).
   */
  public Restore setConfiguration(final ContextConfiguration configuration) {
    settings.configuration = configuration;
    return this;
  }

  public Restore setAllowLocalUrls(final boolean allowLocalUrls) {
    settings.allowLocalUrls = allowLocalUrls;
    return this;
  }

  protected AbstractRestoreFormat createFormatImplementation() {
    switch (settings.format.toLowerCase(Locale.ENGLISH)) {
    case "full":
      return new FullRestoreFormat(database, settings, logger);

    default:
      throw new RestoreException("Format '" + settings.format + "' not supported");
    }
  }
}
