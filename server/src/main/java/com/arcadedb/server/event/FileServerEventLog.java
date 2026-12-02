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
package com.arcadedb.server.event;

import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerException;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.FileUtils;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.logging.Level;

public class FileServerEventLog implements ServerEventLog {
  private final static String            FILE_PREFIX = "server-event-log-";
  private final static String            FILE_EXT    = ".jsonl";
  private final static int               KEEP_FILES  = 10;
  // DateTimeFormatter IS IMMUTABLE AND THREAD-SAFE, UNLIKE SimpleDateFormat WHICH CORRUPTS ITS INTERNAL
  // Calendar WHEN reportEvent() IS CALLED CONCURRENTLY FROM MANY THREADS (HTTP HANDLERS, MONITOR, HA, ...).
  private final static DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
      .withZone(ZoneId.systemDefault());
  private final        ArcadeDBServer    server;
  private              File              newFileName;
  private              List<String>      existentFiles;
  private              File              logDirectory;

  public FileServerEventLog(final ArcadeDBServer server) {
    this.server = server;
  }

  public void start() {
    int maxCounter = -1;

    existentFiles = new ArrayList<>();

    logDirectory = new File(server.getRootPath() + File.separator + "log");
    if (!logDirectory.exists()) {
      if (!logDirectory.mkdirs())
        LogManager.instance().log(this, Level.INFO, "Error on creating log directory tree " + logDirectory);
    } else {
      final File[] files = logDirectory.listFiles(f -> f.getName().startsWith(FILE_PREFIX) && f.getName().endsWith(FILE_EXT));
      if (files != null) {
        for (File f : files) {
          final String fileName = f.getName();
          try {
            final int pos = fileName.indexOf(".");
            if (pos < 0)
              continue;

            final int fileIdx = fileCounter(fileName);
            if (fileIdx > maxCounter)
              maxCounter = fileIdx;

            existentFiles.add(fileName);

          } catch (Exception e) {
            LogManager.instance().log(this, Level.INFO, "Error on loading server even log file " + fileName, e);
          }
        }
      }

    }

    // ASSIGN THE NEXT NUMBER
    ++maxCounter;

    newFileName = new File(logDirectory,
        FILE_PREFIX + LocalDateTime.now().format(DateUtils.FILE_NAME_TIMESTAMP_SECONDS) + "." + maxCounter + FILE_EXT);
    try {
      if (!newFileName.createNewFile())
        throw new ServerException("Error on creating new server event log file " + newFileName);
    } catch (IOException e) {
      throw new ServerException("Error on creating new server event log file " + newFileName, e);
    }

    // The current file is one of the files, and counts in the ones kept: the list is what a client picks a file from, and the
    // retention is of the files on disk, this one included
    existentFiles.add(newFileName.getName());
    retainNewest(logDirectory, existentFiles);
  }

  @Override
  public void reportEvent(final EVENT_TYPE eventType, final String component, final String databaseName, final String message) {
    if (newFileName == null)
      return;

    try {
      final JSONObject json = new JSONObject();
      json.put("time", formatEventTime(System.currentTimeMillis()));
      json.put("type", eventType);
      json.put("component", component);
      json.put("db", databaseName);
      json.put("message", message);

      FileUtils.appendContentToFile(newFileName, json + "\n");
    } catch (IOException e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on writing into server event log file %s", e, newFileName);
    }
  }

  /**
   * Sorts {@code files} newest first and deletes all but the newest {@link #KEEP_FILES} from {@code logDirectory} and
   * from the list. Newest by the counter every start increments, not by name: a name's timestamp was formatted with
   * the default locale's calendar and digits before issue #8301, so a Buddhist-year or Arabic-Indic-digit name sorts
   * after every newer one, and name order deleted the newest logs while keeping those forever.
   */
  static void retainNewest(final File logDirectory, final List<String> files) {
    files.sort(Comparator.comparingInt(FileServerEventLog::fileCounter).reversed());
    while (files.size() > KEEP_FILES) {
      final String removed = files.removeLast();
      FileUtils.deleteFile(new File(logDirectory, removed));
      LogManager.instance().log(FileServerEventLog.class, Level.FINE, "Deleted server event log file %s (keep max %d files)", removed, KEEP_FILES);
    }
  }

  /**
   * The start counter a log file name ends with, "server-event-log-&lt;timestamp&gt;.&lt;counter&gt;.jsonl".
   */
  static int fileCounter(final String fileName) {
    return Integer.parseInt(fileName.substring(fileName.indexOf('.') + 1, fileName.length() - FILE_EXT.length()));
  }

  String formatEventTime(final long epochMillis) {
    return DATE_FORMAT.format(Instant.ofEpochMilli(epochMillis));
  }

  @Override
  public JSONArray getCurrentEvents() {
    final JSONArray result = new JSONArray();
    if (newFileName == null || !newFileName.exists())
      return result;

    try (final BufferedReader reader = new BufferedReader(new FileReader(newFileName))) {
      String line = reader.readLine();
      while (line != null) {
        result.put(new JSONObject(line));
        line = reader.readLine();
      }
    } catch (Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on reading from server event log file %s", e, newFileName);
    }
    return result;
  }

  @Override
  public JSONArray getEvents(final String fileName) {
    if (fileName.contains("..") || fileName.contains("/"))
      throw new ServerSecurityException("Invalid file name " + fileName);

    final JSONArray result = new JSONArray();
    if (logDirectory == null)
      return result;

    final File file = new File(logDirectory, fileName);
    if (!file.exists())
      return result;

    try (final BufferedReader reader = new BufferedReader(new FileReader(file))) {
      String line = reader.readLine();
      while (line != null) {
        result.put(new JSONObject(line));
        line = reader.readLine();
      }
    } catch (Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on reading from server event log file %s", e, file);
    }
    return result;
  }

  @Override
  public JSONArray getFiles() {
    if (existentFiles == null)
      return new JSONArray();
    return new JSONArray(existentFiles);
  }
}
