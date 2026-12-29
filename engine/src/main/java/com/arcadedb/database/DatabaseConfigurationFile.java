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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;

/**
 * Who can read the {@code configuration.json} of a database (issue #15541). Every writer of the file goes through here.
 * <p>
 * Another OS user needs it to open the database read-only with its settings, as it needs the schema (issue #15518), but the
 * file can hold a secret: an embedded application puts any setting in the configuration of the database it creates, and a
 * peer of a version that accepted it replicates one. So the file is shared only when every entry is known to be harmless
 * ({@link #holdsNoSecret}), and readable by its owner only otherwise.
 * <p>
 * Sharing never widens a file that exists: one that was private, because an older version wrote it or because it held a
 * secret, stays private until an operator changes its mode. A file that was shared becomes private with the write that puts
 * the secret in it: the content goes to a new owner-only file that then replaces the shared one, so nobody else can open it
 * at any moment, and whoever has the old file open keeps reading the old content.
 */
public final class DatabaseConfigurationFile {
  /** A larger file is not worth parsing to decide who reads it: it stays private. */
  private static final long MAX_SHARED_SIZE = 1024L * 1024;

  private DatabaseConfigurationFile() {
  }

  static void write(final File file, final String content) throws IOException {
    if (holdsNoSecret(content))
      FileUtils.atomicWriteSharedFile(file, content);
    else
      FileUtils.atomicWriteFile(file, content);
  }

  /** Whether an archive entry of this name is extracted to the configuration file, on a case-insensitive file system too. */
  public static boolean isConfigurationFile(final String fileName) {
    return LocalDatabase.CONFIGURATION_FILE_NAME.equalsIgnoreCase(fileName);
  }

  /**
   * Creates the empty owner-only file that the configuration file of a backup or of a snapshot is extracted to, replacing the
   * one an earlier entry of the same archive left. {@link #shareExtractedFile} follows once it is completely written.
   */
  public static void createForExtraction(final File file) throws IOException {
    Files.deleteIfExists(file.toPath());
    if (!FileUtils.createOwnerOnlyFile(file))
      throw new IOException("Cannot extract '" + file + "': another file was created there meanwhile");
  }

  /**
   * Shares a file extracted from a backup or from a snapshot into a new database directory, when it holds no secret. The
   * caller creates it owner-only and calls this once it is completely written: what an archive holds is known only then.
   * <p>
   * Only a file that is exactly what this class writes is shared. The parser is lenient, and does not report what it drops: of
   * a member written twice it keeps the last, and it skips a comment. A secret left there by an edit is in the bytes, not in
   * the document {@link #holdsNoSecret} sees.
   */
  public static void shareExtractedFile(final File file) throws IOException {
    if (file.length() > MAX_SHARED_SIZE)
      return;
    final byte[] bytes = Files.readAllBytes(file.toPath());
    final String content = new String(bytes, StandardCharsets.UTF_8);
    if (holdsNoSecret(content) && Arrays.equals(new JSONObject(content).toString().getBytes(StandardCharsets.UTF_8), bytes))
      FileUtils.atomicShareFile(file);
  }

  /**
   * Whether every entry of a {@code configuration.json} document is known to hold no secret: a declared setting of
   * {@link GlobalConfiguration.SCOPE#DATABASE} scope that is not {@link GlobalConfiguration#isHidden() hidden}. All the rest
   * counts as a secret, because nothing here can tell that it is not one:
   * <ul>
   *   <li>a key no setting declares: its owner alone knows what the value is;</li>
   *   <li>a setting of another scope: some are passwords, some embed one (the default databases, the user information of an
   *   endpoint URL), and none belongs in this file;</li>
   *   <li>a member beside {@code configuration}, or a document that cannot be parsed.</li>
   * </ul>
   */
  static boolean holdsNoSecret(final String content) {
    try {
      final JSONObject document = new JSONObject(content);
      for (final String member : document.keySet())
        if (!"configuration".equals(member))
          return false;

      for (final String key : document.getJSONObject("configuration", new JSONObject()).keySet()) {
        // The lookup of ContextConfiguration.fromJSON(), so an entry is judged as the setting the open takes it for
        final GlobalConfiguration setting = GlobalConfiguration.findByKey(GlobalConfiguration.PREFIX + key);
        if (setting == null || setting.getScope() != GlobalConfiguration.SCOPE.DATABASE || setting.isHidden())
          return false;
      }
      return true;
    } catch (final RuntimeException e) {
      return false;
    }
  }
}
