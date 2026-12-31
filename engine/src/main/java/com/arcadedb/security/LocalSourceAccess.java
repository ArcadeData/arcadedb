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
package com.arcadedb.security;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.DatabaseContext;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;

/**
 * Which local files a statement that reads its source from a caller-supplied path ({@code IMPORT DATABASE}, {@code LOAD CSV})
 * may open. The one definition both of them apply, so the two cannot drift apart:
 * <ul>
 *   <li>when {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS} lists directories, a path has to resolve
 *   inside one of them, whoever asks;</li>
 *   <li>when it is empty, local paths are available to the server administrator and to a caller with no user bound (an embedded
 *   application), and refused to every other user.</li>
 * </ul>
 * The user is the principal bound to the calling thread, as for {@code LocalDatabase.checkPermissionsOnDatabase}: a caller with no
 * user passes, which is what keeps embedded applications working unchanged.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class LocalSourceAccess {
  private LocalSourceAccess() {
  }

  /** The user bound to the calling thread for {@code database}, or null when there is none. */
  public static SecurityDatabaseUser currentUser(final BasicDatabase database) {
    if (database == null)
      return null;
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null ? context.getCurrentUser() : null;
  }

  /**
   * @param statement    what reads the source, named in the message of a refusal
   * @param path         the local path the source is opened from
   * @param allowedPaths the comma-separated directories of {@link GlobalConfiguration#SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS},
   *                     as the caller resolved them; null or blank for none
   * @param user         the user the statement runs as, or null when none is bound
   *
   * @throws SecurityException if the user may not open the path, or the path or the list cannot be resolved to tell
   */
  public static void check(final String statement, final String path, final String allowedPaths, final SecurityDatabaseUser user) {
    if (allowedPaths == null || allowedPaths.isBlank()) {
      if (user == null || user.isServerAdministrator())
        return;

      throw new SecurityException(statement + ": local path '" + path + "' is not allowed for user '" + user.getName() + "'. Set '"
          + GlobalConfiguration.SERVER_SECURITY_IMPORT_ALLOWED_LOCAL_PATHS.getKey() + "' to the permitted directories");
    }

    // CANONICALIZED TO RESOLVE SYMLINKS AND '..'. A PATH THAT CANNOT BE RESOLVED IS NOT INSIDE ANY DIRECTORY, AND A LISTED ENTRY
    // THAT CANNOT BE RESOLVED PERMITS NOTHING
    final Path target = canonical(path);

    if (target != null)
      for (final String dir : allowedPaths.split(",")) {
        final String trimmed = dir.trim();
        if (trimmed.isEmpty())
          continue;

        final Path base = canonical(trimmed);
        if (base != null && target.startsWith(base))
          return;
      }

    throw new SecurityException(statement + ": access to local path '" + path + "' is not allowed. Permitted directories: " + allowedPaths);
  }

  private static Path canonical(final String path) {
    try {
      return new File(path).getCanonicalFile().toPath();
    } catch (final IOException e) {
      return null;
    }
  }
}
