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
package com.arcadedb.server.security;

import com.arcadedb.server.ErrorConcealment;

import java.util.List;

/**
 * An import in {@code merge} mode that was refused because the groups in force on this server, not the imported document, cannot
 * take it (issue #16287): the entry of a database the document also has, or the {@code groups} of that entry, is not a JSON
 * object. The loader accepts such a group document, for example after an edit of {@code server-groups.json} by hand, and only
 * the merge has to read the entry.
 * <p>
 * Nothing was changed, and the same import is refused again until the entry is corrected: it is not the retryable
 * {@link SecurityImportIncompleteException}. The entry is a permission definition, so it is neither repaired nor dropped.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class SecurityGroupsNotMergeableException extends RuntimeException {
  /** How many entries the message names: it is sent to the client, and the group document has no limit on its databases. */
  private static final int MAX_ENTRIES_IN_MESSAGE = 10;

  private final List<String> databases;

  /**
   * @param databases the databases at fault, in the order of the imported document
   * @param problems  what is wrong with the entry of each, in the same order: a sentence of this server, never a value
   */
  public SecurityGroupsNotMergeableException(final List<String> databases, final List<String> problems) {
    super(describe(databases, problems));
    this.databases = List.copyOf(databases);
  }

  /** The databases whose entry in the groups in force is at fault. */
  public List<String> databases() {
    return databases;
  }

  private static String describe(final List<String> databases, final List<String> problems) {
    final StringBuilder message = new StringBuilder(256).append(
        "The security document cannot be merged, nothing was changed. The problem is in the groups in force on this server (file '")
        .append(SecurityGroupFileRepository.FILE_NAME).append("'), not in the imported document: ");
    for (int i = 0; i < databases.size() && i < MAX_ENTRIES_IN_MESSAGE; i++) {
      if (i > 0)
        message.append("; ");
      message.append("database '").append(ErrorConcealment.printable(databases.get(i))).append("' ").append(problems.get(i));
    }
    if (databases.size() > MAX_ENTRIES_IN_MESSAGE)
      message.append("; and ").append(databases.size() - MAX_ENTRIES_IN_MESSAGE).append(" more");
    return message.append(". Running the same import again fails in the same way: correct the groups of this server first. "
            + "An import in replace mode does not read them, but it removes every user, group and API token that is not in the "
            + "document")
        .toString();
  }
}
