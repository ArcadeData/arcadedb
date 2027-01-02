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

import com.arcadedb.database.Database;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

/**
 * Security user for a database. It declares the authorized permissions against the database.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@ExcludeFromJacocoGeneratedReport
public interface SecurityDatabaseUser {
  enum ACCESS {
    CREATE_RECORD("createRecord", "create records"),//
    READ_RECORD("readRecord", "read records"),//
    UPDATE_RECORD("updateRecord", "update records"),//
    DELETE_RECORD("deletedRecord", "delete records");

    public final String name;
    public final String fullName;

    ACCESS(final String name, final String fullName) {
      this.name = name;
      this.fullName = fullName;
    }
  }

  enum DATABASE_ACCESS {
    UPDATE_SECURITY("updateSecurity", "update security"),//
    UPDATE_SCHEMA("updateSchema", "update schema"),//
    UPDATE_DATABASE_SETTINGS("updateDatabaseSettings", "update database settings"),//
    /**
     * Run {@code BACKUP DATABASE} and {@code EXPORT DATABASE} without the right to change anything (issue #11334). A backup
     * holds the whole database whatever the per-type grants of the user, an export also needs READ_RECORD on what it reads, and
     * {@link #UPDATE_SECURITY} to replace an existing file. No built-in group but {@code admin} may run them, and that one through
     * {@link #UPDATE_SECURITY}, which allows them too. The name travels in the replicated security documents: a cluster stores it
     * only once every peer knows it (capability {@code security-backup-permission}).
     */
    BACKUP_DATABASE("backupDatabase", "back up the database");

    public final String name;
    public final String fullName;

    DATABASE_ACCESS(final String name, final String fullName) {
      this.name = name;
      this.fullName = fullName;
    }

    public static DATABASE_ACCESS getByName(final String name) {
      for (final DATABASE_ACCESS v : DATABASE_ACCESS.values())
        if (v.name.equals(name))
          return v;
      return null;
    }
  }

  boolean requestAccessOnDatabase(DATABASE_ACCESS access);

  boolean requestAccessOnFile(int fileId, ACCESS access);

  /**
   * Per-type access check keyed on the type name rather than a bucket file id. Only path available to gate a type
   * that owns no bucket of its own - a TimeSeries type stores its data in its own engine, not in a
   * {@code LocalBucket}, so it has no file id {@link #requestAccessOnFile} could check against.
   * <p>
   * Defaults to {@code true} (unrestricted) so an implementation that has no notion of type-name-keyed permissions
   * behaves exactly as it did before this method existed.
   */
  default boolean requestAccessOnType(String typeName, ACCESS access) {
    return true;
  }

  /**
   * Whether this user administers the whole server rather than a single database. A capability whose reach is the
   * host itself - evaluating arbitrary JVM code, reading or writing files at a caller-chosen path - crosses every
   * database boundary, so no per-database grant (not even {@link DATABASE_ACCESS#UPDATE_SECURITY}) is enough to
   * authorize it: it is reserved to the server administrator.
   * <p>
   * Defaults to {@code false}: an implementation with no notion of a server administrator grants none.
   */
  default boolean isServerAdministrator() {
    return false;
  }

  /**
   * The fine-grained privileges (conditional record read, property read/update) this user holds on the type that owns
   * {@code fileId}, or {@code null} when it has none, which is the case for every user that only carries plain {@code access}
   * arrays. The hot read paths test this for null before doing any per-record work.
   */
  default TypeAccessPolicy getAccessPolicy(final int fileId) {
    return null;
  }

  /**
   * True when any file of the database carries a policy with a record read rule or a property read rule, so a caller that
   * serves records without loading them (counts, index-only answers, precomputed graph views) must take the record path.
   */
  default boolean hasRecordReadPolicies() {
    return false;
  }

  /**
   * Whether this principal holds less than the user of its name does: a surface that lends the user only a part of its permissions
   * binds such a principal. Another server knows the user by its name alone, so a statement of this principal runs on the server
   * that bound it, or is checked there before it is sent to another one.
   * <p>
   * Defaults to {@code false}: the name stands for exactly these permissions.
   */
  default boolean isNarrowed() {
    return false;
  }

  /**
   * True when any file of the database carries a policy with a record read rule, that is when some record can be hidden from this
   * user. A property read rule alone hides no record, so a caller that only has to know which records exist (the pointers of an
   * adjacency list, the entries of an index) may stay on its fast path for such a user. Defaults to
   * {@link #hasRecordReadPolicies()}, the conservative answer for an implementation that does not tell the two apart.
   */
  default boolean hasRecordReadRules() {
    return hasRecordReadPolicies();
  }

  /**
   * An object standing for the per-type and per-file access of this user as it is now: as long as the same instance is returned,
   * {@link #requestAccessOnFile} and {@link #requestAccessOnType} keep their answers, so a caller asking many of them on a hot path
   * may remember what it found. A change of the grants or of the schema's types answers another instance.
   * <p>
   * Defaults to {@code null}, nothing to remember an answer by: the caller asks again each time.
   */
  default Object getAccessState() {
    return null;
  }

  /**
   * The same principal as a user of another database, holding the grants it has there. Asked when a database link is followed
   * (issue #15819).
   * <p>
   * Defaults to {@code null}: a principal that cannot be mapped, or has no access to that database, is refused.
   */
  default SecurityDatabaseUser onDatabase(Database database) {
    return null;
  }

  /**
   * Whether this principal has access to the database {@code databaseName}, which may not be open: {@link #onDatabase} needs it open.
   * <p>
   * Defaults to {@code false}, as {@link #onDatabase} refuses by default.
   */
  default boolean canAccessDatabase(String databaseName) {
    return false;
  }

  String getName();

  long getResultSetLimit();

  long getReadTimeout();
}
