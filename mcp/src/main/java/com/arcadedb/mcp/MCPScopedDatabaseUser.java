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
package com.arcadedb.mcp;

import com.arcadedb.database.Database;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.TypeAccessPolicy;

/**
 * The database principal an MCP tool runs as: the caller's own, narrowed by the MCP configuration of the database. The
 * operation analysis every write tool runs first can only judge the statement TEXT, and whether a statement changes the schema
 * is not always in its text: a Cypher {@code CREATE (:T)} or {@code MERGE (:T {...})} naming a type that does not exist creates
 * it, and analyzes as a CREATE. Binding this principal makes the engine refuse such a schema change at the one point every
 * route to it passes, {@code checkPermissionsOnDatabase(UPDATE_SCHEMA)}, which the engine demands only when the schema is about
 * to change (a type that exists as requested changes nothing): a configuration with {@code allowSchemaChange=false} then means
 * that no tool can leave the schema different from how it found it. The settings the schema carries
 * ({@code UPDATE_DATABASE_SETTINGS}) are refused the same way, and so are the members a restored file brings (triggers, function
 * libraries, extensions), which the engine asks {@code UPDATE_SCHEMA} for before it installs any of them.
 * <p>
 * With {@code allowAdmin=false} the principal is not the server administrator either, whoever the caller is: what the engine and
 * the query languages reserve to the administrator (the files of the host, user management) stays out of reach of the tools.
 * <p>
 * It can only narrow: every other decision is the caller's own principal's, so the per-type and per-database permissions of
 * the user still apply on top.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class MCPScopedDatabaseUser implements SecurityDatabaseUser {
  private final SecurityDatabaseUser delegate;
  private final boolean              allowSchemaChange;
  private final boolean              allowAdmin;

  private MCPScopedDatabaseUser(final SecurityDatabaseUser delegate, final boolean allowSchemaChange, final boolean allowAdmin) {
    this.delegate = delegate;
    this.allowSchemaChange = allowSchemaChange;
    this.allowAdmin = allowAdmin;
  }

  /** The principal to bind for {@code permissions}: the caller's own when the configuration narrows nothing. */
  public static SecurityDatabaseUser of(final SecurityDatabaseUser user, final MCPPermissions permissions) {
    if (user == null || permissions == null || (permissions.isAllowSchemaChange() && permissions.isAllowAdmin()))
      return user;
    return new MCPScopedDatabaseUser(user, permissions.isAllowSchemaChange(), permissions.isAllowAdmin());
  }

  @Override
  public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
    // The settings of the schema (date formats, time zone, encoding) are part of it: they are saved with it and a change to them
    // is a change to how it reads
    if ((access == DATABASE_ACCESS.UPDATE_SCHEMA || access == DATABASE_ACCESS.UPDATE_DATABASE_SETTINGS) && !allowSchemaChange)
      return false;
    return delegate.requestAccessOnDatabase(access);
  }

  @Override
  public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
    return delegate.requestAccessOnFile(fileId, access);
  }

  @Override
  public boolean requestAccessOnType(final String typeName, final ACCESS access) {
    return delegate.requestAccessOnType(typeName, access);
  }

  @Override
  public TypeAccessPolicy getAccessPolicy(final int fileId) {
    return delegate.getAccessPolicy(fileId);
  }

  @Override
  public boolean hasRecordReadPolicies() {
    return delegate.hasRecordReadPolicies();
  }

  @Override
  public boolean hasRecordReadRules() {
    return delegate.hasRecordReadRules();
  }

  @Override
  public Object getAccessState() {
    return delegate.getAccessState();
  }

  @Override
  public boolean isServerAdministrator() {
    return allowAdmin && delegate.isServerAdministrator();
  }

  /**
   * Whether the MCP configuration holds back a permission the user has: a replica then runs the writes of the principal itself, in the
   * transaction of the tool.
   */
  @Override
  public boolean isNarrowed() {
    return !allowSchemaChange || (!allowAdmin && delegate.isServerAdministrator()) || delegate.isNarrowed();
  }

  /** Database links are followed by a principal that may change the schema, narrowed there as it is here. */
  @Override
  public SecurityDatabaseUser onDatabase(final Database database) {
    if (!allowSchemaChange)
      return null;
    final SecurityDatabaseUser there = delegate.onDatabase(database);
    return there != null ? new MCPScopedDatabaseUser(there, true, allowAdmin) : null;
  }

  /** As {@link #onDatabase}. */
  @Override
  public boolean canAccessDatabase(final String databaseName) {
    return allowSchemaChange && delegate.canAccessDatabase(databaseName);
  }

  @Override
  public String getName() {
    return delegate.getName();
  }

  @Override
  public long getResultSetLimit() {
    return delegate.getResultSetLimit();
  }

  @Override
  public long getReadTimeout() {
    return delegate.getReadTimeout();
  }
}
