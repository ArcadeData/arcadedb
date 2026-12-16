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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A {@link SecurityDatabaseUser} for the engine tests of the fine-grained privileges. It resolves the bits and the policy of a type
 * the way the server does (the unconditional denies clear a bit, a conditional read grant sets the read bit), keyed on the buckets
 * of the configured types; every other file is default-allow.
 */
public final class PolicyTestUser implements SecurityDatabaseUser {
  private final Map<Integer, boolean[]>         bits     = new HashMap<>();
  private final Map<Integer, TypeAccessPolicy>  policies = new HashMap<>();
  private       boolean                         hasReadPolicies;
  private final Database                        database;

  private PolicyTestUser(final Database database) {
    this.database = database;
  }

  public static Builder forDatabase(final Database database) {
    return new Builder(database);
  }

  public static final class Builder {
    private final PolicyTestUser user;

    private Builder(final Database database) {
      this.user = new PolicyTestUser(database);
    }

    /**
     * @param access     the plain {@code access} names of the type ({@code createRecord}, {@code readRecord}, ...)
     * @param privileges the {@code privileges} entries, as JSON
     */
    public Builder type(final String typeName, final String[] access, final String... privileges) {
      final DocumentType type = user.database.getSchema().getType(typeName);
      final boolean[] accessBits = new boolean[4];
      for (final String name : access)
        switch (name) {
        case "createRecord" -> accessBits[0] = true;
        case "readRecord" -> accessBits[1] = true;
        case "updateRecord" -> accessBits[2] = true;
        case "deleteRecord" -> accessBits[3] = true;
        default -> throw new IllegalArgumentException(name);
        }

      final List<JSONObject> list = new ArrayList<>();
      for (final String privilege : privileges)
        list.add(new JSONObject(privilege));
      final TypeAccessPolicy policy = TypeAccessPolicy.of(accessBits[1], list);
      final boolean[] denies = policy.unconditionalDenies();
      accessBits[0] &= !denies[0];
      accessBits[1] = (accessBits[1] || policy.grantsRead()) && !denies[1];
      accessBits[2] &= !denies[2];
      accessBits[3] &= !denies[3];

      for (final Bucket bucket : type.getInvolvedBuckets()) {
        user.bits.put(bucket.getFileId(), accessBits);
        if (!policy.isTrivial())
          user.policies.put(bucket.getFileId(), policy);
      }
      if (policy.hasRecordReadRules() || policy.hasPropertyReadRules())
        user.hasReadPolicies = true;
      return this;
    }

    /** Builds the user and binds it to the current thread. */
    public PolicyTestUser bind() {
      DatabaseContext.INSTANCE.getContext(user.database.getDatabasePath()).setCurrentUser(user);
      return user;
    }
  }

  public static void unbind(final Database database) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }

  @Override
  public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
    return true;
  }

  @Override
  public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
    final boolean[] b = bits.get(fileId);
    return b == null || b[access.ordinal()];
  }

  @Override
  public TypeAccessPolicy getAccessPolicy(final int fileId) {
    return policies.get(fileId);
  }

  @Override
  public boolean hasRecordReadPolicies() {
    return hasReadPolicies;
  }

  @Override
  public boolean hasRecordReadRules() {
    for (final TypeAccessPolicy policy : policies.values())
      if (policy.hasRecordReadRules())
        return true;
    return false;
  }

  @Override
  public String getName() {
    return "policyUser";
  }

  @Override
  public long getResultSetLimit() {
    return -1L;
  }

  @Override
  public long getReadTimeout() {
    return -1L;
  }
}
