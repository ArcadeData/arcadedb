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

/**
 * A document of a linked database. It is bound to that database, so its properties are read there, while its identity and the RIDs it holds
 * are the ones seen from the source database. Read-only.
 */
public class LinkedDocument extends ImmutableDocument {
  private final DatabaseInternal source;

  LinkedDocument(final DatabaseInternal source, final DatabaseInternal target, final RID rid, final Binary buffer) {
    super(target, target.getSchema().getTypeByBucketId(RID.localBucketOf(rid.getBucketId())),
        new DatabaseRID(source, rid.getBucketId(), rid.getPosition()), buffer);
    this.source = source;
  }

  /** The database the record is seen from: its RIDs, and the ones it gives, are of that one. */
  @Override
  public Database getDatabase() {
    return source;
  }

  @Override
  public MutableDocument modify() {
    throw DatabaseLinks.readOnly("Modifying", rid);
  }

  @Override
  public void delete() {
    throw DatabaseLinks.readOnly("Deleting", rid);
  }

  @Override
  public void reload() {
    if (DatabaseLinks.lookupOrNull(source, rid) instanceof LinkedDocument current)
      buffer = current.buffer;
  }
}
