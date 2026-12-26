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

import java.nio.ByteBuffer;
import java.util.function.Supplier;

/**
 * The content of a record read through a database link. The RIDs stored in it are the ones of the linked database, so whoever decodes one
 * passes it to {@link #rid(int, long)} to have it as seen from the source database. The mark rides on the buffer, so it covers every way
 * the content is read, embedded documents and collections included, and the records of a local database pay nothing for it.
 * <p>
 * The bytes themselves are not rewritten: they must never be written into the source database.
 */
public final class LinkedBinary extends Binary {
  private final DatabaseInternal source;
  private final DatabaseInternal target;
  private final int              link;

  private LinkedBinary(final byte[] content, final int size, final DatabaseInternal source, final DatabaseInternal target,
      final int link) {
    super(content, size);
    this.source = source;
    this.target = target;
    this.link = link;
  }

  private LinkedBinary(final ByteBuffer slice, final LinkedBinary parent) {
    super(slice);
    this.source = parent.source;
    this.target = parent.target;
    this.link = parent.link;
  }

  /** A marked copy of the content of a record of {@code target}, reached through the link number {@code link} of {@code source}. */
  public static LinkedBinary of(final Binary content, final DatabaseInternal source, final DatabaseInternal target, final int link) {
    final byte[] bytes = content.toByteArray();
    return new LinkedBinary(bytes, bytes.length, source, target, link);
  }

  /** Marks other content of the same record: a decrypted or decompressed value, or one kept in an external bucket. */
  public LinkedBinary wrap(final Binary content) {
    return of(content, source, target, link);
  }

  /** Reads from the linked database what the content only refers to, with the grants the caller has there. */
  public <T> T readAsCaller(final Supplier<T> read) {
    return DatabaseLinks.readAsCaller(source, target, read);
  }

  public RID rid(final int bucketId, final long position) {
    return DatabaseLinks.fromTarget(source, target, link, bucketId, position);
  }

  @Override
  public Binary slice() {
    return new LinkedBinary(super.slice().buffer, this);
  }

  @Override
  public Binary slice(final int position) {
    return new LinkedBinary(super.slice(position).buffer, this);
  }

  @Override
  public Binary slice(final int position, final int length) {
    return new LinkedBinary(super.slice(position, length).buffer, this);
  }

  @Override
  public Binary copyOfContent() {
    return wrap(super.copyOfContent());
  }

  @Override
  public Binary copy() {
    final LinkedBinary copy = new LinkedBinary(content, size, source, target, link);
    copy.autoResizable = autoResizable;
    copy.buffer.position(buffer.position());
    copy.buffer.limit(buffer.limit());
    return copy;
  }
}
