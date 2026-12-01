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
package com.arcadedb.server.grpc;

import com.arcadedb.database.RID;

/**
 * Reads a record id out of a gRPC request field, and turns a record id the engine cannot read into a client error.
 * <p>
 * The engine's {@link RID#RID(String)} reads a textual record id and throws whatever the text deserves: an
 * {@link IllegalArgumentException} for a text that is not a record id at all, a {@link NumberFormatException} for a text
 * whose parts are not numbers, an {@link IndexOutOfBoundsException} for a text whose second part is missing
 * ({@code "#1:"}), and a {@link NoSuchElementException} for a text that is only the sigil ({@code "#"}).
 * <p>
 * The first two are {@link IllegalArgumentException}s, so the gRPC error mapper already classifies them as
 * {@code INVALID_ARGUMENT} - "the client asked for something wrong". The last two are not: the mapper does not know
 * them, so they fell through to {@code SERVER} and the client was answered {@code INTERNAL} - "the server broke, safe
 * to retry" - for a record id it simply got wrong. A client that retries will fail the same way forever, and a driver
 * that treats {@code INTERNAL} as retryable turns one typo into a retry loop.
 * <p>
 * The other surfaces do not have this problem, because they check the shape before they convert: the HTTP
 * {@code $rid} parameter marker refuses a text that {@link RID#is(String)} does not accept, and the SQL and openCypher
 * paths only convert a text {@link RID#is(String)} accepted. This helper is the gRPC counterpart of that check, and it
 * keeps the engine's own acceptances untouched: a text the engine reads as a record id is still read as one, a text it
 * refuses is refused with a refusal the client can act on.
 */
final class GrpcRidParser {
  private GrpcRidParser() {
  }

  /**
   * Reads a record id out of a request field.
   *
   * @param ridStr the text the client sent
   *
   * @return the record id it names
   *
   * @throws IllegalArgumentException when the text is absent or names a record id the engine cannot read. The gRPC
   *                                  error mapper classifies it as {@code INVALID_ARGUMENT}.
   */
  static RID parse(final String ridStr) {
    if (ridStr == null || ridStr.isBlank())
      throw new IllegalArgumentException("rid is required");

    try {
      return new RID(ridStr);
    } catch (final IllegalArgumentException e) {
      // The engine's own refusal: a text that is not a record id, or one whose parts are not numbers. It is already
      // an IllegalArgumentException, so it keeps its message and reaches the client as INVALID_ARGUMENT.
      throw e;
    } catch (final RuntimeException e) {
      // The engine's parse failures that are NOT IllegalArgumentException: a text whose second part is missing
      // ("#1:") and a text that is only the sigil ("#"). They are the client's mistake, not the server's, so they are
      // reworded as the refusal they are. The engine's own message ("Index 1 out of bounds for length 1") says
      // nothing the caller can act on, so it is not passed on: the caller gets the shape it has to fix.
      throw new IllegalArgumentException("The RID '" + ridStr + "' is not valid: it must be in the form '#<bucket>:<position>'", e);
    }
  }
}
