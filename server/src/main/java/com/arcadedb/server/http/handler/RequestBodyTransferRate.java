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
package com.arcadedb.server.http.handler;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.http.RequestBodyTooSlowException;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.AttachmentKey;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.TimeUnit;

/**
 * The minimum average rate a request body has to arrive at: after a grace time of {@code arcadedb.network.socketTimeout} spent
 * waiting for the client, {@link #MIN_BYTES_PER_SECOND} on average. Only the time spent inside a read counts, so what the
 * server does between two reads is never charged to the client. One instance per body, used by the thread reading it.
 * <p>
 * The rate is the average over what was received so far, so a body that arrived fast can then pause: for as long as its
 * average stays above the minimum, the only bound on a pause is the socket timeout.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class RequestBodyTransferRate {
  static final         long                   MIN_BYTES_PER_SECOND = 16 * 1024;
  private static final long                  DEFAULT_GRACE_MS     = 30_000;
  private static final AttachmentKey<Boolean> TOO_SLOW            = AttachmentKey.create(Boolean.class);

  private final HttpServerExchange exchange;
  private final long               graceNanos;
  private final long               declaredLength;
  private       long               received;
  private       long               waitedNanos;

  RequestBodyTransferRate(final HttpServerExchange exchange, final long graceNanos) {
    this.exchange = exchange;
    this.graceNanos = graceNanos;
    this.declaredLength = exchange.getRequestContentLength();
  }

  static long graceNanos(final ContextConfiguration configuration) {
    final long timeout = configuration.getValueAsLong(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);
    return TimeUnit.MILLISECONDS.toNanos(timeout > 0 ? timeout : DEFAULT_GRACE_MS);
  }

  /** Whether the body of the exchange was refused for its rate: what is left of it is not waited for. */
  static boolean isRefused(final HttpServerExchange exchange) {
    return exchange.getAttachment(TOO_SLOW) != null;
  }

  /**
   * Accounts one read of the body that started at {@code startNanos} and returned {@code read}.
   *
   * @throws RequestBodyTooSlowException when the body is below the minimum rate and is not complete yet
   */
  void account(final long startNanos, final int read) throws RequestBodyTooSlowException {
    if (read < 0)
      return;
    waitedNanos += System.nanoTime() - startNanos;
    received += read;
    if ((declaredLength < 0 || received < declaredLength)
        && waitedNanos - graceNanos > received * (1_000_000_000D / MIN_BYTES_PER_SECOND)) {
      exchange.putAttachment(TOO_SLOW, Boolean.TRUE);
      throw new RequestBodyTooSlowException(
          "Request body received below the minimum rate of " + MIN_BYTES_PER_SECOND + " bytes per second");
    }
  }

  /** The stream of a body that is buffered, with its rate checked. */
  InputStream check(final InputStream in) {
    return new FilterInputStream(in) {
      @Override
      public int read() throws IOException {
        final long start = System.nanoTime();
        final int read = super.read();
        account(start, read < 0 ? -1 : 1);
        return read;
      }

      @Override
      public int read(final byte[] b, final int off, final int len) throws IOException {
        final long start = System.nanoTime();
        final int read = super.read(b, off, len);
        account(start, read);
        return read;
      }
    };
  }
}
