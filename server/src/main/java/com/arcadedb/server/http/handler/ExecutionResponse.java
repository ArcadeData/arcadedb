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

import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderMap;
import io.undertow.util.Headers;
import io.undertow.util.HttpString;
import io.undertow.util.StatusCodes;

import java.util.logging.Level;

public class ExecutionResponse {
  private final int    code;
  private final String response;
  private final byte[] binary;
  /**
   * Response headers to send with this response, as name/value pairs, or null when there are none - which is what
   * almost every response has, so the common case allocates nothing. Used to carry the headers a follower relays from
   * the leader's answer to a forwarded request, such as {@code Retry-After} (issue #8343).
   */
  private String[]     headers;
  /**
   * The answer to replay, from the idempotency cache, to a retry of this request that asks for
   * {@code text/event-stream}; null when there is none (issue #8331).
   */
  private String       eventStreamReplay;
  /**
   * True when the handler has already written the response itself, as a stream, and this object only describes it
   * for the idempotency cache: {@link #send} must not write it again (issue #8331).
   */
  private boolean      alreadySent;
  /**
   * True when the heap the body takes has been charged to the budget the queries share by the handler that built it, until the exchange
   * completes (see {@link #holding}): a large body that arrives without that is charged when it is sent.
   */
  private boolean      accounted;

  public ExecutionResponse(final int code, final String response) {
    this.code = code;
    this.response = response;
    this.binary = null;
  }

  public ExecutionResponse(final int code, final byte[] bytes) {
    this.code = code;
    this.response = null;
    this.binary = bytes;
  }

  public int getCode() {
    return code;
  }

  public String getResponse() {
    return response;
  }

  public byte[] getBinary() {
    return binary;
  }

  public boolean isBinary() {
    return binary != null;
  }

  /**
   * Adds a header to send with this response. A second call with the same name replaces the first value.
   *
   * @return this response, for chaining
   */
  public ExecutionResponse setHeader(final String name, final String value) {
    if (headers != null)
      for (int i = 0; i < headers.length; i += 2)
        if (headers[i].equalsIgnoreCase(name)) {
          headers[i + 1] = value;
          return this;
        }

    final int size = headers == null ? 0 : headers.length;
    final String[] extended = new String[size + 2];
    if (headers != null)
      System.arraycopy(headers, 0, extended, 0, size);
    extended[size] = name;
    extended[size + 1] = value;
    headers = extended;
    return this;
  }

  /**
   * Sets the complete SSE body a retry asking for {@code text/event-stream} is replayed from the idempotency cache.
   *
   * @return this response, for chaining
   */
  public ExecutionResponse setEventStreamReplay(final String eventStreamReplay) {
    this.eventStreamReplay = eventStreamReplay;
    return this;
  }

  public String getEventStreamReplay() {
    return eventStreamReplay;
  }

  /**
   * Marks this response as already written by the handler, as a stream: it is then only what the idempotency cache
   * records of the request, and {@link #send} writes nothing.
   *
   * @return this response, for chaining
   */
  public ExecutionResponse markAlreadySent() {
    this.alreadySent = true;
    return this;
  }

  /** The value of a header set with {@link #setHeader}, matched case-insensitively, or null. */
  public String getHeader(final String name) {
    if (headers != null)
      for (int i = 0; i < headers.length; i += 2)
        if (headers[i].equalsIgnoreCase(name))
          return headers[i + 1];
    return null;
  }

  /** Copies the headers set with {@link #setHeader} onto {@code target}. Package-private for tests. */
  void applyHeaders(final HeaderMap target) {
    if (headers != null)
      for (int i = 0; i < headers.length; i += 2)
        target.put(HttpString.tryFromString(headers[i]), headers[i + 1]);
  }

  /**
   * Declares that the handler built the body of this response under {@code heap}: what the heap holds is replaced by what the body
   * takes while it goes out, and given back to the budget when the exchange completes. The response is refused here, before it is
   * returned, when the budget cannot hold it.
   *
   * @return this response, for chaining
   */
  public ExecutionResponse holding(final ResponseHeap heap, final HttpServerExchange exchange) {
    heap.holdUntilSent(bodyBytes(), exchange);
    accounted = true;
    return this;
  }

  /**
   * Sends this response and ends the exchange.
   *
   * @param writeTimeoutMs the budget one blocking write of the body may make no progress for, see
   *                       {@link WriteBoundedOutputStream#send(HttpServerExchange, String, int)}
   */
  public void send(final HttpServerExchange exchange, final int writeTimeoutMs) {
    if (alreadySent)
      return;
    if (exchange.isResponseStarted()) {
      // A handler that started streaming its answer and then returned a response anyway (issue #8642): a status
      // code cannot be set on a response already on the wire, and trying makes Undertow throw UT000002. The
      // handler owns the stream and has to end it itself; all that is left to do here is say so.
      LogManager.instance().log(this, Level.WARNING,
          "Discarded a %d response to a request whose response had already been started", code);
      return;
    }
    holdBody(exchange);
    exchange.setStatusCode(code);
    applyHeaders(exchange.getResponseHeaders());
    if (code == StatusCodes.NOT_MODIFIED)
      // No content and no Content-Length: a 304 may only declare the length of the representation it stands for (RFC 9110)
      exchange.endExchange();
    else if (binary != null) {
      exchange.getResponseHeaders().put(Headers.CONTENT_LENGTH, binary.length);
      WriteBoundedOutputStream.send(exchange, binary, writeTimeoutMs);
    } else
      WriteBoundedOutputStream.send(exchange, response, writeTimeoutMs);
  }

  /**
   * Charges the body to the heap budget until the exchange completes, when the handler did not (see {@link #holding}) and it is large
   * enough to matter: while it goes out the response is its text and the bytes it is encoded to, and a client that reads slowly keeps
   * both for as long as it takes. Refuses the response when the budget cannot hold it, before a byte of it is sent.
   */
  private void holdBody(final HttpServerExchange exchange) {
    if (accounted)
      return;
    final long bytes = bodyBytes();
    if (bytes < QueryHeapTracker.UNRESERVED_BYTES || !QueryHeapBudget.isEnabled())
      return;
    try (final ResponseHeap heap = new ResponseHeap("HTTP response")) {
      heap.holdUntilSent(bytes, exchange);
    }
  }

  /** The heap the body takes while it goes out: the text of the response and the bytes it is encoded to. */
  private long bodyBytes() {
    return binary != null ? binary.length : response != null ? 2L * response.length() : 0L;
  }
}
