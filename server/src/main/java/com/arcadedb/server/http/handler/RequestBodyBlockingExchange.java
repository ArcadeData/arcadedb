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
import io.undertow.io.Receiver;
import io.undertow.io.Sender;
import io.undertow.server.BlockingHttpExchange;
import io.undertow.server.HttpServerExchange;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.logging.Level;

/**
 * The blocking mode of every exchange of the HTTP server. It differs from the one of Undertow in how it ends an exchange whose
 * request body was not read to its end: Undertow reads the rest of it however long that takes, this one reads it for a bounded
 * budget and then cuts the request off. Use {@link #start} instead of {@code HttpServerExchange.startBlocking()}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class RequestBodyBlockingExchange implements BlockingHttpExchange {
  private final HttpServerExchange   exchange;
  private final BlockingHttpExchange standard;

  private RequestBodyBlockingExchange(final HttpServerExchange exchange, final BlockingHttpExchange standard) {
    this.exchange = exchange;
    this.standard = standard;
  }

  public static void start(final HttpServerExchange exchange) {
    exchange.startBlocking();
    final BlockingHttpExchange standard = exchange.startBlocking((BlockingHttpExchange) null);
    exchange.startBlocking(new RequestBodyBlockingExchange(exchange, standard));
  }

  @Override
  public InputStream getInputStream() {
    return standard.getInputStream();
  }

  @Override
  public OutputStream getOutputStream() {
    return standard.getOutputStream();
  }

  @Override
  public Sender getSender() {
    return standard.getSender();
  }

  @Override
  public Receiver getReceiver() {
    return standard.getReceiver();
  }

  @Override
  public void close() throws IOException {
    try {
      if (!exchange.isInIoThread() && !exchange.isRequestComplete()) {
        // The response goes out first: the client may be waiting for it before it stops sending
        if (!exchange.isResponseComplete())
          try {
            standard.getOutputStream().close();
          } catch (final IOException e) {
            LogManager.instance().log(this, Level.FINE, "Error closing a response: %s", e.getMessage());
          }
        AbstractServerHttpHandler.discardOrCutOffRequestBody(exchange);
      }
    } finally {
      standard.close();
    }
  }
}
