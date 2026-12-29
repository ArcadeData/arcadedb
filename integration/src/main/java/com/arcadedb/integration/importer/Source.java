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
package com.arcadedb.integration.importer;

import com.arcadedb.log.LogManager;
import com.arcadedb.utility.UrlRedaction;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.Callable;
import java.util.logging.Level;

/**
 * A source being imported. Every acquisition of one owns it in a try-with-resources scope: the importer reads several sources in
 * one run, and a source held in a field that each phase overwrote closed only the last one (issue #10772).
 */
public class Source implements Closeable {
  public final  String                                      url;
  public        InputStream                                 inputStream;
  public final  long                                        totalSize;
  public final  boolean                                     compressed;
  private final com.arcadedb.utility.Callable<Void, Source> resetCallback;
  private final Callable<Void>                              closeCallback;
  private       boolean                                     closed;

  public Source(final String url, final InputStream inputStream, final long totalSize, final boolean compressed,
      final com.arcadedb.utility.Callable<Void, Source> resetCallback, final Callable<Void> closeCallback) {
    this.url = url;
    this.inputStream = inputStream;
    this.totalSize = totalSize;
    this.compressed = compressed;
    this.resetCallback = resetCallback;
    this.closeCallback = closeCallback;
  }

  /**
   * Re-opens the underlying stream from the beginning. A failure here leaves the source unreadable, so it is
   * propagated rather than only logged: swallowing it turned a broken re-open into an empty stream, and the import
   * then reported a successful run with zero records instead of an error (issue #6810).
   */
  public void reset() throws IOException {
    // A CLOSED SOURCE IS OUT OF ITS OWNER'S SCOPE: RE-OPENING IT WOULD CREATE A STREAM THAT NOTHING CLOSES (ISSUE #10772)
    if (closed)
      throw new IllegalStateException("Source " + this + " is closed");

    if (resetCallback == null)
      return;

    try {
      resetCallback.call(this);
    } catch (final RuntimeException e) {
      // com.arcadedb.utility.Callable.call() declares no checked exception, so both reset callbacks in
      // SourceDiscovery already wrap their IOException into an ImportException: a RuntimeException is the only thing
      // that can arrive here
      LogManager.instance().log(this, Level.SEVERE, "Error on resetting source %s", e, this);
      throw e;
    }
  }

  /**
   * Closes the stream and runs the close callback, which disconnects a remote source. Idempotent, and it never throws: a failure is
   * logged, so a close in a {@code finally} cannot hide the exception that is leaving the scope.
   */
  @Override
  public void close() {
    if (closed)
      return;
    closed = true;
    // TWO INDEPENDENT STEPS: A STREAM THAT FAILS TO CLOSE MUST NOT SKIP THE CALLBACK, WHICH DISCONNECTS A REMOTE SOURCE, AND THE
    // closed GUARD ABOVE LEAVES NO SECOND CHANCE TO RUN IT
    try {
      // Close the current inputStream first - this is important when reset() was called,
      // as it creates a new stream that the closeCallback doesn't know about.
      // See GitHub issue #1627.
      if (inputStream != null)
        inputStream.close();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on closing source %s", e, this);
    } finally {
      // Call the closeCallback for any additional cleanup (e.g., disconnecting HTTP connections)
      if (closeCallback != null) {
        try {
          closeCallback.call();
        } catch (final Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on releasing source %s", e, this);
        }
      }
    }
  }

  public boolean isClosed() {
    return closed;
  }

  @Override
  public String toString() {
    return UrlRedaction.redact(url) + " (compressed=" + compressed + " size=" + totalSize + ")";
  }
}
