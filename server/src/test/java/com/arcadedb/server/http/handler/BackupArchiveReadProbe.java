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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Watches the channels {@link BackupArchiveHandler} reads archives through (issue #15629): the largest read asked for, and whether the
 * channel was closed, which the handler does on its way out whatever the outcome. Close the probe to take it off the handler.
 */
public final class BackupArchiveReadProbe implements AutoCloseable {
  public final AtomicInteger reads       = new AtomicInteger();
  public final AtomicInteger largestRead = new AtomicInteger();
  public final AtomicInteger opened      = new AtomicInteger();
  public final AtomicInteger closed      = new AtomicInteger();

  /** @param beforeFirstRead runs once per download, after the length of the archive was taken and before any byte of it is read */
  public BackupArchiveReadProbe(final Runnable beforeFirstRead) {
    this(beforeFirstRead, () -> {
    });
  }

  /** @param afterOpen runs each time an archive was opened, before its digest is read */
  public BackupArchiveReadProbe(final Runnable beforeFirstRead, final Runnable afterOpen) {
    BackupArchiveHandler.channelWrapperForTesting = channel -> {
      opened.incrementAndGet();
      afterOpen.run();
      final AtomicBoolean started = new AtomicBoolean();
      return new SeekableByteChannel() {
        @Override
        public int read(final ByteBuffer dst) throws IOException {
          if (started.compareAndSet(false, true))
            beforeFirstRead.run();
          reads.incrementAndGet();
          largestRead.accumulateAndGet(dst.remaining(), Math::max);
          return channel.read(dst);
        }

        @Override
        public int write(final ByteBuffer src) {
          throw new UnsupportedOperationException();
        }

        @Override
        public long position() throws IOException {
          return channel.position();
        }

        @Override
        public SeekableByteChannel position(final long newPosition) throws IOException {
          channel.position(newPosition);
          return this;
        }

        @Override
        public long size() throws IOException {
          return channel.size();
        }

        @Override
        public SeekableByteChannel truncate(final long size) {
          throw new UnsupportedOperationException();
        }

        @Override
        public boolean isOpen() {
          return channel.isOpen();
        }

        @Override
        public void close() throws IOException {
          channel.close();
          closed.incrementAndGet();
        }
      };
    };
  }

  @Override
  public void close() {
    BackupArchiveHandler.channelWrapperForTesting = null;
  }
}
