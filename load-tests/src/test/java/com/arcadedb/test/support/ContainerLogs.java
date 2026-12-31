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
package com.arcadedb.test.support;

import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.command.LogContainerCmd;
import com.github.dockerjava.api.model.Frame;
import org.testcontainers.containers.GenericContainer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Reads the log of a container as a stream, in bounded memory.
 * <p>
 * {@code GenericContainer.getLogs()} builds one {@code String} of the whole log. A node that logs in a loop writes more than a
 * {@code String} can hold, and the {@code OutOfMemoryError} kills the test JVM: the failure of the test, the log that explains it and
 * every test class still to run are lost (issue #16106).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class ContainerLogs {

  /** The most {@link #writeTo} keeps of one log: half from its start, where a problem begins, and half from its end. */
  static final int MAX_FILE_BYTES = 128 * 1024 * 1024;

  /** A longer line is handed over in pieces, so that a log without line ends stays bounded too. */
  static final int MAX_LINE_BYTES = 1024 * 1024;

  /** A Docker daemon that stops answering must not hold the test for good. */
  private static final long READ_TIMEOUT_MINUTES = 10;

  private ContainerLogs() {
  }

  /** Writes the log of {@code container} to {@code file}, without its middle when it is over {@link #MAX_FILE_BYTES}. */
  static void writeTo(final GenericContainer<?> container, final Path file) throws IOException {
    try (final OutputStream out = new HeadAndTail(Files.newOutputStream(file), MAX_FILE_BYTES / 2, MAX_FILE_BYTES / 2)) {
      read(container, command(container), out);
    }
  }

  /** Hands every line of the log to {@code consumer}, without its line end. */
  public static void forEachLine(final GenericContainer<?> container, final Consumer<String> consumer) {
    readLines(container, command(container), consumer);
  }

  /** As {@link #forEachLine}, for the last {@code lines} lines only. */
  static void forEachLastLine(final GenericContainer<?> container, final int lines, final Consumer<String> consumer) {
    readLines(container, command(container).withTail(lines), consumer);
  }

  /** How many times each of {@code markers} appears in the log, in the order given. A marker is matched within a line. */
  public static int[] count(final GenericContainer<?> container, final String... markers) {
    final int[] counts = new int[markers.length];
    forEachLine(container, line -> addOccurrences(line, markers, counts));
    return counts;
  }

  static void addOccurrences(final String line, final String[] markers, final int[] counts) {
    for (int i = 0; i < markers.length; i++)
      for (int from = line.indexOf(markers[i]); from >= 0; from = line.indexOf(markers[i], from + markers[i].length()))
        ++counts[i];
  }

  private static LogContainerCmd command(final GenericContainer<?> container) {
    return container.getDockerClient().logContainerCmd(container.getContainerId()).withStdOut(true).withStdErr(true)
        .withFollowStream(false);
  }

  private static void readLines(final GenericContainer<?> container, final LogContainerCmd command, final Consumer<String> consumer) {
    try (final OutputStream out = new Lines(consumer, MAX_LINE_BYTES)) {
      read(container, command, out);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void read(final GenericContainer<?> container, final LogContainerCmd command, final OutputStream out) throws IOException {
    // An exception of onNext reaches awaitCompletion through the callback's onError
    try (final ResultCallback.Adapter<Frame> callback = new ResultCallback.Adapter<>() {
      @Override
      public void onNext(final Frame frame) {
        try {
          out.write(frame.getPayload());
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }) {
      if (!command.exec(callback).awaitCompletion(READ_TIMEOUT_MINUTES, TimeUnit.MINUTES))
        throw new IOException("the log of container " + container.getContainerId() + " was not read within " + READ_TIMEOUT_MINUTES
            + " minutes");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("interrupted while reading the log of container " + container.getContainerId(), e);
    }
  }

  /** Splits what is written to it into lines. */
  static final class Lines extends OutputStream {
    private final Consumer<String>      consumer;
    private final int                   maxLineBytes;
    private final ByteArrayOutputStream line = new ByteArrayOutputStream(1024);

    Lines(final Consumer<String> consumer, final int maxLineBytes) {
      this.consumer = consumer;
      this.maxLineBytes = maxLineBytes;
    }

    @Override
    public void write(final int b) {
      if (b == '\n')
        emit();
      else {
        if (line.size() >= maxLineBytes)
          emit();
        line.write(b);
      }
    }

    @Override
    public void write(final byte[] bytes, final int offset, final int length) {
      for (int i = offset; i < offset + length; i++)
        write(bytes[i]);
    }

    /** Hands over a last line that has no line end. */
    @Override
    public void close() {
      if (line.size() > 0)
        emit();
    }

    private void emit() {
      consumer.accept(line.toString(StandardCharsets.UTF_8));
      line.reset();
    }
  }

  /** Passes on the first {@code headBytes} and the last {@code tailBytes} written to it, with a line in between that says what is missing. */
  static final class HeadAndTail extends OutputStream {
    private final OutputStream out;
    private final int          tailBytes;
    private       long         headLeft;
    /** The last bytes past the head, as a ring that starts over at {@code tailTotal % tailBytes}. Allocated only when there are any. */
    private       byte[]       tail;
    private       long         tailTotal;

    HeadAndTail(final OutputStream out, final int headBytes, final int tailBytes) {
      this.out = out;
      this.headLeft = headBytes;
      this.tailBytes = tailBytes;
    }

    @Override
    public void write(final int b) throws IOException {
      write(new byte[] { (byte) b }, 0, 1);
    }

    @Override
    public void write(final byte[] bytes, final int offset, final int length) throws IOException {
      final int head = (int) Math.min(headLeft, length);
      if (head > 0) {
        out.write(bytes, offset, head);
        headLeft -= head;
      }
      if (head == length)
        return;

      if (tail == null)
        tail = new byte[tailBytes];
      int from = offset + head;
      int left = length - head;
      while (left > 0) {
        final int position = (int) (tailTotal % tailBytes);
        final int copied = Math.min(left, tailBytes - position);
        System.arraycopy(bytes, from, tail, position, copied);
        tailTotal += copied;
        from += copied;
        left -= copied;
      }
    }

    @Override
    public void close() throws IOException {
      try (out) {
        if (tailTotal > tailBytes) {
          out.write(("\n... " + (tailTotal - tailBytes) + " bytes left out ...\n").getBytes(StandardCharsets.UTF_8));
          final int start = (int) (tailTotal % tailBytes);
          out.write(tail, start, tailBytes - start);
          out.write(tail, 0, start);
        } else if (tailTotal > 0)
          out.write(tail, 0, (int) tailTotal);
        tailTotal = 0;
      }
    }
  }
}
