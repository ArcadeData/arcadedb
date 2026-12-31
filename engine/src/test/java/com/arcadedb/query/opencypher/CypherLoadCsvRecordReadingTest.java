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
package com.arcadedb.query.opencypher;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.ExternalResourceException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How {@code LOAD CSV} splits its source into records: where a record ends, how long one may be when it spans lines, and that
 * reading one ends with the command that asked for it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
// A hang detector, not a latency bound
@Timeout(value = 3, unit = TimeUnit.MINUTES)
class CypherLoadCsvRecordReadingTest extends TestHelper {
  /** How long the trickling source keeps sending: far longer than the tripwire below, short enough to end a run by itself. */
  private static final long SOURCE_LIFE_MS = 20_000;
  /** A tripwire between a read that ends with its command (about a second) and one that lasts as long as its source. */
  private static final long TRIPWIRE_MS    = 10_000;

  @TempDir
  private Path dataDir;

  @AfterEach
  void resetSettings() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES,
        GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES.getDefValue());
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH,
        GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getDefValue());
  }

  @Test
  void emptyAndDoubledQuotesKeepOneRecordPerLine() throws IOException {
    final String url = write("quotes.csv", "a,\"\",b\n\"say \"\"hi\"\"\",x,\"a\"\"b\"\n\"\",last,row\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        List.of("a", "", "b"), //
        List.of("say \"hi\"", "x", "a\"b"), //
        List.of("", "last", "row"));
  }

  @Test
  void aQuoteInsideAnUnquotedFieldIsAPlainCharacter() throws IOException {
    final String url = write("unquoted.csv", "12\" pipe,3\nnext,4\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).containsExactly(//
        List.of("12\" pipe", "3"), //
        List.of("next", "4"));
  }

  @Test
  void aQuotedFieldMaySpanLines() throws IOException {
    final String url = write("multiline.csv",
        "name,\"long\nnote\"\nbob,\"line one\r\nline two, with \"\"quotes\"\"\n\nline four\"\nann,\"back\\\" slash\"\n");

    final List<Object> rows = read(
        "LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN [row.name, row.`long\nnote`] AS row");

    assertThat(rows).containsExactly(//
        List.of("bob", "line one\nline two, with \"quotes\"\n\nline four"), //
        List.of("ann", "back\" slash"));
  }

  @Test
  void aLongerFieldTerminatorIsFollowedAcrossLines() throws IOException {
    final String url = write("terminator.csv", "a||\"\"||\"one\ntwo||three\"||d\ne||f\"||g\n");

    assertThat(read("LOAD CSV FROM '" + url + "' AS row FIELDTERMINATOR '||' RETURN row")).containsExactly(//
        List.of("a", "", "one\ntwo||three", "d"), //
        List.of("e", "f\"", "g"));
  }

  @Test
  void writtenRecordsReadBackAsWritten() throws IOException {
    final Random random = new Random(42);
    final char[] alphabet = { 'a', 'b', ' ', ',', ';', '"', '"', '\n' };
    final List<List<String>> expected = new ArrayList<>();
    final StringBuilder csv = new StringBuilder();

    for (int record = 0; record < 500; record++) {
      final List<String> fields = new ArrayList<>();
      final int fieldCount = 1 + random.nextInt(4);
      for (int f = 0; f < fieldCount; f++) {
        final StringBuilder value = new StringBuilder("v");
        for (int i = random.nextInt(8); i > 0; i--)
          value.append(alphabet[random.nextInt(alphabet.length)]);
        final String field = value.toString();
        fields.add(field);

        if (f > 0)
          csv.append(',');
        // A field holding the terminator or a line break has to be quoted, any other one may be left as it is
        if (field.indexOf(',') >= 0 || field.indexOf('\n') >= 0 || random.nextBoolean())
          csv.append('"').append(field.replace("\"", "\"\"")).append('"');
        else
          csv.append(field);
      }
      csv.append('\n');
      expected.add(fields);
    }

    final String url = write("roundtrip.csv", csv.toString());

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).isEqualTo(expected);
  }

  @Test
  void aRecordSpanningManyLinesIsReadInTimeProportionalToItsSize() throws IOException {
    final StringBuilder csv = new StringBuilder("first,\"text\n");
    for (int i = 0; i < 60_000; i++)
      csv.append("abcdefgh\n");
    csv.append("end\"\n");
    final String url = write("manylines.csv", csv.toString());

    final StallAwareStopwatch watch = StallAwareStopwatch.start();
    final List<Object> rows = read("LOAD CSV FROM '" + url + "' AS row RETURN size(row[1]) AS row");
    watch.assertStayedUnder(5_000, "the time to read a record spanning lines grows with its size, not with its square");

    assertThat(rows).containsExactly((long) ("text".length() + 60_000 * "\nabcdefgh".length() + "\nend".length()));
  }

  @Test
  void aRecordSpanningLinesIsBoundedByTheConfiguredLength() throws IOException {
    final String fits = write("fits.csv", "\"1234\n6789\",x\n");
    final String tooLong = write("toolong.csv", "a,b\n\"1234\n6789\n1234\",x\n");

    final String key = GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey();
    // The record of the first source is exactly 13 characters long, line break included
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 13);

    assertThat(read("LOAD CSV FROM '" + fits + "' AS row RETURN row")).containsExactly(List.of("1234\n6789", "x"));

    assertThatThrownBy(() -> read("LOAD CSV FROM '" + tooLong + "' AS row RETURN row"))//
        .isInstanceOf(ExternalResourceException.class)//
        .hasMessageContaining("record 2")//
        .hasMessageContaining(tooLong)//
        .hasMessageContaining(key);

    assertThatThrownBy(() -> read("LOAD CSV WITH HEADERS FROM '" + tooLong + "' AS row RETURN row"))//
        .isInstanceOf(ExternalResourceException.class)//
        .hasMessageContaining(key);

    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 0);

    assertThat(read("LOAD CSV FROM '" + tooLong + "' AS row RETURN row")).containsExactly(//
        List.of("a", "b"), //
        List.of("1234\n6789\n1234", "x"));
  }

  @Test
  void aRecordOnOneLineIsBoundedByTheConfiguredLength() throws IOException {
    final String fits = write("oneline-fits.csv", "123456,8\r\n123456,8\r123456,8\n123456,8");
    final String tooLong = write("oneline-toolong.csv", "a,b\n123456,89\n");

    final String key = GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey();
    // The line terminator, in any of its spellings, is not part of the record
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 8);

    assertThat(read("LOAD CSV FROM '" + fits + "' AS row RETURN row")).hasSize(4).containsOnly(List.of("123456", "8"));

    assertThatThrownBy(() -> read("LOAD CSV FROM '" + tooLong + "' AS row RETURN row"))//
        .isInstanceOf(ExternalResourceException.class)//
        .hasMessageContaining("record 2")//
        .hasMessageContaining(tooLong)//
        .hasMessageContaining(key);

    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 0);

    assertThat(read("LOAD CSV FROM '" + tooLong + "' AS row RETURN row")).containsExactly(//
        List.of("a", "b"), //
        List.of("123456", "89"));
  }

  @Test
  void theHeaderLineIsBoundedByTheConfiguredLength() throws IOException {
    final String url = write("long-header.csv", "first,second\n1,2\n");

    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 8);

    assertThatThrownBy(() -> read("LOAD CSV WITH HEADERS FROM '" + url + "' AS row RETURN row"))//
        .isInstanceOf(ExternalResourceException.class)//
        .hasMessageContaining("record 1")//
        .hasMessageContaining(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey());
  }

  @Test
  void theConfiguredLengthAppliesToTheDecompressedText() throws IOException {
    final Path file = dataDir.resolve("oneline.csv.gz");
    try (final OutputStream os = new GZIPOutputStream(Files.newOutputStream(file))) {
      os.write("a".repeat(100_000).getBytes(StandardCharsets.UTF_8));
    }
    final String url = file.toAbsolutePath().toUri().toString();

    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 50_000);

    assertThatThrownBy(() -> read("LOAD CSV FROM '" + url + "' AS row RETURN count(row) AS row"))//
        .isInstanceOf(ExternalResourceException.class)//
        .hasMessageContaining(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey());
  }

  @Test
  void aLineStillBeingSentIsRefusedAsSoonAsItPassesTheLength() throws IOException {
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES, "");
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH, 100);

    final AtomicBoolean stop = new AtomicBoolean();
    // No line terminator: the line lasts as long as the source
    final HttpServer server = startTricklingSource("a", "abcdefghi", stop);
    try {
      final StallAwareStopwatch watch = StallAwareStopwatch.start();
      assertThatThrownBy(() -> read("LOAD CSV FROM '" + urlOf(server) + "' AS row RETURN row"))//
          .isInstanceOf(ExternalResourceException.class)//
          .hasMessageContaining(GlobalConfiguration.OPENCYPHER_LOAD_CSV_MAX_RECORD_LENGTH.getKey());
      watch.assertGaveUpWithin(TRIPWIRE_MS, "a read that stops at the record length from one that waits for the end of the line");
    } finally {
      stop.set(true);
      server.stop(0);
    }
  }

  @Test
  void linesLongerThanTheReadBufferAreSplitAtEveryKindOfTerminator() throws IOException {
    final Random random = new Random(7);
    final String[] terminators = { "\n", "\r\n", "\r" };
    final StringBuilder csv = new StringBuilder("\uFEFF");
    final List<List<String>> expected = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      final String value = String.valueOf((char) ('a' + i % 26)).repeat(1 + random.nextInt(i % 50 == 0 ? 40_000 : 200));
      expected.add(List.of(value));
      csv.append(value).append(terminators[random.nextInt(terminators.length)]);
    }
    final String url = write("terminators.csv", csv.toString());

    assertThat(read("LOAD CSV FROM '" + url + "' AS row RETURN row")).isEqualTo(expected);
  }

  @Test
  void theCommandTimeoutEndsTheReadOfARecordSpanningLines() throws IOException {
    assertEndsWithTheCommandTimeout("LOAD CSV FROM '%s' AS row RETURN row", "\"text\n", "more\n");
  }

  @Test
  void theCommandTimeoutEndsTheReadOfAHeaderSpanningLines() throws IOException {
    assertEndsWithTheCommandTimeout("LOAD CSV WITH HEADERS FROM '%s' AS row RETURN row", "\"text\n", "more\n");
  }

  @Test
  void theCommandTimeoutEndsTheReadOfASourceOfManyRecords() throws IOException {
    assertEndsWithTheCommandTimeout("LOAD CSV FROM '%s' AS row RETURN count(row) AS row", "first\n", "more\n");
  }

  @Test
  void aTerminatedStatementStopsReadingARecordSpanningLines() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES, "");

    final AtomicBoolean stop = new AtomicBoolean();
    final HttpServer server = startTricklingSource("\"text\n", "more\n", stop);
    final RunningQueryRegistry registry = new RunningQueryRegistry();
    try (final RunningQuery statement = registry.register(database.getName(), "admin", "test", null, null,
        RunningQuery.Client.NONE)) {
      final Thread terminator = new Thread(() -> {
        try {
          Thread.sleep(500);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
        statement.terminate("root");
      }, "load-csv-test-terminator");
      terminator.setDaemon(true);
      terminator.start();

      try {
        final StallAwareStopwatch watch = StallAwareStopwatch.start();
        assertThatThrownBy(() -> read("LOAD CSV FROM '" + urlOf(server) + "' AS row RETURN row"))//
            .isInstanceOf(QueryTerminatedException.class);
        watch.assertGaveUpWithin(TRIPWIRE_MS, "a read that stops with its terminated statement from one that lasts as long as its source");
      } finally {
        terminator.join();
      }
    } finally {
      stop.set(true);
      server.stop(0);
    }
  }

  private void assertEndsWithTheCommandTimeout(final String query, final String opening, final String line) throws IOException {
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LOAD_CSV_BLOCKED_IP_RANGES, "");
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 500L);

    final AtomicBoolean stop = new AtomicBoolean();
    final HttpServer server = startTricklingSource(opening, line, stop);
    try {
      final StallAwareStopwatch watch = StallAwareStopwatch.start();
      assertThatThrownBy(() -> read(query.formatted(urlOf(server))))//
          .isInstanceOf(TimeoutException.class)//
          .hasStackTraceContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey());
      watch.assertGaveUpWithin(TRIPWIRE_MS, "a read that stops at the command deadline from one that lasts as long as its source");
    } finally {
      stop.set(true);
      server.stop(0);
    }
  }

  /** The {@code row} column of every result of {@code query}. */
  private List<Object> read(final String query) {
    final List<Object> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result result = rs.next();
        rows.add(result.getProperty("row"));
      }
    }
    return rows;
  }

  private String write(final String fileName, final String content) throws IOException {
    final Path file = dataDir.resolve(fileName);
    Files.writeString(file, content);
    return file.toAbsolutePath().toUri().toString();
  }

  private static String urlOf(final HttpServer server) {
    return "http://127.0.0.1:" + server.getAddress().getPort() + "/data.csv";
  }

  /**
   * A local HTTP source that sends {@code opening} and then one short line every few milliseconds, until the reader goes away,
   * the test is over or {@link #SOURCE_LIFE_MS} has passed.
   */
  private static HttpServer startTricklingSource(final String opening, final String line, final AtomicBoolean stop)
      throws IOException {
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      exchange.sendResponseHeaders(200, 0);
      try (final OutputStream os = exchange.getResponseBody()) {
        os.write(opening.getBytes(StandardCharsets.UTF_8));
        final long begin = System.nanoTime();
        while (!stop.get() && System.nanoTime() - begin < TimeUnit.MILLISECONDS.toNanos(SOURCE_LIFE_MS)) {
          os.write(line.getBytes(StandardCharsets.UTF_8));
          os.flush();
          Thread.sleep(5);
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (final IOException ignored) {
        // The reader went away
      }
    });
    server.start();
    return server;
  }
}
