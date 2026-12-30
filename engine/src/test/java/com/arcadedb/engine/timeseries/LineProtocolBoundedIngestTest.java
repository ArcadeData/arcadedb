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
package com.arcadedb.engine.timeseries;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.timeseries.LineProtocolParser.MalformedLines;
import com.arcadedb.engine.timeseries.LineProtocolParser.Precision;
import com.arcadedb.engine.timeseries.LineProtocolParser.Sample;
import com.arcadedb.engine.timeseries.TimeSeriesGateway.LineProtocolWriteResult;
import com.arcadedb.engine.timeseries.TimeSeriesGateway.WriteReport;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A line protocol body is read, checked and appended in bounded pieces: the samples of a body are handed over one at a time and
 * kept only until the next append, the per-type permission is applied before the first line is parsed or stored, and a long run of
 * lines the parser cannot read costs a count, the first line numbers and a few log lines, not one list entry and one log line each.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LineProtocolBoundedIngestTest {

  /** A logger that counts what the line protocol parser logs and forwards everything to the one it replaced. */
  private static final class ParserLogCounter implements Logger {
    private final Logger        previous = LogManager.instance().getLogger();
    private final AtomicInteger parserWarnings = new AtomicInteger();

    ParserLogCounter install() {
      LogManager.instance().setLogger(this);
      return this;
    }

    void restore() {
      LogManager.instance().setLogger(previous);
    }

    int parserWarnings() {
      return parserWarnings.get();
    }

    private void count(final Object requester, final Level level) {
      if (requester == LineProtocolParser.class && level == Level.WARNING)
        parserWarnings.incrementAndGet();
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
        final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
        final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      count(requester, level);
      previous.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      count(requester, level);
      previous.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      previous.flush();
    }
  }

  private static String lines(final String measurement, final int from, final int to) {
    final StringBuilder body = new StringBuilder();
    for (int i = from; i < to; i++)
      body.append(measurement).append(",host=h").append(i % 5).append(" usage=").append(i).append(' ').append(1_000 + i).append('\n');
    return body.toString();
  }

  /** The samples and the unreadable lines of a body, read one at a time. */
  @Nested
  class StreamedParse {

    @Test
    void theParserKeepsNoSampleOnceItHasHandedItOver() throws Exception {
      final String body = lines("m", 0, 20_000);
      final WeakReference<?>[] first = new WeakReference<?>[1];
      final int[] handedOver = { 0 };

      LineProtocolParser.forEachSample(body, Precision.MILLISECONDS, sample -> {
        if (handedOver[0] == 0)
          first[0] = new WeakReference<>(sample);
        if (++handedOver[0] == 15_000) {
          for (int attempt = 0; attempt < 10 && first[0].get() != null; attempt++) {
            System.gc();
            try {
              Thread.sleep(10);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          assertThat(first[0].get()).as("the first sample is unreachable long before the body is read to its end").isNull();
        }
      });

      assertThat(handedOver[0]).isEqualTo(20_000);
    }

    @Test
    void everyReadableLineIsHandedOverInOrderAndTheOthersAreCounted() {
      final String body = """
          m,t=a f=1 1
          # a comment

          garbage
          m,t=b f=2 2\r
          m,t=c f=3 3\r\n\r
          m,t=d f= 4
          m,t=e f=5 5""";
      final List<Sample> samples = new ArrayList<>();

      final MalformedLines malformed = LineProtocolParser.forEachSample(body, Precision.MILLISECONDS, samples::add);

      assertThat(samples).extracting(s -> s.getTags().get("t")).containsExactly("a", "b", "c", "e");
      assertThat(malformed.count()).isEqualTo(2);
      assertThat(malformed.firstLineNumbers()).containsExactly(4, 8);
    }

    @Test
    void aBodyWithNoUnreadableLineReportsNone() {
      final MalformedLines malformed = LineProtocolParser.forEachSample(lines("m", 0, 10), Precision.MILLISECONDS, sample -> {
      });

      assertThat(malformed.count()).isZero();
      assertThat(malformed.firstLineNumbers()).isEmpty();
    }

    @Test
    void onlyTheFirstLineNumbersAreKeptWhileEveryUnreadableLineIsCounted() {
      final StringBuilder body = new StringBuilder("m f=1 1\n");
      for (int i = 0; i < 1_000; i++)
        body.append("garbage\n");

      final MalformedLines malformed = LineProtocolParser.forEachSample(body.toString(), Precision.MILLISECONDS, sample -> {
      });

      assertThat(malformed.count()).isEqualTo(1_000);
      assertThat(malformed.firstLineNumbers()).hasSize(LineProtocolParser.MAX_REPORTED_MALFORMED_LINES);
      assertThat(malformed.firstLineNumbers()[0]).isEqualTo(2);
      assertThat(malformed.firstLineNumbers()[LineProtocolParser.MAX_REPORTED_MALFORMED_LINES - 1])
          .isEqualTo(LineProtocolParser.MAX_REPORTED_MALFORMED_LINES + 1);
    }

    @Test
    void aLongRunOfUnreadableLinesLogsABoundedNumberOfLines() {
      final StringBuilder body = new StringBuilder();
      for (int i = 0; i < 5_000; i++)
        body.append("garbage").append(i).append('\n');

      final ParserLogCounter logs = new ParserLogCounter().install();
      final List<Integer> malformedLines = new ArrayList<>();
      try {
        LineProtocolParser.parse(body.toString(), Precision.MILLISECONDS, malformedLines);
      } finally {
        logs.restore();
      }

      assertThat(malformedLines).as("the list a caller passes in still receives every line number").hasSize(5_000);
      assertThat(logs.parserWarnings()).as("one log line per unreadable line would be 5000").isLessThanOrEqualTo(20);
    }

    /** The line numbers are the position of the line in the text cut at \n, \r\n and \r, whatever the mix of line ends. */
    @Test
    void lineNumbersAgreeWithTheTextCutAtEveryLineEnd() {
      final String[] pool = { "m,t=a f=1 1", "garbage", "", "   ", "# comment", "m f=\"x\" 2", "m,t= f=1", "  m f=3 3  " };
      final String[] ends = { "\n", "\r\n", "\r" };
      final Pattern lineEnd = Pattern.compile("\r\n|\r|\n");
      final Random random = new Random(42);

      for (int round = 0; round < 300; round++) {
        final StringBuilder text = new StringBuilder();
        final int count = 1 + random.nextInt(30);
        for (int i = 0; i < count; i++) {
          text.append(pool[random.nextInt(pool.length)]);
          if (i < count - 1 || random.nextBoolean())
            text.append(ends[random.nextInt(ends.length)]);
        }

        final List<Integer> expected = new ArrayList<>();
        final String[] cut = lineEnd.split(text);
        int readable = 0;
        for (int i = 0; i < cut.length; i++) {
          final String line = cut[i].strip();
          if (line.isEmpty() || line.startsWith("#"))
            continue;
          if (line.equals("garbage") || line.equals("m,t= f=1"))
            expected.add(i + 1);
          else
            readable++;
        }

        final AtomicInteger handedOver = new AtomicInteger();
        final MalformedLines malformed = LineProtocolParser.forEachSample(text.toString(), Precision.MILLISECONDS,
            sample -> handedOver.incrementAndGet());

        assertThat(handedOver.get()).as("readable lines of %s", text).isEqualTo(readable);
        assertThat(malformed.count()).as("unreadable lines of %s", text).isEqualTo(expected.size());
        assertThat(malformed.firstLineNumbers()).as("their numbers in %s", text).containsExactly(
            expected.subList(0, Math.min(expected.size(), LineProtocolParser.MAX_REPORTED_MALFORMED_LINES)).stream()
                .mapToInt(Integer::intValue).toArray());
      }
    }
  }

  /** The names a body carries, read without building a sample. */
  @Nested
  class MeasurementScan {

    @Test
    void theNamesAreTheOnesTheParserReadsIncludingEscapes() {
      final String body = String.join("\n", "cpu,host=a usage=1 1", "# comment", "", "my\\ metric,t=1 f=1 2", "a\\,b,t=1 f=1 3",
          "  padded f=1  ", "plain f=1", "back\\\\slash f=1 4", "lone\\slash f=1 5");

      final List<String> names = new ArrayList<>();
      LineProtocolParser.forEachMeasurement(body, names::add);

      final List<String> parsed = new ArrayList<>();
      LineProtocolParser.forEachSample(body, Precision.MILLISECONDS, sample -> parsed.add(sample.getMeasurement()));

      assertThat(names).containsExactly("cpu", "my metric", "a,b", "padded", "plain", "back\\slash", "lone\\slash");
      assertThat(names).isEqualTo(parsed);
    }

    @Test
    void aLineTheParserWillNotReadStillNamesItsMeasurement() {
      final List<String> names = new ArrayList<>();
      LineProtocolParser.forEachMeasurement("garbage\nm f=1 1\n", names::add);

      assertThat(names).containsExactly("garbage", "m");
    }

    @Test
    void aTrailingBackslashStaysPartOfTheName() {
      final List<String> names = new ArrayList<>();
      LineProtocolParser.forEachMeasurement("abc\\", names::add);

      assertThat(names).containsExactly("abc\\");
    }
  }

  /** The body appended through the gateway, in pieces. */
  @Nested
  class ChunkedWrite extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE TIMESERIES TYPE cpu TIMESTAMP ts TAGS (host STRING) FIELDS (usage DOUBLE)");
      database.command("sql", "CREATE TIMESERIES TYPE mem TIMESTAMP ts TAGS (host STRING) FIELDS (used DOUBLE)");
      database.getSchema().createDocumentType("plain");
    }

    private long count(final String type) {
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    /** The same lines every time, at the timestamps starting at {@code firstTimestamp}. */
    private String mixedBody(final long firstTimestamp) {
      final StringBuilder body = new StringBuilder();
      for (int i = 0; i < 500; i++) {
        body.append("cpu,host=h").append(i % 7).append(" usage=").append(i).append(' ').append(firstTimestamp + i).append('\n');
        if (i % 3 == 0)
          body.append("mem,host=h").append(i % 5).append(" used=").append(i).append(' ').append(firstTimestamp + 10_000 + i).append('\n');
        if (i % 11 == 0)
          body.append("nosuchtype,host=h f=1 ").append(i).append('\n');
        if (i % 13 == 0)
          body.append("plain,host=h f=1 ").append(i).append('\n');
        if (i % 17 == 0)
          body.append("cpu,rack=r usage=1 ").append(i).append('\n');
        if (i % 19 == 0)
          body.append("garbage").append(i).append('\n');
      }
      return body.toString();
    }

    @Test
    void aBodyAppendedInSmallPiecesStoresWhatTheSingleAppendStores() throws Exception {
      final LineProtocolWriteResult whole = TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, mixedBody(0),
          Precision.MILLISECONDS, Integer.MAX_VALUE);
      final long cpuAfterWhole = count("cpu");
      final long memAfterWhole = count("mem");

      final LineProtocolWriteResult pieces = TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, mixedBody(1_000_000),
          Precision.MILLISECONDS, 7);

      assertThat(pieces.report()).isEqualTo(whole.report());
      assertThat(pieces.malformed().count()).isEqualTo(whole.malformed().count());
      assertThat(pieces.malformed().firstLineNumbers()).isEqualTo(whole.malformed().firstLineNumbers());
      assertThat(whole.report().written()).isEqualTo(cpuAfterWhole + memAfterWhole);
      assertThat(count("cpu")).isEqualTo(2 * cpuAfterWhole);
      assertThat(count("mem")).isEqualTo(2 * memAfterWhole);

      final WriteReport report = pieces.report();
      assertThat(report.unknownTypes()).containsExactly("nosuchtype");
      assertThat(report.nonTimeSeriesTypes()).containsExactly("plain");
      assertThat(report.undeclaredKeys()).containsExactly("cpu.rack (tag)");
      assertThat(report.written()).isEqualTo(500 + 167);
      assertThat(report.dropped()).isEqualTo(46 + 39 + 30);
      assertThat(pieces.malformed().count()).isEqualTo(27);
    }

    @Test
    void theDefaultPieceSizeStoresABodyOfSeveralPieces() throws Exception {
      final int lines = TimeSeriesGateway.MAX_BUFFERED_SAMPLES * 2 + 123;
      assertThat(lines).isGreaterThan(TimeSeriesGateway.MAX_BUFFERED_SAMPLES);
      final LineProtocolWriteResult result = TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, lines("cpu", 0, lines),
          Precision.MILLISECONDS);

      assertThat(result.report().written()).isEqualTo(lines);
      assertThat(result.report().isComplete()).isTrue();
      assertThat(result.malformed().count()).isZero();
      assertThat(count("cpu")).isEqualTo(lines);
    }

    @Test
    void aBodyOfUnknownNamesStoresNothingAndReportsABoundedNumberOfNames() throws Exception {
      final StringBuilder body = new StringBuilder();
      final int lines = 20_000;
      for (int i = 0; i < lines; i++)
        body.append("name").append(i).append(" f=1 ").append(i).append('\n');

      final LineProtocolWriteResult result = TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, body.toString(),
          Precision.MILLISECONDS, 100);

      assertThat(result.report().written()).isZero();
      assertThat(result.report().dropped()).isEqualTo(lines);
      assertThat(result.report().unknownTypes()).hasSize(TimeSeriesGateway.MAX_REPORTED_TYPES);
    }

    @Test
    void aBodyWithNothingToStoreAnswersAnEmptyReport() throws Exception {
      final LineProtocolWriteResult result = TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, "# only a comment\n\n",
          Precision.MILLISECONDS);

      assertThat(result.report().written()).isZero();
      assertThat(result.report().dropped()).isZero();
      assertThat(result.malformed().count()).isZero();
    }
  }

  /** The per-type permission, applied to the names of the whole body before anything is parsed or stored. */
  @Nested
  class PermissionsOnTheWrite {
    private static final String PATH = "target/databases/LineProtocolBoundedIngestPermissions";

    private DatabaseFactory factory;
    private Database        database;

    @BeforeEach
    void setUp() {
      factory = new DatabaseFactory(PATH).setSecurity(db -> {
      });
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.command("sql", "CREATE TIMESERIES TYPE allowed TIMESTAMP ts TAGS (host STRING) FIELDS (usage DOUBLE)");
      database.command("sql", "CREATE TIMESERIES TYPE denied TIMESTAMP ts TAGS (host STRING) FIELDS (usage DOUBLE)");
    }

    @AfterEach
    void tearDown() {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
      factory.close();
    }

    private long count(final String type) {
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type)) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    /** Binds a user that may do everything, but create a record of {@code denied} once {@code refuse} says so. */
    private void bindUser(final BooleanSupplier refuse) {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
        @Override
        public String getName() {
          return "ingest";
        }

        @Override
        public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
          return true;
        }

        @Override
        public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
          return true;
        }

        @Override
        public boolean requestAccessOnType(final String typeName, final ACCESS access) {
          return !("denied".equals(typeName) && access == ACCESS.CREATE_RECORD && refuse.getAsBoolean());
        }

        @Override
        public long getResultSetLimit() {
          return -1L;
        }

        @Override
        public long getReadTimeout() {
          return -1L;
        }
      });
    }

    @Test
    void aRefusedMeasurementIsAnsweredBeforeAnyLineIsParsedOrStored() {
      bindUser(() -> true);

      final StringBuilder body = new StringBuilder(lines("allowed", 0, 20));
      body.append("denied,host=h usage=1 1\n");
      for (int i = 0; i < 3_000; i++)
        body.append("garbage").append(i).append('\n');

      final ParserLogCounter logs = new ParserLogCounter().install();
      try {
        assertThatThrownBy(() -> TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, body.toString(), Precision.MILLISECONDS, 7))
            .isInstanceOf(SecurityException.class);
      } finally {
        logs.restore();
      }

      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      assertThat(count("allowed")).as("nothing of the body is stored").isZero();
      assertThat(logs.parserWarnings()).as("no line of the body was parsed").isZero();
    }

    @Test
    void aMeasurementThatIsNotATimeSeriesTypeNeedsNoPermission() throws Exception {
      bindUser(() -> true);

      final LineProtocolWriteResult result = TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database,
          "nosuchtype f=1 1\nallowed,host=h usage=2 2\n", Precision.MILLISECONDS);

      assertThat(result.report().written()).isEqualTo(1);
      assertThat(result.report().unknownTypes()).containsExactly("nosuchtype");
    }

    /**
     * The first piece is stored while the body is still being read: a measurement whose permission turns out to be refused only
     * when its first line is met, after the first piece was appended, stops the write with that piece already stored. The user
     * refuses {@code denied} once {@code allowed} holds a piece of samples, which is never the case when the names are asked, up
     * front, before anything is stored.
     */
    @Test
    void theBodyIsAppendedInPiecesWhileItIsStillBeingRead() {
      bindUser(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM allowed")) {
          return rs.next().<Number>getProperty("c").longValue() >= 7;
        }
      });

      final String body = lines("allowed", 0, 10) + "denied,host=h usage=1 1\n" + lines("allowed", 10, 20);

      assertThatThrownBy(() -> TimeSeriesGateway.writeLineProtocol((DatabaseInternal) database, body, Precision.MILLISECONDS, 7))
          .isInstanceOf(SecurityException.class);

      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      assertThat(count("allowed")).as("the first piece, and only it, is stored").isEqualTo(7);
    }
  }
}
