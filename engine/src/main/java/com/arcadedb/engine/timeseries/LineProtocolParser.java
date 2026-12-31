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

import com.arcadedb.log.LogManager;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.logging.Level;

/**
 * Parser for InfluxDB Line Protocol.
 * Format: {@code <measurement>[,<tag_key>=<tag_value>...] <field_key>=<field_value>[,<field_key>=<field_value>...] [<timestamp>]}
 * <p>
 * Type suffixes: no suffix = double, {@code i} = long, quoted = string, true/false = boolean.
 * <p>
 * A body is read one line at a time, never cut into all its lines first. {@link #forEachSample} hands each sample over as it is
 * parsed and keeps nothing of it, which is what a caller reading a request body uses: the whole body as a list of samples costs
 * far more heap than the text itself. {@link #parse} answers that list, for callers that hold a small text.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LineProtocolParser {

  /** How many line numbers of the lines a parse could not read are kept in {@link MalformedLines}; the rest are only counted. */
  public static final int MAX_REPORTED_MALFORMED_LINES = 100;

  /** How many lines a parse could not read are logged one by one; the rest of them are summarized in one log line. */
  static final int MAX_LOGGED_MALFORMED_LINES = 10;

  private static final MalformedLines NO_MALFORMED_LINES = new MalformedLines(0, new int[0]);

  public enum Precision {
    NANOSECONDS(1_000_000L, 1L),
    MICROSECONDS(1_000L, 1L),
    MILLISECONDS(1L, 1L),
    SECONDS(1L, 1_000L);

    private final long divisor;
    private final long multiplier;

    Precision(final long divisor, final long multiplier) {
      this.divisor = divisor;
      this.multiplier = multiplier;
    }

    public long toMillis(final long value) {
      // Narrow first (sub-millisecond units divide down), then multiply with an exact check so a very
      // large seconds-precision timestamp throws instead of silently wrapping to a negative ms epoch.
      // floorDiv, not '/': an instant before 1970 with a sub-millisecond part belongs to the millisecond that
      // contains it, and truncation toward zero moved it forward - -1 ns into 0 ms, the next bucket (issue #11985).
      return Math.multiplyExact(Math.floorDiv(value, divisor), multiplier);
    }

    /**
     * @throws IllegalArgumentException for a precision that is none of ns, us (u), ms and s in any case. Read as nanoseconds, as it
     *                                  used to be after a WARNING, it stored a timestamp in seconds as one in 1970 behind a 204
     *                                  (issue #11875). An absent or empty precision is nanoseconds, as InfluxDB reads it
     */
    public static Precision fromString(final String s) {
      if (s == null || s.isEmpty())
        return NANOSECONDS;
      return switch (s.toLowerCase(Locale.ROOT)) {
        case "ns" -> NANOSECONDS;
        case "us", "u" -> MICROSECONDS;
        case "ms" -> MILLISECONDS;
        case "s" -> SECONDS;
        default -> throw new IllegalArgumentException("Unsupported precision '" + s + "': use ns, us (or u), ms or s");
      };
    }
  }

  public static class Sample {
    private final String              measurement;
    private final Map<String, String> tags;
    private final Map<String, Object> fields;
    private final long                timestampMs;

    public Sample(final String measurement, final Map<String, String> tags, final Map<String, Object> fields,
        final long timestampMs) {
      this.measurement = measurement;
      this.tags = tags;
      this.fields = fields;
      this.timestampMs = timestampMs;
    }

    public String getMeasurement() {
      return measurement;
    }

    public Map<String, String> getTags() {
      return tags;
    }

    public Map<String, Object> getFields() {
      return fields;
    }

    public long getTimestampMs() {
      return timestampMs;
    }
  }

  private record ParsedString(String value, int length) {}

  private record ParsedValue(Object value, int length) {}

  /**
   * The lines of a body a parse could not read.
   *
   * @param count            how many lines
   * @param firstLineNumbers the 1-based numbers of the first {@link #MAX_REPORTED_MALFORMED_LINES} of them, in text order: the
   *                         numbers locate the problem and the count is the whole of it, so a body made of unreadable lines costs
   *                         one array of bounded size
   */
  public record MalformedLines(int count, int[] firstLineNumbers) {
  }

  /** Receives the samples of a text, one at a time, as they are parsed. */
  @FunctionalInterface
  public interface SampleConsumer<E extends Exception> {
    void accept(Sample sample) throws E;
  }

  /** Receives the measurement name of each line of a text, one at a time. */
  @FunctionalInterface
  public interface MeasurementConsumer<E extends Exception> {
    void accept(String measurement) throws E;
  }

  /** Receives the lines of a text that are neither blank nor comments, as the part {@code [from, to)} of the text without its padding. */
  @FunctionalInterface
  private interface LineVisitor<E extends Exception> {
    void line(int lineNumber, int from, int to) throws E;
  }

  /**
   * Parses one or more lines of InfluxDB Line Protocol. A malformed line is skipped and logged.
   * <p>
   * The whole text becomes one list: for a text of any size a caller does not control, use {@link #forEachSample}.
   */
  public static List<Sample> parse(final String text, final Precision precision) {
    return parse(text, precision, null);
  }

  /**
   * Parses one or more lines of InfluxDB Line Protocol. A malformed line is skipped, logged and, when
   * {@code malformedLines} is not null, its 1-based line number in {@code text} is appended to it, so a caller can
   * report the lines it did not ingest instead of answering the request as a complete success (issue #8302).
   * <p>
   * The whole text becomes one list: for a text of any size a caller does not control, use {@link #forEachSample}.
   */
  public static List<Sample> parse(final String text, final Precision precision, final List<Integer> malformedLines) {
    final List<Sample> samples = new ArrayList<>();
    if (text == null || text.isEmpty())
      return samples;

    final SampleLines<RuntimeException> lines = new SampleLines<>(text, precision, samples::add, malformedLines);
    forEachLine(text, lines);
    lines.logSummary();
    return samples;
  }

  /**
   * Parses one or more lines of InfluxDB Line Protocol and hands each sample to {@code consumer} as soon as its line is read, so
   * the parser holds one line and one sample at a time whatever the size of the text. A malformed line is skipped and counted in
   * the result, and logged: the first {@link #MAX_LOGGED_MALFORMED_LINES} one by one, the rest in one line.
   *
   * @throws E what {@code consumer} throws, which stops the parse
   */
  public static <E extends Exception> MalformedLines forEachSample(final String text, final Precision precision,
      final SampleConsumer<E> consumer) throws E {
    if (text == null || text.isEmpty())
      return NO_MALFORMED_LINES;

    final SampleLines<E> lines = new SampleLines<>(text, precision, consumer, null);
    forEachLine(text, lines);
    lines.logSummary();
    return lines.malformedLines();
  }

  /**
   * Hands {@code consumer} the measurement name of every line of {@code text} that is neither blank nor a comment, decoded as
   * {@link #parseLine} decodes it, without reading the rest of the line: no tag, field or timestamp is parsed and no sample is
   * built. A line {@link #parse} would skip as malformed is named too when it has a name, so a caller uses this for what a text
   * will ask for and not for what it will store. A name that repeats is handed over every time it repeats.
   *
   * @throws E what {@code consumer} throws, which stops the scan
   */
  public static <E extends Exception> void forEachMeasurement(final String text, final MeasurementConsumer<E> consumer) throws E {
    if (text == null || text.isEmpty())
      return;

    forEachLine(text, (lineNumber, from, to) -> {
      final int nameEnd = measurementEnd(text, from, to);
      if (nameEnd > from)
        consumer.accept(unescape(text, from, nameEnd));
    });
  }

  /**
   * Cuts {@code text} into lines one at a time, without keeping any of them, and visits the ones that carry something.
   * <p>
   * Only \n, \r\n and \r end a line, as in InfluxDB: Java's \R also matches U+000B, U+000C, U+0085, U+2028 and U+2029, which are
   * ordinary characters of a tag value or a quoted string and must not cut the line in two (issue #12672). Splitting the text with
   * a regular expression gave the same lines and numbers, and held all of them at once.
   * <p>
   * The padding of a line is the spaces and tabs around it. {@code String.trim()} is not used on purpose: it removes every
   * character up to U+0020, so a measurement starting with U+000B, U+000C or any other control character lost it and the sample
   * was stored under the name of another series (issue #12672).
   */
  private static <E extends Exception> void forEachLine(final String text, final LineVisitor<E> visitor) throws E {
    final int length = text.length();
    // The next line ends are looked for with the intrinsic indexOf, and again only once the scan has passed them: an absent kind is
    // searched for once, not once per line
    int nextLf = text.indexOf('\n');
    int nextCr = text.indexOf('\r');
    int lineNumber = 0;
    int start = 0;
    while (start < length) {
      lineNumber++;
      if (nextLf != -1 && nextLf < start)
        nextLf = text.indexOf('\n', start);
      if (nextCr != -1 && nextCr < start)
        nextCr = text.indexOf('\r', start);

      final int end;
      final int next;
      if (nextCr != -1 && (nextLf == -1 || nextCr < nextLf)) {
        end = nextCr;
        // \r\n is one line end
        next = nextCr + 1 == nextLf ? nextLf + 1 : nextCr + 1;
      } else if (nextLf != -1) {
        end = nextLf;
        next = nextLf + 1;
      } else {
        end = length;
        next = length;
      }

      int from = start;
      int to = end;
      while (from < to && isPadding(text.charAt(from)))
        from++;
      while (to > from && isPadding(text.charAt(to - 1)))
        to--;
      if (from < to && text.charAt(from) != '#')
        visitor.line(lineNumber, from, to);

      start = next;
    }
  }

  /** The lines of a text parsed into samples handed to a consumer, and the ones that could not be read. */
  private static final class SampleLines<E extends Exception> implements LineVisitor<E> {
    private final String            text;
    private final Precision         precision;
    private final SampleConsumer<E> consumer;
    private final List<Integer>     allMalformedLines;
    private       int[]             firstMalformedLines;
    private       int               malformedCount;

    private SampleLines(final String text, final Precision precision, final SampleConsumer<E> consumer,
        final List<Integer> allMalformedLines) {
      this.text = text;
      this.precision = precision;
      this.consumer = consumer;
      this.allMalformedLines = allMalformedLines;
    }

    @Override
    public void line(final int lineNumber, final int from, final int to) throws E {
      final String line = text.substring(from, to);
      final Sample sample = parseLine(line, precision);
      if (sample != null) {
        consumer.accept(sample);
        return;
      }

      if (malformedCount < MAX_REPORTED_MALFORMED_LINES) {
        if (firstMalformedLines == null)
          firstMalformedLines = new int[MAX_REPORTED_MALFORMED_LINES];
        firstMalformedLines[malformedCount] = lineNumber;
      }
      malformedCount++;
      if (allMalformedLines != null)
        allMalformedLines.add(lineNumber);

      if (malformedCount <= MAX_LOGGED_MALFORMED_LINES)
        LogManager.instance().log(LineProtocolParser.class, Level.WARNING,
            "Skipping malformed line protocol line: '%s'", null,
            sanitizeForLog(line.length() > 120 ? line.substring(0, 120) + "..." : line));
    }

    private void logSummary() {
      if (malformedCount > MAX_LOGGED_MALFORMED_LINES)
        LogManager.instance().log(LineProtocolParser.class, Level.WARNING,
            "Skipped %d malformed line protocol lines in all, only the first %d are logged one by one", null, malformedCount,
            MAX_LOGGED_MALFORMED_LINES);
    }

    private MalformedLines malformedLines() {
      return malformedCount == 0 ? NO_MALFORMED_LINES :
          new MalformedLines(malformedCount, Arrays.copyOf(firstMalformedLines, Math.min(malformedCount, MAX_REPORTED_MALFORMED_LINES)));
    }
  }

  private static boolean isPadding(final char c) {
    return c == ' ' || c == '\t';
  }

  /**
   * The end of the measurement name that starts at {@code from} in {@code text}: the first ',' or ' ' that is not escaped, or
   * {@code limit}. The character after a backslash is skipped whatever it is: one that is not escaped does not end a name either.
   */
  private static int measurementEnd(final String text, final int from, final int limit) {
    int pos = from;
    while (pos < limit) {
      final char c = text.charAt(pos);
      if (c == '\\' && pos + 1 < limit) {
        pos += 2;
        continue;
      }
      if (c == ',' || c == ' ')
        break;
      pos++;
    }
    return pos;
  }

  /**
   * Whether a backslash before {@code c} escapes it in a measurement, a key or a tag value. Before any other character it is an
   * ordinary one, as in InfluxDB. A backslash that escapes a backslash is ArcadeDB's own: InfluxDB 1.x keeps both, and so cannot
   * carry a tag value that ends in one. {@link LineProtocolWriter} doubles every backslash, so its clients rely on the pair
   * being read as one.
   */
  private static boolean isEscapable(final char c) {
    return c == ',' || c == '=' || c == ' ' || c == '\\';
  }

  /** The part {@code [from, to)} of {@code text} without the backslashes that stand before an {@link #isEscapable escapable} character. */
  private static String unescape(final String text, final int from, final int to) {
    int pos = from;
    while (pos < to && text.charAt(pos) != '\\')
      pos++;
    if (pos == to)
      return text.substring(from, to);

    final StringBuilder decoded = new StringBuilder(to - from).append(text, from, pos);
    while (pos < to) {
      final char c = text.charAt(pos);
      if (c == '\\' && pos + 1 < to && isEscapable(text.charAt(pos + 1))) {
        decoded.append(text.charAt(pos + 1));
        pos += 2;
      } else {
        decoded.append(c);
        pos++;
      }
    }
    return decoded.toString();
  }

  /**
   * Parses a single line of InfluxDB Line Protocol.
   * Returns {@code null} if the line is malformed (missing measurement, no fields, or unparseable numbers).
   */
  static Sample parseLine(final String line, final Precision precision) {
    // Split into: measurement+tags, fields, [timestamp]
    // Space separates measurement+tags from fields, and fields from timestamp
    // But commas and equals within the measurement+tags section are significant

    try {
      final int len = line.length();

      // Parse measurement name (up to first unescaped comma or space)
      int pos = measurementEnd(line, 0, len);
      if (pos == 0)
        return null;
      final String measurement = unescape(line, 0, pos);

      // Parse tags (comma-separated key=value pairs)
      final Map<String, String> tags = new LinkedHashMap<>();
      if (pos < len && line.charAt(pos) == ',') {
        pos++; // skip comma
        while (pos < len && line.charAt(pos) != ' ') {
          final ParsedString keyResult = readKey(line, pos);
          // An empty tag key names no column, so skipping it would store the sample under a different series than
          // the one the client sent, and answer it as written (issue #8563): reject the line, as the fields loop does
          if (keyResult.value().isEmpty())
            throw new IllegalArgumentException("Missing tag key at position " + pos);
          pos += keyResult.length() + 1; // +1 for '='
          final ParsedString valResult = readTagValueWithLength(line, pos);
          // An empty tag value ("cpu,host= value=1") is what the InfluxDB line protocol rejects as "missing tag
          // value", and storing it as "" kept a tag the client most likely meant to omit (issue #8647): reject the
          // line, as the empty tag key above is rejected
          if (valResult.value().isEmpty())
            throw new IllegalArgumentException("Missing value for tag '" + keyResult.value() + "' at position " + pos);
          pos += valResult.length();
          tags.put(keyResult.value(), valResult.value());
          if (pos < len && line.charAt(pos) == ',') {
            pos++; // skip comma separator
            rejectDanglingSeparator(line, pos, "tag");
          }
        }
      }

      // Skip space before fields
      if (pos < len && line.charAt(pos) == ' ')
        pos++;

      // Parse fields (comma-separated key=value pairs)
      final Map<String, Object> fields = new LinkedHashMap<>();
      while (pos < len && line.charAt(pos) != ' ') {
        final ParsedString keyResult = readKey(line, pos);
        if (keyResult.value().isEmpty())
          throw new IllegalArgumentException("Missing field key at position " + pos);
        pos += keyResult.length() + 1; // +1 for '='
        final ParsedValue valueAndLen = readFieldValue(line, pos);
        fields.put(keyResult.value(), valueAndLen.value());
        pos += valueAndLen.length();
        if (pos < len && line.charAt(pos) == ',') {
          pos++; // skip comma separator
          rejectDanglingSeparator(line, pos, "field");
        }
      }

      if (fields.isEmpty())
        return null;

      // Parse optional timestamp
      long timestampMs;
      if (pos < len && line.charAt(pos) == ' ') {
        pos++; // skip space
        final String tsStr = line.substring(pos).trim();
        if (!tsStr.isEmpty()) {
          final long rawTs = Long.parseLong(tsStr);
          timestampMs = precision.toMillis(rawTs);
        } else {
          timestampMs = System.currentTimeMillis();
        }
      } else {
        timestampMs = System.currentTimeMillis();
      }

      return new Sample(measurement, tags, fields, timestampMs);
    } catch (final IllegalArgumentException | ArithmeticException e) {
      // Malformed numeric value or timestamp (including unsigned integer overflow and seconds-precision
      // timestamps that overflow when converted to milliseconds) — skip this line rather than halting
      // batch parse
      return null;
    }
  }

  /**
   * A ',' separator must be followed by another key: a line cut right after it (or a separator followed by the space
   * that ends the set) would otherwise be stored as a complete write missing the entries after the comma (issue #9323).
   */
  private static void rejectDanglingSeparator(final String line, final int pos, final String kind) {
    if (pos >= line.length() || line.charAt(pos) == ' ')
      throw new IllegalArgumentException("Trailing " + kind + " separator at position " + (pos - 1));
  }

  /**
   * Reads a key (tag key or field key) terminated by '=', handling backslash escapes.
   * Returns the decoded string and the raw byte length consumed (not including the '=').
   * An unescaped ',' or ' ' cannot be part of a key, so reaching one, or the end of the line, before the '=' means the
   * key has no value: the line is malformed. Reading on to the end of the line instead turned a line truncated after a
   * field key into a field the caller then stored with a fabricated value (issue #8302).
   */
  private static ParsedString readKey(final String line, final int start) {
    final StringBuilder sb = new StringBuilder();
    int pos = start;
    while (pos < line.length()) {
      final char c = line.charAt(pos);
      if (c == '\\' && pos + 1 < line.length() && isEscapable(line.charAt(pos + 1))) {
        sb.append(line.charAt(pos + 1));
        pos += 2;
        continue;
      }
      if (c == '=')
        return new ParsedString(sb.toString(), pos - start);
      if (c == ',' || c == ' ')
        break;
      sb.append(c);
      pos++;
    }
    throw new IllegalArgumentException("Missing '=' after key '" + sb + "' at position " + start);
  }

  /**
   * Reads a tag value terminated by ',' or ' ', handling backslash escapes.
   * Returns the decoded string and the raw byte length consumed.
   */
  private static ParsedString readTagValueWithLength(final String line, final int start) {
    final StringBuilder sb = new StringBuilder();
    int pos = start;
    while (pos < line.length()) {
      final char c = line.charAt(pos);
      if (c == '\\' && pos + 1 < line.length() && isEscapable(line.charAt(pos + 1))) {
        sb.append(line.charAt(pos + 1));
        pos += 2;
        continue;
      }
      if (c == ',' || c == ' ')
        break;
      sb.append(c);
      pos++;
    }
    return new ParsedString(sb.toString(), pos - start);
  }

  /**
   * Strips control characters and newlines from user-controlled input before logging
   * to prevent log injection attacks.
   */
  private static String sanitizeForLog(final String s) {
    if (s == null)
      return null;
    final StringBuilder sb = new StringBuilder(s.length());
    for (int i = 0; i < s.length(); i++) {
      final char c = s.charAt(i);
      if (c >= 0x20 && c != 0x7F)
        sb.append(c);
      else
        sb.append('?');
    }
    return sb.toString();
  }

  /**
   * Reads a field value and returns the parsed value and the raw byte length consumed.
   */
  private static ParsedValue readFieldValue(final String line, final int start) {
    if (start >= line.length())
      throw new IllegalArgumentException("Missing field value at position " + start);

    final char first = line.charAt(start);

    // Quoted string — enforce MAX_STRING_BYTES to prevent multi-megabyte allocations
    if (first == '"') {
      final StringBuilder sb = new StringBuilder();
      int pos = start + 1;
      boolean closed = false;
      while (pos < line.length()) {
        final char c = line.charAt(pos);
        // Inside quotes a backslash escapes only the quote and itself
        if (c == '\\' && pos + 1 < line.length() && (line.charAt(pos + 1) == '"' || line.charAt(pos + 1) == '\\')) {
          if (sb.length() >= TimeSeriesBucket.MAX_STRING_BYTES)
            throw new IllegalArgumentException(
                "Quoted field value exceeds maximum length of " + TimeSeriesBucket.MAX_STRING_BYTES + " bytes");
          sb.append(line.charAt(pos + 1));
          pos += 2;
          continue;
        }
        if (c == '"') {
          pos++;
          closed = true;
          break;
        }
        if (sb.length() >= TimeSeriesBucket.MAX_STRING_BYTES)
          throw new IllegalArgumentException(
              "Quoted field value exceeds maximum length of " + TimeSeriesBucket.MAX_STRING_BYTES + " bytes");
        sb.append(c);
        pos++;
      }
      if (!closed)
        throw new IllegalArgumentException("Unterminated quoted string in field value at position " + start);
      return new ParsedValue(sb.toString(), pos - start);
    }

    // Read until comma or space
    int pos = start;
    while (pos < line.length() && line.charAt(pos) != ',' && line.charAt(pos) != ' ')
      pos++;

    final String raw = line.substring(start, pos);
    final int rawLen = pos - start;

    // Boolean
    if ("true".equalsIgnoreCase(raw) || "t".equalsIgnoreCase(raw))
      return new ParsedValue(true, rawLen);
    if ("false".equalsIgnoreCase(raw) || "f".equalsIgnoreCase(raw))
      return new ParsedValue(false, rawLen);

    // Integer (suffix 'i')
    if (raw.endsWith("i")) {
      final long intVal = Long.parseLong(raw.substring(0, raw.length() - 1));
      return new ParsedValue(intVal, rawLen);
    }

    // Unsigned integer (suffix 'u'): values in [0, 2^64-1] are stored as the bit-pattern
    // in a signed long (values >= 2^63 appear negative but are valid uint64 encodings)
    if (raw.endsWith("u")) {
      final long uintVal = Long.parseUnsignedLong(raw.substring(0, raw.length() - 1));
      return new ParsedValue(uintVal, rawLen);
    }

    // Default: double
    return new ParsedValue(Double.parseDouble(raw), rawLen);
  }

}
