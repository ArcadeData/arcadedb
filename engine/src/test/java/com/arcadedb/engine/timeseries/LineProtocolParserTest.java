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

import com.arcadedb.engine.timeseries.LineProtocolParser.Precision;
import com.arcadedb.engine.timeseries.LineProtocolParser.Sample;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for InfluxDB Line Protocol parser.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LineProtocolParserTest {

  @Test
  void singleLine() {
    final List<Sample> samples = LineProtocolParser.parse(
        "weather,location=us-midwest temperature=82 1465839830100400200", Precision.NANOSECONDS);

    assertThat(samples).hasSize(1);
    final Sample s = samples.get(0);
    assertThat(s.getMeasurement()).isEqualTo("weather");
    assertThat(s.getTags()).containsEntry("location", "us-midwest");
    assertThat(s.getFields()).containsEntry("temperature", 82.0);
    assertThat(s.getTimestampMs()).isEqualTo(1465839830100L); // ns -> ms
  }

  @Test
  void multipleLines() {
    final String text = """
        cpu,host=serverA usage=55.3 1000000000
        cpu,host=serverB usage=72.1 2000000000
        cpu,host=serverC usage=91.0 3000000000
        """;
    final List<Sample> samples = LineProtocolParser.parse(text, Precision.NANOSECONDS);
    assertThat(samples).hasSize(3);
    assertThat(samples.get(0).getTags().get("host")).isEqualTo("serverA");
    assertThat(samples.get(1).getTags().get("host")).isEqualTo("serverB");
    assertThat(samples.get(2).getTags().get("host")).isEqualTo("serverC");
  }

  @Test
  void allFieldTypes() {
    final List<Sample> samples = LineProtocolParser.parse(
        "test value_double=1.5,value_int=42i,value_str=\"hello\",value_bool=true 1000", Precision.MILLISECONDS);

    assertThat(samples).hasSize(1);
    final Sample s = samples.get(0);
    assertThat(s.getFields().get("value_double")).isEqualTo(1.5);
    assertThat(s.getFields().get("value_int")).isEqualTo(42L);
    assertThat(s.getFields().get("value_str")).isEqualTo("hello");
    assertThat(s.getFields().get("value_bool")).isEqualTo(true);
  }

  @Test
  void multipleTags() {
    final List<Sample> samples = LineProtocolParser.parse(
        "sensor,region=us-east,zone=1a,rack=42 temp=22.5 1000", Precision.MILLISECONDS);

    assertThat(samples).hasSize(1);
    assertThat(samples.get(0).getTags()).hasSize(3);
    assertThat(samples.get(0).getTags().get("region")).isEqualTo("us-east");
    assertThat(samples.get(0).getTags().get("zone")).isEqualTo("1a");
    assertThat(samples.get(0).getTags().get("rack")).isEqualTo("42");
  }

  @Test
  void noTags() {
    final List<Sample> samples = LineProtocolParser.parse(
        "metric value=100.0 5000", Precision.MILLISECONDS);

    assertThat(samples).hasSize(1);
    assertThat(samples.get(0).getMeasurement()).isEqualTo("metric");
    assertThat(samples.get(0).getTags()).isEmpty();
    assertThat(samples.get(0).getFields().get("value")).isEqualTo(100.0);
    assertThat(samples.get(0).getTimestampMs()).isEqualTo(5000L);
  }

  @Test
  void missingTimestamp() {
    final List<Sample> samples = LineProtocolParser.parse(
        "metric value=42.0", Precision.MILLISECONDS);

    assertThat(samples).hasSize(1);
    // Timestamp should be approximately "now"
    assertThat(samples.get(0).getTimestampMs()).isGreaterThan(0L);
  }

  @Test
  void precisionConversion() {
    // Nanoseconds
    List<Sample> ns = LineProtocolParser.parse("m v=1.0 1000000000", Precision.NANOSECONDS);
    assertThat(ns.get(0).getTimestampMs()).isEqualTo(1000L); // 1 second

    // Microseconds
    List<Sample> us = LineProtocolParser.parse("m v=1.0 1000000", Precision.MICROSECONDS);
    assertThat(us.get(0).getTimestampMs()).isEqualTo(1000L); // 1 second

    // Milliseconds
    List<Sample> ms = LineProtocolParser.parse("m v=1.0 1000", Precision.MILLISECONDS);
    assertThat(ms.get(0).getTimestampMs()).isEqualTo(1000L); // 1 second

    // Seconds
    List<Sample> s = LineProtocolParser.parse("m v=1.0 1", Precision.SECONDS);
    assertThat(s.get(0).getTimestampMs()).isEqualTo(1000L); // 1 second
  }

  /**
   * Issue #11875: a precision that is none of ns, us (u), ms and s was read as nanoseconds after a WARNING, which stored a
   * timestamp in seconds as one in 1970. It is refused; an absent or empty one is still nanoseconds, as InfluxDB reads it.
   */
  @Test
  void precisionFromStringRefusesAnUnknownSpelling() {
    assertThat(Precision.fromString(null)).isEqualTo(Precision.NANOSECONDS);
    assertThat(Precision.fromString("")).isEqualTo(Precision.NANOSECONDS);
    assertThat(Precision.fromString("ns")).isEqualTo(Precision.NANOSECONDS);
    assertThat(Precision.fromString("NS")).isEqualTo(Precision.NANOSECONDS);
    assertThat(Precision.fromString("us")).isEqualTo(Precision.MICROSECONDS);
    assertThat(Precision.fromString("u")).isEqualTo(Precision.MICROSECONDS);
    assertThat(Precision.fromString("ms")).isEqualTo(Precision.MILLISECONDS);
    assertThat(Precision.fromString("Ms")).isEqualTo(Precision.MILLISECONDS);
    assertThat(Precision.fromString("s")).isEqualTo(Precision.SECONDS);
    assertThat(Precision.fromString("S")).isEqualTo(Precision.SECONDS);

    for (final String unknown : new String[] { "sec", "seconds", "m", "h", "nanoseconds", " ", "ms " })
      assertThatThrownBy(() -> Precision.fromString(unknown)).as(unknown).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("'" + unknown + "'").hasMessageContaining("ns, us (or u), ms or s");
  }

  /**
   * A seconds-precision timestamp larger than {@code Long.MAX_VALUE / 1000} would overflow when
   * converted to milliseconds. It must throw instead of silently wrapping to a negative epoch.
   */
  @Test
  void secondsToMillisOverflowThrows() {
    final long overflowing = (Long.MAX_VALUE / 1000L) + 1L;
    assertThatThrownBy(() -> Precision.SECONDS.toMillis(overflowing))
        .isInstanceOf(ArithmeticException.class);

    // The largest non-overflowing seconds value still converts cleanly.
    final long maxSafe = Long.MAX_VALUE / 1000L;
    assertThat(Precision.SECONDS.toMillis(maxSafe)).isEqualTo(maxSafe * 1000L);
  }

  /**
   * Regression: a seconds-precision timestamp that overflows on ms conversion must skip its line (like
   * other malformed values) instead of corrupting the batch with a wrapped negative epoch.
   */
  @Test
  void secondsPrecisionOverflowSkipsLineNotCorrupts() {
    final long overflowing = (Long.MAX_VALUE / 1000L) + 1L;
    final String text = "good v=1.0 5\n" + "bad v=2.0 " + overflowing + "\n" + "good2 v=3.0 7\n";

    final List<Sample> samples = LineProtocolParser.parse(text, Precision.SECONDS);

    // Only the two valid lines survive; the overflowing one is dropped, none stored as a negative epoch.
    assertThat(samples).hasSize(2);
    assertThat(samples.get(0).getTimestampMs()).isEqualTo(5000L);
    assertThat(samples.get(1).getTimestampMs()).isEqualTo(7000L);
    assertThat(samples).allSatisfy(sample -> assertThat(sample.getTimestampMs()).isPositive());
  }

  @Test
  void emptyAndCommentLines() {
    final String text = """
        # This is a comment

        metric value=1.0 1000
        # Another comment
        metric value=2.0 2000
        """;
    final List<Sample> samples = LineProtocolParser.parse(text, Precision.MILLISECONDS);
    assertThat(samples).hasSize(2);
  }

  @Test
  void booleanValues() {
    final List<Sample> samples = LineProtocolParser.parse(
        "test a=true,b=false,c=t,d=f 1000", Precision.MILLISECONDS);

    assertThat(samples.get(0).getFields().get("a")).isEqualTo(true);
    assertThat(samples.get(0).getFields().get("b")).isEqualTo(false);
    assertThat(samples.get(0).getFields().get("c")).isEqualTo(true);
    assertThat(samples.get(0).getFields().get("d")).isEqualTo(false);
  }

  @Test
  void multipleFields() {
    final List<Sample> samples = LineProtocolParser.parse(
        "system,host=server1 cpu=55.3,mem=8192i,disk=75.2 1000", Precision.MILLISECONDS);

    assertThat(samples.get(0).getFields()).hasSize(3);
    assertThat(samples.get(0).getFields().get("cpu")).isEqualTo(55.3);
    assertThat(samples.get(0).getFields().get("mem")).isEqualTo(8192L);
    assertThat(samples.get(0).getFields().get("disk")).isEqualTo(75.2);
  }

  @Test
  void emptyInput() {
    assertThat(LineProtocolParser.parse("", Precision.MILLISECONDS)).isEmpty();
    assertThat(LineProtocolParser.parse(null, Precision.MILLISECONDS)).isEmpty();
  }

  /**
   * Regression test: a single malformed line must not stop parsing of the remaining batch.
   * Previously NumberFormatException would propagate and halt the entire parse.
   */
  @Test
  void malformedLineDoesNotHaltBatch() {
    final String text = "metric value=1.0 1000\n" +
        "metric value=not_a_number 2000\n" +    // malformed field value
        "metric value=3.0 3000\n";
    final List<Sample> samples = LineProtocolParser.parse(text, Precision.MILLISECONDS);
    // Bad line is skipped; good lines are still parsed
    assertThat(samples).hasSize(2);
    assertThat(samples.get(0).getTimestampMs()).isEqualTo(1000L);
    assertThat(samples.get(1).getTimestampMs()).isEqualTo(3000L);
  }

  /**
   * Regression test: a malformed timestamp must skip the line, not abort the batch.
   */
  @Test
  void malformedTimestampDoesNotHaltBatch() {
    final String text = "metric value=1.0 1000\n" +
        "metric value=2.0 NOT_A_TIMESTAMP\n" +   // malformed timestamp
        "metric value=3.0 3000\n";
    final List<Sample> samples = LineProtocolParser.parse(text, Precision.MILLISECONDS);
    assertThat(samples).hasSize(2);
    assertThat(samples.get(0).getTimestampMs()).isEqualTo(1000L);
    assertThat(samples.get(1).getTimestampMs()).isEqualTo(3000L);
  }

  /**
   * Regression test: an unsigned integer field value that overflows Long.MAX_VALUE must skip
   * the line (IllegalArgumentException from Simple8b range check) instead of halting the batch.
   * Previously only NumberFormatException was caught, missing this case.
   */
  @Test
  void unsignedIntegerMaxValueIsAccepted() {
    // 18446744073709551615u = max uint64; stored as the signed bit-pattern -1L (correct per InfluxDB spec)
    final String text = """
        metric value=1.0 1000
        metric overflow=18446744073709551615u 2000
        metric value=3.0 3000
        """;
    final List<Sample> samples = LineProtocolParser.parse(text, Precision.MILLISECONDS);
    assertThat(samples).hasSize(3);
    assertThat(samples.get(0).getTimestampMs()).isEqualTo(1000L);
    assertThat(samples.get(1).getTimestampMs()).isEqualTo(2000L);
    assertThat(samples.get(1).getFields().get("overflow")).isEqualTo(-1L); // max uint64 stored as signed bit-pattern
    assertThat(samples.get(2).getTimestampMs()).isEqualTo(3000L);
  }

  /**
   * Regression: an unterminated quoted string should be rejected, not silently accepted
   * with a wrong consumed-length.
   */
  @Test
  void unterminatedQuotedStringIsRejected() {
    // The quoted string for field2 is never closed — the line is malformed
    final String text = "metric field1=1.0,field2=\"unterminated 1000\n";
    // Should skip the malformed line and return nothing (or throw)
    final List<Sample> samples = LineProtocolParser.parse(text, Precision.MILLISECONDS);
    assertThat(samples).isEmpty();
  }

  /**
   * Issue #8302: a line that ended after a field key, or after its '=', was accepted with a fabricated 0.0 for the
   * missing value; a key with no '=' before the next separator was read on across it.
   */
  @Test
  void fieldWithoutValueIsRejected() {
    for (final String line : new String[] { //
        "weather,city=rome temp", //
        "weather,city=rome temp=", //
        "weather,city=rome temp=,hum=5", //
        "weather,city=rome temp=21.5,hum", //
        "weather,city=rome temp=21.5,hum 1700000000000", //
        "weather,city=rome temp 1700000000000", //
        "weather,city temp=1", //
        "weather,city=rome =5", //
        "weather temp=\"unterminated" })
      assertThat(LineProtocolParser.parse(line, Precision.MILLISECONDS)).as(line).isEmpty();
  }

  /** Issue #9323: a line cut right after a field or tag separator was stored as a complete write. */
  @Test
  void trailingSeparatorIsRejected() {
    for (final String line : new String[] { //
        "weather,city=rome temp=21.5,", //
        "weather,city=rome temp=21.5, 1700000000000", //
        "weather,city=rome, temp=1", //
        "weather,city=rome, temp=1 1700000000000" })
      assertThat(LineProtocolParser.parse(line, Precision.MILLISECONDS)).as(line).isEmpty();
  }

  /**
   * Issue #8563: an empty TAG key used to be skipped silently while the rest of the line was stored, so the sample
   * landed under a different series identity than the one the client sent and the write was answered 204. It is now
   * rejected like an empty field key, in every position of the tag set.
   */
  @Test
  void emptyTagKeyIsRejected() {
    for (final String line : new String[] { //
        "cpu,=east,host=a value=1 1700000000000", //
        "cpu,host=a,=east value=1 1700000000000", //
        "cpu,=east value=1", //
        "cpu,= value=1", //
        "cpu,host=a,= value=1" })
      assertThat(LineProtocolParser.parse(line, Precision.MILLISECONDS)).as(line).isEmpty();
  }

  @Test
  void emptyTagKeyLineIsReportedAsMalformedAndTheOthersStillParse() {
    final List<Integer> malformedLines = new ArrayList<>();
    final List<Sample> samples = LineProtocolParser.parse("""
        cpu,host=a value=1 1700000000000
        cpu,=east,host=a value=2 1700000000001
        cpu,host=b value=3 1700000000002
        """, Precision.MILLISECONDS, malformedLines);

    assertThat(samples).hasSize(2);
    assertThat(samples.get(0).getTags()).containsExactlyEntriesOf(Map.of("host", "a"));
    assertThat(samples.get(1).getTags()).containsExactlyEntriesOf(Map.of("host", "b"));
    assertThat(malformedLines).containsExactly(2);
  }

  /**
   * Issue #12672: the text is cut into lines at \n, \r\n and \r only. A tag value, a quoted string or a key holding U+000B,
   * U+000C, U+0085, U+2028 or U+2029 - which Java's {@code \R} also treats as line ends, and InfluxDB does not - is part of ONE
   * line, not a cut between two malformed ones.
   */
  @Test
  void charactersOnlyJavaTreatsAsLineEndsStayInsideTheValue() {
    for (final char separator : new char[] { '\u000B', '\u000C', '\u0085', '\u2028', '\u2029' }) {
      final List<Integer> malformedLines = new ArrayList<>();
      final List<Sample> samples = LineProtocolParser.parse(
          "cpu,ho" + separator + "st=a" + separator + "b,region=eu note=\"x" + separator + "y\",v=1 1000\n"
              + "cpu,host=c v=2 2000\n", Precision.MILLISECONDS, malformedLines);

      assertThat(malformedLines).as("U+%04X", (int) separator).isEmpty();
      assertThat(samples).as("U+%04X", (int) separator).hasSize(2);
      assertThat(samples.get(0).getTags()).as("U+%04X", (int) separator)
          .containsExactly(Map.entry("ho" + separator + "st", "a" + separator + "b"), Map.entry("region", "eu"));
      assertThat(samples.get(0).getFields()).as("U+%04X", (int) separator).containsEntry("note", "x" + separator + "y");
      assertThat(samples.get(1).getTags()).containsExactlyEntriesOf(Map.of("host", "c"));
    }
  }

  /**
   * Issue #12672: the padding removed around a line is the space and the tab only. {@code String.trim()} removes every character
   * up to U+0020, so a measurement starting with U+000B or U+000C (or any other control character) was stored without it, under
   * the name of a different series.
   */
  @Test
  void aControlCharacterAtTheStartOfTheLineIsPartOfTheMeasurement() {
    for (final char leading : new char[] { '\u000B', '\u000C', '\u0001', '\u001F' }) {
      final List<Integer> malformedLines = new ArrayList<>();
      final List<Sample> samples = LineProtocolParser.parse(leading + "cpu,host=a v=1 1000\n", Precision.MILLISECONDS,
          malformedLines);

      assertThat(malformedLines).as("U+%04X", (int) leading).isEmpty();
      assertThat(samples).as("U+%04X", (int) leading).hasSize(1);
      assertThat(samples.get(0).getMeasurement()).as("U+%04X", (int) leading).isEqualTo(leading + "cpu");
    }
  }

  /** Issue #12672: spaces and tabs around a line are still padding, around a comment and on a blank line too. */
  @Test
  void spacesAndTabsAroundALineAreStillPadding() {
    final List<Integer> malformedLines = new ArrayList<>();
    final List<Sample> samples = LineProtocolParser.parse(" \tcpu,host=a v=1 1000 \t\n \t \n\t# a comment\n  cpu,host=b v=2 2000\n",
        Precision.MILLISECONDS, malformedLines);

    assertThat(malformedLines).isEmpty();
    assertThat(samples).extracting(Sample::getMeasurement).containsExactly("cpu", "cpu");
    assertThat(samples).extracting(Sample::getTimestampMs).containsExactly(1000L, 2000L);
  }

  /** Issue #12672: the three line ends the parser documents still split, and a malformed line is numbered by its position. */
  @Test
  void unixWindowsAndClassicMacLineEndsStillSeparateTheLines() {
    final List<Integer> malformedLines = new ArrayList<>();
    final List<Sample> samples = LineProtocolParser.parse("m v=1 1\nm v=2 2\r\nm v=bad 3\rm v=4 4", Precision.MILLISECONDS,
        malformedLines);

    assertThat(samples).extracting(Sample::getTimestampMs).containsExactly(1L, 2L, 4L);
    assertThat(malformedLines).containsExactly(3);
  }

  /**
   * Issue #8647, the value-side sibling of #8563: {@code cpu,host= value=1} used to be stored with {@code host=""}. The
   * InfluxDB line protocol rejects a tag with no value ("missing tag value"), so the line is now malformed, in every
   * position of the tag set, while the other lines of the batch still parse.
   */
  @Test
  void emptyTagValueIsRejected() {
    for (final String line : new String[] { //
        "cpu,host= value=1 1700000000000", //
        "cpu,host=,region=east value=1 1700000000000", //
        "cpu,region=east,host= value=1 1700000000000", //
        "cpu,region=east,host=,zone=a value=1", //
        "cpu,host=", //
        "cpu,host= value=1" })
      assertThat(LineProtocolParser.parse(line, Precision.MILLISECONDS)).as(line).isEmpty();
  }

  @Test
  void emptyTagValueLineIsReportedAsMalformedAndTheOthersStillParse() {
    final List<Integer> malformedLines = new ArrayList<>();
    final List<Sample> samples = LineProtocolParser.parse("""
        cpu,host=a value=1 1700000000000
        cpu,host=,region=east value=2 1700000000001
        cpu,host=b value=3 1700000000002
        """, Precision.MILLISECONDS, malformedLines);

    assertThat(samples).hasSize(2);
    assertThat(samples.get(0).getTags()).containsExactlyEntriesOf(Map.of("host", "a"));
    assertThat(samples.get(1).getTags()).containsExactlyEntriesOf(Map.of("host", "b"));
    assertThat(malformedLines).containsExactly(2);
  }

  @Test
  void escapedSpaceTagValueIsNotAnEmptyValue() {
    final List<Sample> samples = LineProtocolParser.parse("cpu,host=\\  value=1 1700000000000", Precision.MILLISECONDS);

    assertThat(samples).hasSize(1);
    assertThat(samples.get(0).getTags()).containsExactlyEntriesOf(Map.of("host", " "));
  }

  @Test
  void escapedEqualsInTagKeyIsNotAnEmptyKey() {
    final List<Sample> samples = LineProtocolParser.parse("cpu,\\=k=v value=1 1700000000000", Precision.MILLISECONDS);

    assertThat(samples).hasSize(1);
    assertThat(samples.get(0).getTags()).containsExactlyEntriesOf(Map.of("=k", "v"));
  }

  @Test
  void completeLinesStillParse() {
    final List<Sample> samples = LineProtocolParser.parse("""
        weather,city=rome temp=21.5,hum=40i 1700000000000
        weather temp=1i
        weather,city\\ name=new\\ york temp\\=x=2.5,label="a b" 1700000000001
        """, Precision.MILLISECONDS);

    assertThat(samples).hasSize(3);
    assertThat(samples.get(0).getFields()).containsEntry("temp", 21.5).containsEntry("hum", 40L);
    assertThat(samples.get(1).getFields()).containsEntry("temp", 1L);
    assertThat(samples.get(2).getTags()).containsExactlyEntriesOf(Map.of("city name", "new york"));
    assertThat(samples.get(2).getFields()).containsEntry("temp=x", 2.5).containsEntry("label", "a b");
  }
}
