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
package com.arcadedb.utility;

import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalTime;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class DateUtilsTest {

  /**
   * Regression for issue #4142: {@link DateUtils#dateTimeToTimestamp(Object, ChronoUnit)} is
   * the conversion landing path used by the GraphBatch edge serializer. Until #4142 it called
   * {@link LocalDateTime#parse(CharSequence)} directly, which rejects ISO-8601 strings ending
   * with {@code Z} or any {@code ±HH:mm} offset - the default JSON datetime serialization in
   * most languages.
   */
  @Test
  void parsesIsoDateTimeWithZSuffix() {
    final long expected = LocalDateTime.parse("2026-05-08T18:37:54").toEpochSecond(ZoneOffset.UTC);
    assertThat(DateUtils.dateTimeToTimestamp("2026-05-08T18:37:54Z", ChronoUnit.SECONDS)).isEqualTo(expected);
  }

  @Test
  void parsesIsoDateTimeWithMillisAndZSuffix() {
    final long expected = LocalDateTime.parse("2026-05-08T18:37:54").toEpochSecond(ZoneOffset.UTC) * 1_000L;
    assertThat(DateUtils.dateTimeToTimestamp("2026-05-08T18:37:54.000Z", ChronoUnit.MILLIS)).isEqualTo(expected);
  }

  @Test
  void parsesIsoDateTimeWithExplicitOffset() {
    final long expected = LocalDateTime.parse("2026-05-08T18:37:54").toEpochSecond(ZoneOffset.UTC);
    assertThat(DateUtils.dateTimeToTimestamp("2026-05-08T18:37:54+00:00", ChronoUnit.SECONDS)).isEqualTo(expected);
  }

  @Test
  void parsesIsoDateTimeWithoutZone() {
    final long expected = LocalDateTime.parse("2026-05-08T18:37:54").toEpochSecond(ZoneOffset.UTC);
    assertThat(DateUtils.dateTimeToTimestamp("2026-05-08T18:37:54", ChronoUnit.SECONDS)).isEqualTo(expected);
  }

  @Test
  void zoneSuffixYieldsSameTimestampAsLocalDateTime() {
    // Both inputs must collapse to the same UTC epoch value: the offset is a wall-clock hint
    // that the engine drops at ingest time so vertex and edge paths agree on storage.
    final Long withZ = DateUtils.dateTimeToTimestamp("2026-05-08T18:37:54Z", ChronoUnit.MILLIS);
    final Long withoutZone = DateUtils.dateTimeToTimestamp("2026-05-08T18:37:54", ChronoUnit.MILLIS);
    assertThat(withZ).isEqualTo(withoutZone);
  }

  /**
   * Regression for issue #5625: converting a far-future date - e.g. a "9999-12-31"/"2499-12-31" sentinel
   * commonly used to mean "no expiration" - to {@link ChronoUnit#NANOS} precision used to overflow a
   * {@code long} twice: once inside {@code TimeUnit.NANOSECONDS.convert(epochSeconds, SECONDS)} (which itself
   * saturates to {@link Long#MAX_VALUE}), and again when the sub-second nanosecond fraction was added on top of
   * that already-saturated value with no overflow guard, wrapping around to a large NEGATIVE number. That
   * silently inverted chronological order: the far-future sentinel compared as LESS than an ordinary
   * near-present date wherever the NANOS-precision timestamp was used for comparison (Gremlin's
   * {@code Compare.lt/lte/gt/gte} route through {@code GremlinValueComparator}, which always normalises
   * date/time operands to NANOS regardless of their actual precision).
   * <p>
   * The fix clamps the NANOS-precision conversion to {@link Long#MAX_VALUE} instead of wrapping, so ordering is
   * preserved for every representable {@link LocalDateTime}, no matter how far in the future.
   */
  @Test
  void nanosPrecisionOfFarFutureLocalDateTimeDoesNotOverflowAndPreservesOrdering() {
    final LocalDateTime nearPresent = LocalDateTime.of(2020, 1, 1, 0, 0, 0, 0);
    final LocalDateTime farFutureSentinel = LocalDateTime.of(2499, 12, 31, 23, 59, 59, 999_000_000);

    final long nearPresentNanos = DateUtils.dateTimeToTimestamp(nearPresent, ChronoUnit.NANOS);
    final long farFutureNanos = DateUtils.dateTimeToTimestamp(farFutureSentinel, ChronoUnit.NANOS);

    assertThat(nearPresentNanos).isPositive();
    assertThat(farFutureNanos)
        .as("the far-future sentinel must clamp to Long.MAX_VALUE instead of wrapping to a negative number")
        .isEqualTo(Long.MAX_VALUE);
    assertThat(farFutureNanos)
        .as("chronological order must be preserved: a far-future date must compare AFTER a near-present one")
        .isGreaterThan(nearPresentNanos);
  }

  @Test
  void nanosPrecisionOfFarFutureZonedDateTimeDoesNotOverflowAndPreservesOrdering() {
    final ZonedDateTime nearPresent = ZonedDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
    final ZonedDateTime farFutureSentinel = ZonedDateTime.of(2499, 12, 31, 23, 59, 59, 999_000_000, ZoneOffset.UTC);

    final long nearPresentNanos = DateUtils.dateTimeToTimestamp(nearPresent, ChronoUnit.NANOS);
    final long farFutureNanos = DateUtils.dateTimeToTimestamp(farFutureSentinel, ChronoUnit.NANOS);

    assertThat(farFutureNanos).isEqualTo(Long.MAX_VALUE);
    assertThat(farFutureNanos).isGreaterThan(nearPresentNanos);
  }

  @Test
  void nanosPrecisionOfFarFutureInstantDoesNotOverflowAndPreservesOrdering() {
    final Instant nearPresent = LocalDateTime.of(2020, 1, 1, 0, 0, 0, 0).toInstant(ZoneOffset.UTC);
    final Instant farFutureSentinel = LocalDateTime.of(2499, 12, 31, 23, 59, 59, 999_000_000).toInstant(ZoneOffset.UTC);

    final long nearPresentNanos = DateUtils.dateTimeToTimestamp(nearPresent, ChronoUnit.NANOS);
    final long farFutureNanos = DateUtils.dateTimeToTimestamp(farFutureSentinel, ChronoUnit.NANOS);

    assertThat(farFutureNanos).isEqualTo(Long.MAX_VALUE);
    assertThat(farFutureNanos).isGreaterThan(nearPresentNanos);
  }

  @Test
  void nanosPrecisionOfFarFutureOffsetDateTimeDoesNotOverflowAndPreservesOrdering() {
    final OffsetDateTime nearPresent = OffsetDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
    final OffsetDateTime farFutureSentinel = OffsetDateTime.of(2499, 12, 31, 23, 59, 59, 999_000_000, ZoneOffset.UTC);

    final long nearPresentNanos = DateUtils.dateTimeToTimestamp(nearPresent, ChronoUnit.NANOS);
    final long farFutureNanos = DateUtils.dateTimeToTimestamp(farFutureSentinel, ChronoUnit.NANOS);

    assertThat(farFutureNanos).isEqualTo(Long.MAX_VALUE);
    assertThat(farFutureNanos).isGreaterThan(nearPresentNanos);
  }

  /**
   * {@link LocalDate} took a different, multiplication-based overflow path (`millis * 1_000_000_000L`) that
   * wrapped even earlier than the addition-based date/time types above - any date whose epoch millis exceeded
   * roughly 9.2 million (year ~1970 + 107 days) would already overflow at MICROS or NANOS precision.
   */
  @Test
  void nanosPrecisionOfFarFutureLocalDateDoesNotOverflowAndPreservesOrdering() {
    final LocalDate nearPresent = LocalDate.of(2020, 1, 1);
    final LocalDate farFutureSentinel = LocalDate.of(2499, 12, 31);

    final long nearPresentNanos = DateUtils.dateTimeToTimestamp(nearPresent, ChronoUnit.NANOS);
    final long farFutureNanos = DateUtils.dateTimeToTimestamp(farFutureSentinel, ChronoUnit.NANOS);

    assertThat(farFutureNanos).isEqualTo(Long.MAX_VALUE);
    assertThat(farFutureNanos).isGreaterThan(nearPresentNanos);
  }

  /**
   * Regression for issue #5956: {@link DateUtils#dateTimeToTimestampInferringStringPrecision(Object, ChronoUnit)}
   * infers a bare numeric string's own precision from its digit count (present-day epoch values grow by ~3 digits
   * per finer step: ~10 for seconds, ~13 for millis, ~16 for micros, ~19 for nanos) and converts it to
   * {@code precisionToUse}, instead of assuming the raw digits already are at {@code precisionToUse} - a
   * nanos-epoch string asked for at {@code MILLIS} used to come back 6 orders of magnitude wrong.
   */
  @Test
  void numericStringInfersOwnPrecisionFromDigitCountInsteadOfAssumingPrecisionToUse() {
    // 10 digits: looks like epoch-SECONDS (2023-11-14T22:13:20Z).
    final String epochSecondsString = "1700000000";
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochSecondsString, ChronoUnit.SECONDS)).isEqualTo(1_700_000_000L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochSecondsString, ChronoUnit.MILLIS)).isEqualTo(1_700_000_000_000L);

    // 13 digits: looks like epoch-MILLIS.
    final String epochMillisString = "1700000000123";
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochMillisString, ChronoUnit.MILLIS)).isEqualTo(1_700_000_000_123L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochMillisString, ChronoUnit.SECONDS)).isEqualTo(1_700_000_000L);

    // 16 digits: looks like epoch-MICROS.
    final String epochMicrosString = "1700000000123456";
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochMicrosString, ChronoUnit.MICROS)).isEqualTo(1_700_000_000_123_456L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochMicrosString, ChronoUnit.MILLIS)).isEqualTo(1_700_000_000_123L);

    // 19 digits: looks like epoch-NANOS - the exact case raised in #5956.
    final String epochNanosString = "1700000000123456789";
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochNanosString, ChronoUnit.NANOS)).isEqualTo(1_700_000_000_123_456_789L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochNanosString, ChronoUnit.MILLIS)).isEqualTo(1_700_000_000_123L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(epochNanosString, ChronoUnit.SECONDS)).isEqualTo(1_700_000_000L);
  }

  /**
   * Off-boundary digit counts (11/12, 14/15, 17/18) must resolve to the same unit as their bucket's edges - this
   * locks in the exact thresholds documented on {@code DateUtils#inferEpochPrecision}, per code review follow-up
   * on PR #5960.
   */
  @Test
  void numericStringPrecisionInferenceCoversOffBoundaryDigitCounts() {
    // 11 and 12 digits: still MILLIS (bucket is 11-13 digits).
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("17000000000", ChronoUnit.MILLIS)).isEqualTo(17_000_000_000L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("170000000000", ChronoUnit.MILLIS)).isEqualTo(170_000_000_000L);

    // 14 and 15 digits: still MICROS (bucket is 14-16 digits).
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("17000000001234", ChronoUnit.MICROS)).isEqualTo(17_000_000_001_234L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("170000000012345", ChronoUnit.MICROS)).isEqualTo(170_000_000_012_345L);

    // 17 and 18 digits: still NANOS (bucket is 17+ digits).
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("17000000001234567", ChronoUnit.NANOS)).isEqualTo(17_000_000_001_234_567L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("170000000012345678", ChronoUnit.NANOS)).isEqualTo(170_000_000_012_345_678L);
  }

  /**
   * A small value matches the digit count of more than one precision bucket at once (e.g. {@code "5"} is a valid
   * 1-digit SECONDS value, but also a valid 1-digit MILLIS/MICROS/NANOS value within the first fraction of a
   * second after the epoch) - the coarser unit (SECONDS) must win every such tie, per the documented tie-break
   * rule on {@code DateUtils#inferEpochPrecision}.
   */
  @Test
  void numericStringPrecisionInferenceTieBreaksTowardCoarserUnit() {
    final String nearZero = "5";
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(nearZero, ChronoUnit.SECONDS)).isEqualTo(5L);
    // Interpreted as 5 SECONDS, converted (not left as raw "5") to every finer target precision.
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(nearZero, ChronoUnit.MILLIS)).isEqualTo(5_000L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(nearZero, ChronoUnit.MICROS)).isEqualTo(5_000_000L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(nearZero, ChronoUnit.NANOS)).isEqualTo(5_000_000_000L);
  }

  /**
   * Guard against over-fixing: the original {@link DateUtils#dateTimeToTimestamp(Object, ChronoUnit)} must keep its
   * pre-#5956 raw-digits behavior for numeric strings. It is shared by {@code MathExpression}'s date {@code +}/
   * {@code -} arithmetic, where a numeric string operand represents a raw duration/offset count to add at the
   * date's own precision (e.g. {@code date + '10'} meaning "10 units of the date's precision") - digit-count
   * inference would silently turn a small offset into a wildly different one there. Only
   * {@code dateTimeToTimestampInferringStringPrecision} (used by comparison-context callers, where the numeric
   * string represents an independent absolute moment) applies the inference.
   */
  @Test
  void plainDateTimeToTimestampKeepsRawDigitsBehaviorForMathExpressionCompatibility() {
    // "10" is a 2-digit string that would infer as SECONDS: the plain method must NOT convert it, unlike the
    // inferring one.
    assertThat(DateUtils.dateTimeToTimestamp("10", ChronoUnit.MILLIS)).isEqualTo(10L);
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision("10", ChronoUnit.MILLIS)).isEqualTo(10_000L);
  }

  /**
   * Regression for a code-review follow-up on PR #5960: a 16-digit numeric string infers as {@code MICROS}, and
   * {@link DateUtils#convertTimestamp} widening it to {@code NANOS} used to be a raw {@code * 1_000} with no
   * overflow guard - a value above {@code Long.MAX_VALUE / 1000} silently wrapped to a large negative number
   * instead of saturating, which would have inverted a {@code BinaryComparator.compareTo()}-based comparison
   * (that entry point always widens to {@code NANOS}). {@code convertTimestamp} now delegates to
   * {@link java.util.concurrent.TimeUnit#convert}, which saturates to {@link Long#MAX_VALUE} on overflow instead.
   */
  @Test
  void numericStringPrecisionInferenceSaturatesInsteadOfOverflowingOnWideningToNanos() {
    // 16 digits: infers as MICROS. Value chosen above Long.MAX_VALUE / 1_000 (~9_223_372_036_854_775) so the
    // MICROS -> NANOS widening multiplication would overflow a signed 64-bit long.
    final String microsAboveNanosRange = "9999999999999999";
    assertThat(DateUtils.dateTimeToTimestampInferringStringPrecision(microsAboveNanosRange, ChronoUnit.NANOS))
        .as("must saturate to Long.MAX_VALUE instead of silently wrapping to a negative number")
        .isEqualTo(Long.MAX_VALUE);
  }

  /**
   * Issue #7112: the statically cached storage formatter was built with {@code toFormatter()}, which binds the JVM
   * default locale. A textual pattern field (month or day name) then rendered and parsed differently on two servers
   * with different locales, and the first caller's locale stuck to the process through the cache.
   */
  @Test
  void formatterIsLocaleIndependent() {
    final Locale saved = Locale.getDefault(Locale.Category.FORMAT);
    // A pattern no other test uses, so it is guaranteed to be built (and cached) under the Italian locale
    final String pattern = "dd MMMM yyyy EEEE";
    final LocalDateTime dateTime = LocalDateTime.of(2026, 3, 4, 0, 0);
    Locale.setDefault(Locale.Category.FORMAT, Locale.ITALIAN);
    try {
      assertThat(DateUtils.format(dateTime, pattern)).isEqualTo("04 March 2026 Wednesday");
      assertThat(DateUtils.parseDateTimeWithFormat("04 March 2026 Wednesday", pattern, null)).isEqualTo(dateTime);
    } finally {
      Locale.setDefault(Locale.Category.FORMAT, saved);
    }
    // Same answer now that the default locale is back: the cached formatter did not capture the Italian one
    assertThat(DateUtils.format(dateTime, pattern)).isEqualTo("04 March 2026 Wednesday");
  }

  /**
   * Issue #7164: the Cypher {@code CREATE INDEX} type inference needs to know the precision a value actually
   * carries, because {@code Type.getTypeByClass} collapses every temporal class onto the millisecond
   * {@code DATETIME}. A non-temporal must report {@code null} so the caller falls back to the class-based
   * inference.
   */
  @Test
  void precisionFromValueReportsWhatTheValueCarries() {
    assertThat(DateUtils.getPrecisionFromValue(LocalDateTime.of(2026, 1, 2, 3, 4, 5, 0))).isEqualTo(ChronoUnit.SECONDS);
    assertThat(DateUtils.getPrecisionFromValue(LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123_000_000))).isEqualTo(ChronoUnit.MILLIS);
    assertThat(DateUtils.getPrecisionFromValue(LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123_456_000))).isEqualTo(ChronoUnit.MICROS);
    assertThat(DateUtils.getPrecisionFromValue(LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123_456_789))).isEqualTo(ChronoUnit.NANOS);
    assertThat(DateUtils.getPrecisionFromValue(Instant.ofEpochSecond(1, 123_456_000))).isEqualTo(ChronoUnit.MICROS);
    assertThat(DateUtils.getPrecisionFromValue(ZonedDateTime.of(2026, 1, 2, 3, 4, 5, 123_456_789, ZoneOffset.UTC)))
        .isEqualTo(ChronoUnit.NANOS);
    // A Date cannot hold more than milliseconds
    assertThat(DateUtils.getPrecisionFromValue(new java.util.Date())).isEqualTo(ChronoUnit.MILLIS);
    // Not a sub-second-capable temporal
    assertThat(DateUtils.getPrecisionFromValue(LocalDate.of(2026, 1, 2))).isNull();
    assertThat(DateUtils.getPrecisionFromValue("2026-01-02")).isNull();
    assertThat(DateUtils.getPrecisionFromValue(null)).isNull();
  }

  /**
   * {@link DateUtils#getHigherPrecision} used to skip {@code OffsetDateTime} entirely, so two offset datetimes
   * differing only below the millisecond compared as if they were both millisecond-precision.
   */
  @Test
  void higherPrecisionCoversOffsetDateTime() {
    final OffsetDateTime micros = OffsetDateTime.of(2026, 1, 2, 3, 4, 5, 123_456_000, ZoneOffset.UTC);
    final OffsetDateTime millis = OffsetDateTime.of(2026, 1, 2, 3, 4, 5, 123_000_000, ZoneOffset.UTC);
    assertThat(DateUtils.getPrecisionFromValue(micros)).isEqualTo(ChronoUnit.MICROS);
    assertThat(DateUtils.getHigherPrecision(millis, micros)).isEqualTo(ChronoUnit.MICROS);
  }

  /**
   * #8152: {@link DateUtils#toEpochMillis} is THE converter for an absolute moment - a time-bucket boundary, a
   * continuous-aggregate watermark, a pushed-down time-range bound - and it has to read every representation the
   * engine hands it, at UTC for a zone-less one.
   */
  @Test
  void toEpochMillisReadsEveryDateTimeRepresentation() {
    final long millis = 1_770_000_000_000L;
    assertThat(DateUtils.toEpochMillis(millis)).isEqualTo(millis);
    assertThat(DateUtils.toEpochMillis(new Date(millis))).isEqualTo(millis);
    assertThat(DateUtils.toEpochMillis(Instant.ofEpochMilli(millis))).isEqualTo(millis);
    // The representation ts.timeBucket() actually returns, and the one whose absence caused the defect.
    assertThat(DateUtils.toEpochMillis(LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC)))
        .isEqualTo(millis);
    assertThat(DateUtils.toEpochMillis(ZonedDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC)))
        .isEqualTo(millis);
    assertThat(DateUtils.toEpochMillis(OffsetDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC)))
        .isEqualTo(millis);
    assertThat(DateUtils.toEpochMillis("2026-02-02T02:40:00")).isEqualTo(millis);
  }

  /**
   * A bare numeric string is an absolute moment here, so its epoch precision comes from its digit count - the same
   * reading {@code BinaryComparator} uses (#5956). Taking the raw digits as milliseconds would make a pushed-down
   * range bound disagree with the generic filter evaluating the very same predicate (found in review on #8152).
   */
  @Test
  void toEpochMillisInfersTheEpochPrecisionOfANumericString() {
    assertThat(DateUtils.toEpochMillis("1770000000")).isEqualTo(1_770_000_000_000L);       // seconds
    assertThat(DateUtils.toEpochMillis("1770000000000")).isEqualTo(1_770_000_000_000L);    // millis
    assertThat(DateUtils.toEpochMillis("1770000000000000")).isEqualTo(1_770_000_000_000L); // micros
    assertThat(DateUtils.toEpochMillis("3600")).isEqualTo(3_600_000L);
  }

  /**
   * #8152: THE point of this converter. A silent sentinel for a type it cannot read is what let a return-type
   * change become a data defect - every bucket read as the epoch, which the refresher could not tell from "no
   * watermark yet".
   */
  @Test
  void toEpochMillisRefusesWhatItCannotRead() {
    assertThatThrownBy(() -> DateUtils.toEpochMillis(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> DateUtils.toEpochMillis(Boolean.TRUE)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> DateUtils.toEpochMillis(new Object())).isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * Regression for issue #9036: a negative microsecond count that is not a whole second was read one second late
   * because the seconds were truncated toward zero while the nanoseconds were floored.
   */
  @Test
  void microsBeforeEpochKeepTheSecond() {
    final Instant expected = Instant.EPOCH.minus(1, ChronoUnit.MICROS);
    assertThat(DateUtils.dateTime(null, -1L, ChronoUnit.MICROS, Instant.class, ChronoUnit.MICROS)).isEqualTo(expected);
    assertThat(((ZonedDateTime) DateUtils.dateTime(null, -1L, ChronoUnit.MICROS, ZonedDateTime.class, ChronoUnit.MICROS)).toInstant())
        .isEqualTo(expected);
    assertThat(DateUtils.dateTime(null, -1L, ChronoUnit.MICROS, LocalDateTime.class, ChronoUnit.MICROS))
        .isEqualTo(LocalDateTime.parse("1969-12-31T23:59:59.999999"));

    assertThat(DateUtils.dateTime(null, -1_000_001L, ChronoUnit.MICROS, LocalDateTime.class, ChronoUnit.MICROS))
        .isEqualTo(LocalDateTime.parse("1969-12-31T23:59:58.999999"));

    final LocalDateTime written = LocalDateTime.parse("1960-06-15T12:30:45.123456");
    final long micros = ChronoUnit.MICROS.between(Instant.EPOCH, written.toInstant(ZoneOffset.UTC));
    assertThat(DateUtils.dateTime(null, micros, ChronoUnit.MICROS, LocalDateTime.class, ChronoUnit.MICROS)).isEqualTo(written);
  }

  /**
   * Issue #10441: the openCypher temporal wrappers are what Cypher hands every SQL function it calls, and what a property
   * it wrote reads back as. Every converter answers them as it answers the {@code java.time} value inside.
   */
  @Test
  void convertsCypherTemporalsThatNameAMoment() {
    final ZonedDateTime zoned = ZonedDateTime.parse("2026-10-19T10:00:33.123456789+02:00");
    final LocalDateTime local = LocalDateTime.parse("2026-10-19T08:00:33.123456789");
    final LocalDate date = LocalDate.parse("2026-10-19");

    assertThat(DateUtils.toEpochMillis(new CypherDateTime(zoned))).isEqualTo(DateUtils.toEpochMillis(zoned));
    assertThat(DateUtils.toEpochMillis(new CypherLocalDateTime(local))).isEqualTo(DateUtils.toEpochMillis(local));
    assertThat(DateUtils.toEpochMillis(new CypherDate(date))).isEqualTo(DateUtils.toEpochMillis(date));

    for (final ChronoUnit unit : new ChronoUnit[] { ChronoUnit.SECONDS, ChronoUnit.MILLIS, ChronoUnit.MICROS, ChronoUnit.NANOS }) {
      assertThat(DateUtils.dateTimeToTimestamp(new CypherDateTime(zoned), unit)).isEqualTo(DateUtils.dateTimeToTimestamp(zoned, unit));
      assertThat(DateUtils.dateTimeToTimestamp(new CypherLocalDateTime(local), unit)).isEqualTo(
          DateUtils.dateTimeToTimestamp(local, unit));
      assertThat(DateUtils.dateTimeToTimestampExact(null, new CypherDateTime(zoned), unit)).isEqualTo(
          DateUtils.dateTimeToTimestampExact(null, zoned, unit));
      assertThat(DateUtils.dateTimeToTimestampExact(null, new CypherDate(date), unit)).isEqualTo(
          DateUtils.dateTimeToTimestampExact(null, date, unit));
    }
  }

  /** A time of day and a duration are not moments: still refused, never answered with a number that means something else. */
  @Test
  void refusesCypherTemporalsThatAreNotAMoment() {
    assertThat(DateUtils.dateTimeToTimestamp(new CypherLocalTime(LocalTime.of(8, 0)), ChronoUnit.MILLIS)).isNull();
    assertThat(DateUtils.dateTimeToTimestampExact(null, CypherDuration.parse("PT1M"), ChronoUnit.MILLIS)).isNull();
    assertThatThrownBy(() -> DateUtils.toEpochMillis(CypherDuration.parse("PT1M"))).isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * Issue #12936: the date-time an index range bound of a DATETIME key takes for a numeric string, the epoch count the scan's
   * comparison reads it as, exactly as that comparison does (issue #15004). No date-time for what that comparison refuses.
   */
  @Test
  void numericStringAsDateTimeReadsTheEpochCountTheScanReads() {
    // the digit count tells the unit: 10 digits are seconds, 13 milliseconds, 16 microseconds, 19 nanoseconds
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200", LocalDateTime.class)).isEqualTo(LocalDateTime.of(2024, 1, 1, 0, 0));
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200123", LocalDateTime.class))
        .isEqualTo(LocalDateTime.of(2024, 1, 1, 0, 0, 0, 123_000_000));
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200123456", LocalDateTime.class))
        .isEqualTo(LocalDateTime.of(2024, 1, 1, 0, 0, 0, 123_456_000));
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200123456789", Instant.class))
        .isEqualTo(Instant.ofEpochSecond(1704067200L, 123_456_789));
    assertThat(DateUtils.numericStringAsDateTime(null, "10", Instant.class)).isEqualTo(Instant.ofEpochSecond(10));
    // past 2262 too the count is the instant it names, as the scan reads it: a count of nanoseconds saturated there (issue #15004)
    assertThat(DateUtils.numericStringAsDateTime(null, "9999999999", Instant.class)).isEqualTo(Instant.ofEpochSecond(9_999_999_999L));
    assertThat(DateUtils.numericStringAsDateTime(null, "9223372036854775807", Instant.class)).isEqualTo(Instant.ofEpochSecond(0, Long.MAX_VALUE));

    // no epoch count: not digits, nothing, more digits than a long holds
    assertThat(DateUtils.numericStringAsDateTime(null, "2024-01-01", LocalDateTime.class)).isNull();
    assertThat(DateUtils.numericStringAsDateTime(null, "-10", LocalDateTime.class)).isNull();
    assertThat(DateUtils.numericStringAsDateTime(null, "", LocalDateTime.class)).isNull();
    assertThat(DateUtils.numericStringAsDateTime(null, "99999999999999999999", LocalDateTime.class)).isNull();
    assertThat(DateUtils.numericStringAsDateTime(null, 10, LocalDateTime.class)).isNull();
    // a class the scan compares no such string with, or reads it through its own conversion
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200", ZonedDateTime.class)).isNull();
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200", Date.class)).isNull();
    assertThat(DateUtils.numericStringAsDateTime(null, "1704067200", LocalDate.class)).isNull();
  }

  /**
   * Issue #15444: the fraction-tolerant read formatter of a schema pattern reads the fraction the JSON serializer renders into it,
   * where the shared scan says it goes, and nothing else the pattern does not read.
   */
  @Test
  void fractionTolerantPatternReadsTheFractionTheSerializerRenders() {
    final LocalDateTime whole = LocalDateTime.of(2020, 1, 2, 10, 30);
    // no fraction field: an optional fraction after the seconds, also inside an optional section
    assertThat(DateUtils.parseWithFractionTolerantPattern("2020-01-02 10:30:00.123 AD", "yyyy-MM-dd HH:mm:ss GG"))
        .isEqualTo(whole.withNano(123_000_000));
    assertThat(DateUtils.parseWithFractionTolerantPattern("2020-01-02 10:30:00 AD", "yyyy-MM-dd HH:mm:ss GG")).isEqualTo(whole);
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30:00.123456789", "dd/MM/yyyy[ HH:mm:ss]"))
        .isEqualTo(whole.withNano(123_456_789));
    // a fraction field: its run reads 1 to 9 digits, and the pattern's offset survives
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30:00.123456 +02:00", "dd/MM/yyyy HH:mm:ss.SSS XXX"))
        .isEqualTo(OffsetDateTime.of(whole.withNano(123_456_000), ZoneOffset.ofHours(2)));
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30:00.5", "dd/MM/yyyy HH:mm:ss.SSS"))
        .isEqualTo(whole.withNano(500_000_000));
    // quoted letters are no fields
    assertThat(DateUtils.parseWithFractionTolerantPattern("2020-01-02S10:30:00.1 it's", "yyyy-MM-dd'S'HH:mm:ss 'it''s'"))
        .isEqualTo(whole.withNano(100_000_000));

    // no place for a fraction: no seconds, or a sub-second field spelled with n
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30", "dd/MM/yyyy HH:mm")).isNull();
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30:00.000000000", "dd/MM/yyyy HH:mm:ss.nnnnnnnnn")).isNull();
    assertThat(DateUtils.getFractionTolerantFormatter("dd/MM/yyyy HH:mm").format(whole)).isEqualTo("02/01/2020 10:30");
    // a dot with no digits, more than 9 digits, or a fraction somewhere else is still refused; so is an impossible date
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30:00.", "dd/MM/yyyy HH:mm:ss")).isNull();
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30:00.1234567890", "dd/MM/yyyy HH:mm:ss")).isNull();
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10:30.1:00", "dd/MM/yyyy HH:mm:ss")).isNull();
    assertThat(DateUtils.parseWithFractionTolerantPattern("30/02/2020 10:30:00.1", "dd/MM/yyyy HH:mm:ss")).isNull();
    // only for reading: the pattern as written still renders
    assertThat(DateUtils.getFormatter("dd/MM/yyyy HH:mm:ss").format(whole.withNano(123_000_000))).isEqualTo("02/01/2020 10:30:00");
  }

  /** Past the ceiling of the formatter cache every call builds its own instance: the answer must not depend on which one it gets. */
  @Test
  void aPatternWithNoPlaceForAFractionIsToldWithTheFormatterCacheFull() {
    for (int i = 0; i < 1_100; i++)
      DateUtils.getFormatter("yyyy-MM-dd'full-cache-" + i + "'");

    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10-30", "dd/MM/yyyy HH-mm")).isNull();
    assertThat(DateUtils.parseWithFractionTolerantPattern("02/01/2020 10-30-00.5", "dd/MM/yyyy HH-mm-ss"))
        .isEqualTo(LocalDateTime.of(2020, 1, 2, 10, 30, 0, 500_000_000));
  }

  @Test
  void scanSecondFieldsSkipsQuotedLetters() {
    final DateUtils.SecondFields fields = DateUtils.scanSecondFields("yyyy-MM-dd'S'HH:mm:ss.SSS 'it''s'");
    assertThat(fields.secondsEnd()).isEqualTo(21);
    assertThat(fields.fractionStart()).isEqualTo(22);
    assertThat(fields.fractionLength()).isEqualTo(3);
    assertThat(fields.hasFractionField()).isTrue();
    assertThat(fields.fractionInsertionPoint()).isEqualTo(-1);
    assertThat(DateUtils.scanSecondFields("yyyy-MM-dd HH:mm:ss GG").fractionInsertionPoint()).isEqualTo(19);
    assertThat(DateUtils.scanSecondFields("yyyy-MM-dd HH:mm 'ss'").fractionInsertionPoint()).isEqualTo(-1);
    assertThat(DateUtils.scanSecondFields("HH:mm:ss.nnn").fractionInsertionPoint()).isEqualTo(-1);
  }
}
