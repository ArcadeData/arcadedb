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
package com.arcadedb.census;

import com.arcadedb.exception.ValidationException;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every refusal raised as a {@link ValidationException} names the constraint it violates, or is listed here with why it names
 * none (issue #11314). A protocol answers the kind with its own code - the Postgres wire {@code 23502} for a NOT NULL violation,
 * {@code 22001} for a value over its maximum length, Bolt {@code ConstraintValidationFailed}, MongoDB
 * {@code DocumentValidationFailure} - and a refusal raised without one falls back to the generic invalid value of its
 * category, which is how every constraint answered {@code 22023} before.
 * <p>
 * The census ranges over the authority, the constructors of {@link ValidationException}: it reads the COMPILED classes of every
 * module and records each construction (a {@code new}, or a constructor reference) that does not pass a
 * {@link ValidationException.Kind}, keyed by the class and the method it is written in. A construction cannot hide behind a
 * helper method, a static import or a line break, wherever its file sits.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ValidationExceptionKindCensusTest {
  private static final String AUTHORITY = "com/arcadedb/exception/ValidationException";
  /** The constructors of the authority that take the kind, whatever follows it: the message, and the cause of the refusal. */
  private static final String WITH_KIND = "(Lcom/arcadedb/exception/ValidationException$Kind;";

  /** The reviewed constructions with no kind, as {@code class#method} relative to {@code com/arcadedb}, each with why. */
  private static final Map<String, String> ALLOWED = new TreeMap<>(Map.ofEntries(//
      Map.entry("exception/RecordVetoedException#<init>", "a listener's veto of the whole record, not a declared constraint on a value"),
      Map.entry("database/ExistingRecordsCheck#requireSamples",
          "a MIN, MAX or REGEXP of a TIMESERIES column that stored samples break: TimeSeriesColumnConstraints answers its reason as "
              + "one sentence whichever of them broke, as at SaveElementStep#refuseViolation (issue #12436). A missing MANDATORY or "
              + "NOTNULL there passes its kind"),
      Map.entry("schema/trigger/ScriptTriggerExecutor#failure",
          "a JavaScript trigger refusing the write by throwing: the script's own rule, not a declared constraint on a value "
              + "(issue #14980)"),
      Map.entry("engine/timeseries/TimeSeriesStorableRows#refused",
          "the refusal of a TIMESERIES batch: one message for every row and column constraint the batch broke"),
      Map.entry("query/sql/executor/SaveElementStep#refuseViolation",
          "a TIMESERIES column constraint: TimeSeriesColumnConstraints answers its reason as one sentence for every constraint"),
      Map.entry("database/DocumentIndexer#checkPartitionKeyUnchanged",
          "a change of the partition key of a partitioned type (issue #12961): the bucket selection fixes it, no constraint is declared on the property"),
      Map.entry("index/lsm/LSMTreeIndexAbstract#writeEntrySingleValue",
          "an index key too big for one index page (issue #14927): a limit of the index page size, no constraint declared"),
      Map.entry("index/lsm/LSMTreeIndexAbstract#writeEntryMultipleValues",
          "an index key too big for one index page (issue #14927): a limit of the index page size, no constraint declared"),
      Map.entry("serializer/BinarySerializer#checkLinkTarget",
          "a record linking itself before it has a position (issue #11850): a limit of record creation, no constraint declared"),
      Map.entry("mongo/MongoKeys$TypeKeys#apply",
          "a record whose unique index on two fields would key two parallel arrays (issue #12592): it has no key to write, as mongod "
              + "refuses to index it, and no constraint is declared on either property"),
      Map.entry("remote/RemoteExceptionRebuilder#<clinit>",
          "the table of names rebuilt from a message alone; both drivers rebuild a ValidationException with its kind ahead of it")));

  @Test
  void everyValidationExceptionNamesItsConstraintOrIsListed() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    assertThat(classes).as("the census must read the classes of every module").hasSizeGreaterThan(3000);

    final Map<String, Set<String>> withKind = constructions(classes, true);
    // the scan still reaches the authority: the property validator, which raises every declared constraint through one helper
    assertThat(withKind).as("the census no longer reaches the constructions of " + AUTHORITY + " that pass a kind")
        .containsKey("database/DocumentValidator#validationException");
    // and the one that keeps the refusal it was raised from as the cause (issue #12037): a stored value refused by a declaration
    assertThat(withKind).as("the census no longer reaches the constructions of " + AUTHORITY + " that pass a kind and a cause")
        .containsKey("database/ExistingRecordsCheck#requireValues");

    final Map<String, Set<String>> withoutKind = constructions(classes, false);
    assertThat(CompiledClasses.unreviewed(withoutKind, ALLOWED)).as("pass the ValidationException.Kind of the constraint the value "
        + "violates, or list the site in ALLOWED with the reason it names none").isEmpty();
    assertThat(CompiledClasses.stale(withoutKind, ALLOWED))
        .as("ALLOWED entries that no longer construct a ValidationException without a kind: remove them").isEmpty();
  }

  /**
   * Every construction of the authority (a {@code new}, a {@code super(...)} of a subclass, a constructor reference) that passes
   * a kind, or that does not, keyed by {@code class#method}. The constructors delegating to each other inside the authority
   * construct nothing of their own.
   */
  private static Map<String, Set<String>> constructions(final Map<String, byte[]> classes, final boolean passingAKind) {
    final Map<String, Set<String>> sites = new TreeMap<>(CompiledClasses.callSitesOf(classes,
        (owner, name, descriptor) -> AUTHORITY.equals(owner) && "<init>".equals(name) && descriptor.startsWith(WITH_KIND) == passingAKind));
    sites.keySet().removeIf(site -> site.startsWith("exception/ValidationException#"));
    return sites;
  }
}
