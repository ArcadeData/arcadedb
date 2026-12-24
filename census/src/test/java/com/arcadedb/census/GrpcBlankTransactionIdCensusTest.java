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

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13940: a {@code TransactionContext} whose {@code transaction_id} is blank names no transaction, on every RPC. Every RPC
 * answers "unknown or expired transaction id" only for a NON-BLANK id that no transaction is registered under, and decides that
 * with the one shared test, {@code ArcadeDbGrpcService.isUnknownSuppliedTransaction}. {@code executeQuery} alone tested
 * {@code txCtx == null} instead, so a context that carried only the database or only the begin/commit flags was refused with the
 * idle reaper's text and an empty id, where {@code executeCommand} ran the same request.
 * <p>
 * The census ranges over the authority: every call of {@code ArcadeDbGrpcService.unknownTransactionStatus}, the refusal itself,
 * in the compiled classes of every module ({@link CompiledClasses}). The method that makes it must also ask the shared test, or be
 * one of the two re-checks of a transaction that was already resolved, which carry a non-blank id by construction. A lambda or an
 * anonymous class counts for the method it is written in, on both sides of the comparison.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcBlankTransactionIdCensusTest {
  private static final String SERVICE = "com/arcadedb/server/grpc/ArcadeDbGrpcService";
  private static final String KEY     = "server/grpc/ArcadeDbGrpcService#";

  /** The refusals that need no blank-id test, because the id they report was resolved to a registered transaction a moment before. */
  private static final Map<String, String> RECHECKS = Map.ofEntries(
      entry(KEY + "requireTransactionStillActive", "re-checks a transaction the caller already resolved: the id is never blank here"),
      entry(KEY + "submitToActiveTransaction", "the executor of an already resolved transaction refused the task: the id is never blank here"));

  @Test
  void everyRefusalOfAnUnknownTransactionIdAsksTheSharedBlankIdTest() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Map<String, Set<String>> refusals = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> SERVICE.equals(owner) && "unknownTransactionStatus".equals(name));
    final Map<String, Set<String>> blankIdTests = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> SERVICE.equals(owner) && "isUnknownSuppliedTransaction".equals(name));

    assertThat(refusals.keySet()).as("the census must reach the refusal of the RPCs that run inside a transaction: executeQuery, "
        + "which was refused a blank id, and executeCommand and createRecord, which never were").contains(KEY + "executeQuery",
        KEY + "executeCommand", KEY + "createRecord");
    assertThat(blankIdTests.keySet()).as("the census must reach the shared blank-id test of the RPCs that always asked it")
        .contains(KEY + "executeCommand", KEY + "createRecord");
    assertThat(CompiledClasses.stale(refusals, RECHECKS)).as("re-checks listed here that no longer refuse a transaction id")
        .isEmpty();

    assertThat(refusalsWithoutTheSharedTest(refusals, blankIdTests.keySet())).as("methods that refuse a transaction id as unknown "
        + "without asking isUnknownSuppliedTransaction: a blank id names no transaction, so it must run on the per-call path "
        + "instead of being refused with an empty id (issue #13940)").isEmpty();
  }

  /** The control: a refusal that asks the shared test is fine, one that does not is an offender, a listed re-check is not. */
  @Test
  void theCensusTellsARefusalWithoutTheSharedTest() {
    final Map<String, Set<String>> refusals = new TreeMap<>();
    refusals.put(KEY + "asksTheSharedTest", Set.of("ArcadeDbGrpcService.unknownTransactionStatus"));
    refusals.put(KEY + "testsForNullInstead", Set.of("ArcadeDbGrpcService.unknownTransactionStatus"));
    refusals.put(KEY + "requireTransactionStillActive", Set.of("ArcadeDbGrpcService.unknownTransactionStatus"));

    assertThat(refusalsWithoutTheSharedTest(refusals, Set.of(KEY + "asksTheSharedTest"))).containsExactly(
        KEY + "testsForNullInstead");
  }

  /** The methods of {@code refusals} that are neither listed as a re-check nor among the methods that ask the shared test. */
  private static Set<String> refusalsWithoutTheSharedTest(final Map<String, Set<String>> refusals, final Set<String> asking) {
    final Set<String> offenders = new TreeSet<>();
    for (final String method : refusals.keySet())
      if (!asking.contains(method) && !RECHECKS.containsKey(method))
        offenders.add(method);
    return offenders;
  }
}
