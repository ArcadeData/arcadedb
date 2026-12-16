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

import com.arcadedb.database.MutableDocument;
import com.arcadedb.security.SecurityHelper;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The fine-grained privileges hide a property or a record from the user a record was read for, and the engine's own writers still
 * need the whole content (serialization, indexes, validation). Two doors lead past the rules, and a new call of either is a place a
 * user's rules stop applying, so each is a reviewed decision rather than a thing a change can add by accident:
 * <ul>
 *   <li>{@link MutableDocument#propertiesAsMapForStorage()} and {@link MutableDocument#unmasked()} hand out the whole content of a
 *   masked record;</li>
 *   <li>{@link SecurityHelper#suspendReadPolicy} lifts the rules of the calling thread for structural work on the stored graph, and
 *   must be paired with {@link SecurityHelper#restoreReadPolicy} in the same method, or the rules stay lifted for whatever the
 *   thread runs next.</li>
 * </ul>
 * The census ranges over the authorities, in the compiled classes of every module ({@link CompiledClasses}): every call site of
 * these methods, on {@code MutableDocument} or any class that extends it, keyed by the class and the method it is written in. Every
 * call site is an offender unless the reviewed set lists it with the reason it is the engine's own writer and answers no caller, and
 * every entry of the reviewed set must still be a call site, so it cannot go stale.
 */
class FineGrainedEnforcementCensusTest {
  private static final String DOCUMENT = "com/arcadedb/database/MutableDocument";
  private static final String HELPER   = "com/arcadedb/security/SecurityHelper";

  /** The doors to the whole content of a record, by {@code class#method}, with why each is the engine's own writer. */
  private static final Map<String, String> WHOLE_CONTENT = new TreeMap<>(Map.ofEntries(
      Map.entry("database/DocumentIndexer#wholeContent",
          "an index is shared by every user and holds the stored keys: its entries are made from the whole record, whatever the mask hides"),
      Map.entry("database/LocalDatabase#enforcePropertyRulesOnUpdate",
          "judges a write against the whole record as its slot holds it: the check that refuses a hidden property, not an answer to the user"),
      Map.entry("security/SecurityHelper#requireCreatable",
          "judges the values a new record was given by the caller, which carry no mask: the check that refuses a hidden property"),
      Map.entry("serializer/BinarySerializer#serializeProperties",
          "writes the record back to its page: a save of a masked record keeps the properties the user cannot read")));

  /** The callers that lift the read rules of the thread, by {@code class#method}, with why the structural work is the user's to make. */
  private static final Map<String, String> SUSPENDED = new TreeMap<>(Map.ofEntries(
      Map.entry("graph/GraphEngine#deleteEdge", "disconnects the endpoints of an edge the user deletes: the stored lists, hidden entries included"),
      Map.entry("graph/GraphEngine#deleteVertex",
          "removes every edge of a vertex the user deletes, the ones the user cannot read included, so none is left dangling"),
      Map.entry("graph/GraphEngine#requireEveryEdgeReadable",
          "reads the stored edges of a vertex to refuse an operation that would destroy a relationship the user cannot see"),
      Map.entry("index/vector/LSMVectorIndex#buildGraphFromScratchWithRetry",
          "a vector index is shared by every user: its graph is built from the stored vectors, whatever a user may read"),
      Map.entry("index/vector/LSMVectorIndex#lengthOfAHeldVector", "reads the length of a stored vector to size the shared index"),
      Map.entry("index/vector/LSMVectorIndex#loadPersistedGraphOrDecidePrefix",
          "loads the shared index's persisted graph and its stored vectors: not a read on behalf of a user"),
      Map.entry("index/vector/LSMVectorIndex#reuseStalePrefixGraph", "reuses the shared index's persisted graph: not a read on behalf of a user"),
      Map.entry("query/opencypher/executor/steps/DeleteStep#hasEdges",
          "asks whether a node has any edge at all, hidden ones included, to refuse a DELETE without DETACH instead of destroying them"),
      Map.entry("query/opencypher/executor/steps/DeleteStep#hasNoEdges",
          "asks whether a node has no edge at all, hidden ones included, to refuse a DELETE without DETACH instead of destroying them"),
      Map.entry("schema/IndexBuildCallerChanges#readDocument",
          "reads the stored document an index entry is made from: the shared index holds the stored keys")));

  @Test
  void everyReadOfTheWholeContentOfAMaskedRecordIsAReviewedOne() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    assertThat(classes).as("the census must read the classes of every module").hasSizeGreaterThan(3000);

    final Set<String> owners = CompiledClasses.implementationsOf(DOCUMENT, classes);
    final Map<String, Set<String>> sites = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> owners.contains(owner) && ("propertiesAsMapForStorage".equals(name) || "unmasked".equals(name)));
    assertThat(sites).as("the census must reach the call sites of MutableDocument.propertiesAsMapForStorage / unmasked it is known to "
        + "cover").containsKeys("database/LocalDatabase#enforcePropertyRulesOnUpdate", "database/DocumentIndexer#wholeContent");

    assertThat(CompiledClasses.unreviewed(sites, WHOLE_CONTENT)).as(
        "a method that reads the whole content of a record the user's rules mask must be the engine's own writer; list the call site in "
            + "WHOLE_CONTENT with the reason, or read through the accessors that apply the mask").isEmpty();
    assertThat(CompiledClasses.stale(sites, WHOLE_CONTENT)).as("WHOLE_CONTENT entries that no longer read the whole content: remove them")
        .isEmpty();
  }

  @Test
  void everyLiftOfTheReadRulesIsPairedWithItsRestoreAndReviewed() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Map<String, Set<String>> lifts = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> HELPER.equals(owner) && "suspendReadPolicy".equals(name));
    final Map<String, Set<String>> restores = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> HELPER.equals(owner) && "restoreReadPolicy".equals(name));
    assertThat(lifts).as("the census must reach the callers of SecurityHelper.suspendReadPolicy it is known to cover")
        .containsKeys("graph/GraphEngine#deleteVertex");

    final Set<String> unpaired = new TreeSet<>(lifts.keySet());
    unpaired.removeAll(restores.keySet());
    assertThat(unpaired).as("a method that suspends the read rules of the thread must restore them in the same method, in a finally")
        .isEmpty();

    assertThat(CompiledClasses.unreviewed(lifts, SUSPENDED)).as(
        "a method that lifts the read rules of the thread does structural work on the stored graph for an operation the user may make; "
            + "list it in SUSPENDED with the reason").isEmpty();
    assertThat(CompiledClasses.stale(lifts, SUSPENDED)).as("SUSPENDED entries that no longer lift the rules: remove them").isEmpty();
  }
}
