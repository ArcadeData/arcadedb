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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.LinkedVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.index.Index;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TimeSeriesType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeSet;

/**
 * Utility class for multi-label support in ArcadeDB.
 * <p>
 * Provides methods to manage composite types for vertices with multiple labels.
 * When a vertex has multiple labels (e.g., Person, Developer), a composite type
 * is automatically created (Developer~Person) that extends all label types.
 * <p>
 * Labels are sorted alphabetically to ensure consistent naming regardless of
 * the order in which labels are specified.
 * <p>
 * The tilde (~) separator was chosen because it:
 * <ul>
 *   <li>Is rarely used in type/class names by users</li>
 *   <li>Is valid in SQL identifiers (can be quoted with backticks if needed)</li>
 *   <li>Visually suggests "combining" or "together"</li>
 *   <li>Does not conflict with common naming conventions (unlike underscore)</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class Labels {

  /**
   * Separator used between label names in composite type names.
   * Uses tilde (~) to avoid conflicts with user type names that may contain underscores.
   */
  public static final String LABEL_SEPARATOR = "~";

  /**
   * The type a vertex created with no labels lands in, and the one type a supertype walk never reports as a label.
   * <p>
   * Before this, "no labels" was represented by a type named {@code V} or {@code Vertex} - names drawn from the
   * same namespace users write labels from, so the two meanings collided. A node whose only label was genuinely
   * {@code V} matched {@code (n:V)} (the type system does not distinguish "this vertex's type is called V" from
   * "this vertex was tagged V") and then reported {@code labels(n) = []}, because {@link #getLabels} filtered the
   * name to answer the other question. Adding a label to such a node rebuilt its composite from the label set
   * {@link #getOwnLabels} computed, which the same filter had emptied, so {@code SET n:Extra} silently dropped the
   * original label instead of keeping it alongside the new one (issue #6395, the corner issue #6363 deliberately
   * left alone).
   * <p>
   * Reserved by construction rather than by convention: {@link #LABEL_SEPARATOR} already cannot appear inside a
   * single label (it is how a composite name is told apart from one), so wrapping the sentinel in it - as opposed
   * to picking an ordinary-looking word like {@code V} - means no label a query writes can ever equal this name,
   * and the filter in {@link #isBaseVertexTypeName} needs no exception for a real label happening to share it.
   * <p>
   * Also the type the imported-from-Neo4j graph's unlabelled nodes land in, and the common supertype every
   * imported label type extends (see {@code Neo4jImporter}): a shared root lets one polymorphic query reach
   * every vertex the import produced regardless of its label, which is worth keeping - the mistake was giving
   * that root a name ({@code Node}) that a real schema might also want to use as an ordinary label, and that the
   * label walk did not know to filter away from an ancestor position. Filtering this sentinel at every depth of
   * the walk, not only at the vertex's own type, is what makes a shared root safe to keep: {@code Person EXTENDS
   * ~NO_LABEL~} reports {@code ["Person"]}, not {@code ["NO_LABEL", "Person"]}.
   */
  public static final String NO_LABEL_TYPE = LABEL_SEPARATOR + "NO_LABEL" + LABEL_SEPARATOR;

  /**
   * Private constructor to prevent instantiation.
   */
  private Labels() {
  }

  /**
   * Generates composite type name from labels (deduplicated and sorted alphabetically).
   * <p>
   * Duplicate labels are automatically removed, as labels represent set membership
   * (a node either has a label or it doesn't - specifying the same label multiple
   * times is redundant). This matches Neo4j's behavior.
   * <p>
   * Examples:
   * <ul>
   *   <li>["Person"] → "Person"</li>
   *   <li>["Person", "Developer"] → "Developer~Person"</li>
   *   <li>["Developer", "Person"] → "Developer~Person" (same, sorted)</li>
   *   <li>["A", "B", "C"] → "A~B~C"</li>
   *   <li>["Person", "Kebab", "Person"] → "Kebab~Person" (duplicate removed)</li>
   *   <li>["Kebab", "Kebab"] → "Kebab" (all duplicates removed)</li>
   * </ul>
   *
   * @param labels list of label names (duplicates are ignored)
   * @return composite type name, or {@link #NO_LABEL_TYPE} if labels is null/empty
   */
  public static String getCompositeTypeName(final List<String> labels) {
    if (labels == null || labels.isEmpty())
      return NO_LABEL_TYPE;
    if (labels.size() == 1)
      return labels.get(0);

    // Use TreeSet to both deduplicate and sort alphabetically
    final Set<String> uniqueSorted = new TreeSet<>(labels);

    // After deduplication, if only one unique label, return it directly
    if (uniqueSorted.size() == 1)
      return uniqueSorted.iterator().next();

    return String.join(LABEL_SEPARATOR, uniqueSorted);
  }

  /**
   * Every label a vertex answers to: its own type name and each of its ancestors', sorted alphabetically, with the
   * synthetic composite names and {@link #NO_LABEL_TYPE} left out. A node whose own type is the sentinel carries
   * no label at all and answers with an empty list.
   * <p>
   * The set this returns is exactly the set {@link #hasLabel} says yes to, which is the invariant Cypher promises and
   * the one this used to break (issue #6363): the rule was "supertypes are the labels, unless there are none", written
   * for the {@code A~B} composite - whose own name is an implementation detail and whose supertypes really are its
   * labels - and applied to every other shape as well. A vertex of a type declared {@code Manager EXTENDS Employee}
   * reported {@code [Employee]}, missing the very label {@code MATCH (n:Manager)} had just matched it by, and a type
   * extending a composite reported the composite's synthetic name instead of the two labels it encodes.
   * <p>
   * A composite name never leaves this method: it is an encoding of the labels below it, so the walk goes through it
   * to its supertypes rather than reporting it. Which types those are is decided structurally, by
   * {@link #isLabelComposite} - a type somebody created whose name merely contains the separator keeps its name and
   * is a label like any other.
   *
   * @param vertex the vertex to get labels from
   *
   * @return the vertex's labels, sorted alphabetically, empty for an unlabelled node
   */
  public static List<String> getLabels(final Vertex vertex) {
    // A virtual node (create.vNode, meta.graph) has no schema type: its labels are its own list
    if (vertex instanceof VirtualVertex virtual)
      return virtual.getLabels();
    return getLabels(vertex.getType());
  }

  /**
   * Type-level form of {@link #getLabels(Vertex)}.
   */
  public static List<String> getLabels(final DocumentType type) {
    final String typeName = type.getName();

    // A vertex created without labels lands in NO_LABEL_TYPE, and in Cypher an unlabelled node has an empty
    // label list.
    if (isBaseVertexTypeName(typeName))
      return List.of();

    final List<DocumentType> superTypes = type.getSuperTypes();
    // The overwhelmingly common case - a vertex of an ordinary type that extends nothing - answers without
    // allocating a set.
    if (superTypes.isEmpty())
      return List.of(typeName);

    final Set<String> labels = new TreeSet<>();
    collectLabels(type, labels, new HashSet<>());
    return List.copyOf(labels);
  }

  /**
   * Adds {@code type}'s label to {@code out} unless the type is a synthetic composite or the sentinel, then
   * recurses into its supertypes.
   * <p>
   * Unlike {@code V}/{@code Vertex} before issue #6395, {@link #NO_LABEL_TYPE} is filtered at every depth, not
   * only at the vertex's own type: it is reserved by construction (its name can never be a real label, see the
   * field's own javadoc), so there is no ordinary-label reading to preserve for it the way there was for a
   * genuine supertype named {@code V} - the openCypher TCK writes exactly that in {@code (b:U:V:W:X:Y:Z)}, and
   * with {@code V} no longer a sentinel it is reported like any other label.
   */
  private static void collectLabels(final DocumentType type, final Set<String> out, final Set<String> visited) {
    // A type reached through more than one path is read once: what it adds is the same on every one of them
    if (!visited.add(type.getName()))
      return;
    final List<DocumentType> superTypes = type.getSuperTypes();
    if (isBaseVertexTypeName(type.getName())) {
      // The sentinel is never a label, however deep in the hierarchy it appears - unlike V/Vertex before it, it
      // is not a name a query can ever have written, so there is no ordinary-label reading to preserve here the
      // way there is one for a genuine supertype named V (issue #6395). Recurse past it rather than stopping: a
      // type that extends it may still extend something else worth reporting.
      for (int i = 0; i < superTypes.size(); i++)
        collectLabels(superTypes.get(i), out, visited);
      return;
    }
    if (!isLabelComposite(type, superTypes))
      out.add(type.getName());
    for (int i = 0; i < superTypes.size(); i++)
      collectLabels(superTypes.get(i), out, visited);
  }

  /**
   * The labels a relabelling has to carry over, which is not the same question as {@link #getLabels}: an inherited
   * label comes back on its own through the type hierarchy, so naming it again in the new composite would flatten the
   * hierarchy instead of extending it.
   * <p>
   * For a vertex of type {@code Manager EXTENDS Employee} this is {@code [Manager]}, so {@code SET n:Extra} builds
   * {@code Extra~Manager} extending both - the vertex stays a {@code Manager} and therefore stays an {@code Employee}
   * too. Deriving the composite from the full label set instead would have built {@code Employee~Extra} and dropped
   * the subtype, which is what issue #6363 reports. For a composite the answer is the labels it encodes, reached
   * through its supertypes exactly as before, and a type that only looks like one by name keeps its name.
   *
   * @param vertex the vertex about to be relabelled
   *
   * @return the minimal label set that reproduces the vertex's current type, sorted alphabetically
   */
  public static List<String> getOwnLabels(final Vertex vertex) {
    return getOwnLabels(vertex.getType());
  }

  /** The own labels a vertex of {@code type} carries: see {@link #getOwnLabels(Vertex)}. */
  public static List<String> getOwnLabels(final DocumentType type) {
    final String typeName = type.getName();

    if (isBaseVertexTypeName(typeName))
      return List.of();
    if (!isLabelComposite(type, type.getSuperTypes()))
      return List.of(typeName);

    final Set<String> labels = new TreeSet<>();
    collectOwnLabels(type, labels, new HashSet<>());
    return List.copyOf(labels);
  }

  /**
   * Walks down through composite types only: an ordinary type stops the walk and contributes its own name, because
   * its ancestors are reached from it and do not have to be listed alongside it.
   */
  private static void collectOwnLabels(final DocumentType type, final Set<String> out, final Set<String> visited) {
    // A type reached through more than one path is read once: what it adds is the same on every one of them
    if (!visited.add(type.getName()))
      return;
    final List<DocumentType> superTypes = type.getSuperTypes();
    if (isBaseVertexTypeName(type.getName())) {
      // Symmetric with collectLabels: a composite that happens to inherit the sentinel through one of its own
      // supertypes (the Neo4j importer's shared root, reached through a label type) must not have it show
      // through a relabelling's own-label set either.
      for (int i = 0; i < superTypes.size(); i++)
        collectOwnLabels(superTypes.get(i), out, visited);
      return;
    }
    if (!isLabelComposite(type, superTypes)) {
      out.add(type.getName());
      return;
    }
    for (int i = 0; i < superTypes.size(); i++)
      collectOwnLabels(superTypes.get(i), out, visited);
  }

  /**
   * Whether a type is one this class built to carry several labels, as opposed to a type somebody created whose name
   * merely contains the separator.
   * <p>
   * Asked structurally rather than by name: a composite's name is exactly the deduplicated, sorted, separator-joined
   * names of its own supertypes, which is what {@link #ensureCompositeType} writes and what nothing else produces.
   * The name alone cannot answer it - {@code isCompositeTypeName} is a heuristic, and under it a user type called
   * {@code a~b} that extends anything would have had its own name dropped from both the label list and, worse, from
   * the set a relabelling rebuilds the type out of.
   *
   * @param type       the type to classify
   * @param superTypes {@code type}'s direct supertypes, passed in because every caller already has them
   *
   * @return true when the type is a label composite and its name is therefore an encoding, not a label
   */
  private static boolean isLabelComposite(final DocumentType type, final List<DocumentType> superTypes) {
    // A composite always encodes at least two labels: one label is the type itself, never a composite.
    if (superTypes.size() < 2 || !isCompositeTypeName(type.getName()))
      return false;
    final List<String> superTypeNames = new ArrayList<>(superTypes.size());
    for (int i = 0; i < superTypes.size(); i++)
      superTypeNames.add(superTypes.get(i).getName());
    return type.getName().equals(getCompositeTypeName(superTypeNames));
  }

  /**
   * Whether a type name is {@link #NO_LABEL_TYPE}, the type a node lands in when it carries no label at all: such
   * a node is a Cypher node with an empty label list.
   */
  private static boolean isBaseVertexTypeName(final String typeName) {
    return NO_LABEL_TYPE.equals(typeName);
  }

  /**
   * The labels a vertex keeps after a {@code REMOVE n:A:B}, expressed the way {@link #ensureCompositeType} wants
   * them: the most specific of the labels the vertex still answers to, with every label one of those already
   * implies left out.
   * <p>
   * The set has to be computed from the FULL label set ({@link #getLabels}) and not from the own-label set, which
   * is what issue #6843 reports: for a vertex of a type declared {@code Cust_Agent EXTENDS Entity}, the own labels
   * are {@code [Cust_Agent]} alone, so removing {@code Cust_Agent} left nothing behind and the vertex was moved to
   * {@link #NO_LABEL_TYPE} - losing {@code Entity}, a label the removal never named and one the node kept
   * answering to a moment earlier. Starting from every label it answers to keeps {@code Entity} in the picture.
   * <p>
   * Reducing that set back to its most specific members is what keeps the hierarchy intact, and is the reason the
   * own-label set was used in the first place (issue #6363): a vertex of type {@code Extra~Manager}, with
   * {@code Manager EXTENDS Employee}, answers to {@code [Employee, Extra, Manager]}, and rebuilding its type from
   * all three after {@code REMOVE n:Extra} would build {@code Employee~Manager} - a type extending both, which
   * flattens the very {@code EXTENDS} it was supposed to preserve. {@code Manager} already implies
   * {@code Employee}, so {@code Employee} is dropped and the vertex simply becomes a {@code Manager} again.
   * <p>
   * With nothing removed, this returns exactly {@link #getOwnLabels}, which is what makes a {@code REMOVE} of a
   * label the vertex does not carry leave its type untouched.
   *
   * @param schema         the database schema
   * @param vertex         the vertex the labels are being taken from
   * @param labelsToRemove the labels named by the clause
   *
   * @return the minimal label set to rebuild the vertex's type from, sorted alphabetically, possibly empty
   */
  public static List<String> remainingLabels(final Schema schema, final Vertex vertex, final List<String> labelsToRemove) {
    final List<String> candidates = new ArrayList<>(getLabels(vertex));
    candidates.removeAll(labelsToRemove);
    if (candidates.size() < 2)
      return candidates;

    // Keep a label only when no other surviving label already implies it: an implied one is reached through its
    // subtype and naming it alongside would extend both instead of only the subtype.
    final List<String> minimal = new ArrayList<>(candidates.size());
    for (int i = 0; i < candidates.size(); i++) {
      final String label = candidates.get(i);
      boolean implied = false;
      for (int j = 0; j < candidates.size() && !implied; j++) {
        if (i == j)
          continue;
        final DocumentType other = schema.getTypeOrNull(candidates.get(j));
        // The second half of the condition is unreachable on any schema the engine can build: two DISTINCT
        // candidate names (the set comes from a TreeSet, so there are no repeats) that are each other's instance
        // require a cycle in the type hierarchy, which the schema refuses to create. It is kept as a guard rather
        // than as live logic - without it a cycle would mark both members implied and drop them BOTH, silently
        // costing the vertex a label it still answers to, which is the exact failure this method exists to stop.
        // The index comparison breaks such a tie so that exactly one of the pair survives.
        if (other != null && other.instanceOf(label) && (!isImpliedBy(schema, label, candidates.get(j)) || j < i))
          implied = true;
      }
      if (!implied)
        minimal.add(label);
    }
    return minimal;
  }

  private static boolean isImpliedBy(final Schema schema, final String label, final String other) {
    final DocumentType type = schema.getTypeOrNull(label);
    return type != null && type.instanceOf(other);
  }

  /**
   * Whether a label is still carried by a set of labels, which is what decides if a {@code REMOVE n:Label} can be
   * honoured: an inherited label cannot be taken away on its own, because every type answering to the subtype that
   * implies it answers to it too (issue #6363).
   *
   * @param schema          the database schema
   * @param remainingLabels the labels the vertex would keep
   * @param label           the label being taken away
   *
   * @return true when one of the remaining labels names a type that is still an instance of {@code label}
   */
  public static boolean impliedBy(final Schema schema, final List<String> remainingLabels, final String label) {
    for (int i = 0; i < remainingLabels.size(); i++) {
      final DocumentType type = schema.getTypeOrNull(remainingLabels.get(i));
      if (type != null && type.instanceOf(label))
        return true;
    }
    return false;
  }

  /**
   * Checks if a vertex has a specific label.
   * <p>
   * Uses type inheritance (instanceOf) for checking, so a vertex with
   * composite type Developer~Person will return true for both "Developer"
   * and "Person" labels.
   *
   * @param vertex the vertex to check
   * @param label  the label to look for
   * @return true if the vertex has the specified label
   */
  public static boolean hasLabel(final Vertex vertex, final String label) {
    if (vertex instanceof VirtualVertex virtual)
      return virtual.getLabels().contains(label);
    if (vertex instanceof LinkedVertex)
      checkReadableWhereLinked(vertex, List.of(label));
    return vertex.getType().instanceOf(label);
  }

  /**
   * Checks a vertex against a pattern's label list, with the meaning the pattern gave it: a disjunction
   * {@code (n:A|B)} is satisfied by any one of the labels, a conjunction {@code (n:A:B)} by all of them, and an
   * empty list by everything.
   * <p>
   * This is the one place that knows what a disjunction means for a matched record. Every step that has to decide
   * whether a vertex satisfies a node pattern routes through it - the anchor of a pattern, the far endpoint of a
   * single hop, and the end of a variable-length path - because they used to decide it separately and disagreed:
   * before issue #6338 a disjunction written on a node a relationship expands into ANDed its alternatives and so
   * rejected every row, silently, while the same disjunction on the anchor matched.
   *
   * @param vertex      the vertex to test
   * @param labels      the labels written on the pattern (already resolved, dynamic labels included)
   * @param disjunction whether the labels were written as alternatives ({@code A|B}) rather than as a conjunction
   *
   * @return true when the vertex satisfies the label constraint
   */
  public static boolean matches(final Vertex vertex, final List<String> labels, final boolean disjunction) {
    if (vertex instanceof VirtualVertex virtual) {
      if (labels == null || labels.isEmpty())
        return true;
      final List<String> own = virtual.getLabels();
      if (!disjunction)
        return own.containsAll(labels);
      for (int i = 0; i < labels.size(); i++)
        if (own.contains(labels.get(i)))
          return true;
      return false;
    }
    if (vertex instanceof LinkedVertex)
      checkReadableWhereLinked(vertex, labels);
    return matches(vertex.getType(), labels, disjunction);
  }

  /**
   * Refuses the caller who may not read one of the labels in the database of a linked vertex, whether the vertex carries it or not, as the
   * scan of a label of this database does.
   */
  private static void checkReadableWhereLinked(final Vertex vertex, final List<String> labels) {
    if (labels != null && !labels.isEmpty())
      DatabaseLinks.typeOf(vertex.getDatabase(), vertex.getIdentity(), labels);
  }

  /**
   * Type-level form of {@link #matches(Vertex, List, boolean)}, for the paths that resolve a record's type from its
   * bucket id and must not pay for loading the record.
   */
  public static boolean matches(final DocumentType type, final List<String> labels, final boolean disjunction) {
    if (labels == null || labels.isEmpty())
      return true;
    if (type == null)
      return false;
    if (disjunction) {
      for (int i = 0; i < labels.size(); i++)
        if (type.instanceOf(labels.get(i)))
          return true;
      return false;
    }
    for (int i = 0; i < labels.size(); i++)
      if (!type.instanceOf(labels.get(i)))
        return false;
    return true;
  }

  /**
   * Whether an index resolved for {@code label} can hand back records that do not carry it: true exactly when the
   * index is declared on a supertype. An inherited index is a single logical index over the whole hierarchy - the
   * schema gives it a sub-index for every bucket of every subtype - so a seek on it from a child type also walks
   * the parent's own records and every sibling child's, and has to filter them out. That filter is what the SQL
   * plan for the same query spells as {@code FILTER ITEMS BY TYPE} (issue #7021).
   * <p>
   * A seek on the type's own index needs no filter, which is why this is asked before wrapping a cursor rather
   * than filtering unconditionally.
   */
  public static boolean isInheritedIndex(final Index index, final String label) {
    return index != null && label != null && !label.equals(index.getTypeName());
  }

  /**
   * Whether the record {@code identifiable} names carries {@code label}, answered from the bucket its RID names
   * so a record of another type in the hierarchy is rejected without ever being loaded. This is the row-level
   * form of the filter an inherited-index seek owes (see {@link #isInheritedIndex}); a cursor that can be walked
   * as a plain iterator gets it applied by {@link #filterByLabel} instead.
   */
  public static boolean carriesLabel(final Schema schema, final Identifiable identifiable, final String label) {
    final DocumentType type = schema.getTypeByBucketId(identifiable.getIdentity().getBucketId());
    return type != null && type.instanceOf(label);
  }

  /**
   * Filters an index cursor down to the records that carry {@code label}, for the seeks that read an inherited
   * index (see {@link #isInheritedIndex}).
   * <p>
   * The wrapper is a plain {@link Iterator}, so it does NOT forward {@code close()} to a source that has one.
   * That is safe for its callers, which all wrap a full-key {@code Database.lookupByKey()} - an already-drained
   * collection holding no file open - but it is the thing to fix first if this is ever pointed at a live range
   * cursor, which does hold its file's retire guard until closed (issue #5635).
   */
  public static Iterator<Identifiable> filterByLabel(final Iterator<Identifiable> source, final Database database,
      final String label) {
    final Schema schema = database.getSchema();
    return new Iterator<>() {
      private Identifiable next = advance();

      private Identifiable advance() {
        while (source.hasNext()) {
          final Identifiable candidate = source.next();
          if (carriesLabel(schema, candidate, label))
            return candidate;
        }
        return null;
      }

      @Override
      public boolean hasNext() {
        return next != null;
      }

      @Override
      public Identifiable next() {
        if (next == null)
          throw new NoSuchElementException();
        final Identifiable current = next;
        next = advance();
        return current;
      }
    };
  }

  /**
   * Whether the schema can still produce a record satisfying the label constraint, used to skip work rather than to
   * decide a row: a conjunction needs every label to name an existing type, a disjunction only needs one of them.
   * An alternative naming a type nobody ever created is an alternative that matches nothing, not a filter that
   * rejects everything (issue #6338).
   */
  public static boolean canMatchInSchema(final Schema schema, final List<String> labels, final boolean disjunction) {
    if (labels == null || labels.isEmpty() || DatabaseLinks.hasLinks(schema))
      return true;
    if (disjunction) {
      for (int i = 0; i < labels.size(); i++)
        if (schema.existsType(labels.get(i)))
          return true;
      return false;
    }
    for (int i = 0; i < labels.size(); i++)
      if (!schema.existsType(labels.get(i)))
        return false;
    return true;
  }

  /**
   * Whether no vertex can satisfy both label sets, as the schema proves it: no type carries a label of each.
   * <p>
   * The answer is a proof and not a filter: the caller concludes from it that two hops cannot be the same relationship, so a wrong
   * "yes" drops or repeats matches (issue #6322). {@code (a:A:B)} requires both labels, so one of them disjoint from one the other set
   * requires is enough. {@code (a:A|B)} requires either, so every alternative has to be disjoint. An empty set, or a label the
   * schema does not have, proves nothing.
   *
   * @param disjunction1 whether {@code labels1} were written as alternatives ({@code A|B}) rather than as a conjunction
   * @param disjunction2 the same for {@code labels2}
   */
  public static boolean areDisjoint(final Schema schema, final List<String> labels1, final boolean disjunction1,
      final List<String> labels2, final boolean disjunction2) {
    if (labels1.isEmpty() || labels2.isEmpty())
      return false;
    if (disjunction1 && labels1.size() > 1) {
      for (final String alternative : labels1)
        if (!areDisjoint(schema, List.of(alternative), false, labels2, disjunction2))
          return false;
      return true;
    }
    if (disjunction2 && labels2.size() > 1) {
      for (final String alternative : labels2)
        if (!areDisjoint(schema, labels1, false, List.of(alternative), false))
          return false;
      return true;
    }
    for (final String label1 : labels1)
      for (final String label2 : labels2)
        if (areTypesDisjoint(schema, label1, label2))
          return true;
    return false;
  }

  /**
   * Whether no record can be of both types, vertex or edge types alike: neither extends the other, and no type extends both. False
   * when the schema has not got one of them.
   */
  public static boolean areTypesDisjoint(final Schema schema, final String name1, final String name2) {
    if (name1.equals(name2))
      return false;
    final DocumentType type1 = schema.getTypeOrNull(name1);
    final DocumentType type2 = schema.getTypeOrNull(name2);
    if (type1 == null || type2 == null || type1.instanceOf(name2) || type2.instanceOf(name1))
      return false;
    for (final DocumentType type : schema.getTypes())
      if (type.instanceOf(name1) && type.instanceOf(name2))
        return false;
    return true;
  }

  /**
   * The vertex types whose records can satisfy a node pattern's label constraint: every declared vertex type
   * {@link #matches(DocumentType, List, boolean)} accepts, so a disjunction {@code (n:A|B)} selects the types of
   * <b>both</b> alternatives and a conjunction {@code (n:A:B)} only the types carrying all of them. An empty label
   * list selects every vertex type.
   * <p>
   * This is the scan-side companion of {@code matches}: deciding a row and deciding what to scan have to say the
   * same thing about a disjunction, and when they did not, an unbound start node scanned only the first
   * alternative's type and the alternatives after it silently went missing from the answer (issue #6352).
   * <p>
   * The returned types are meant to be iterated <b>non-polymorphically</b>: the list already contains every matching
   * subtype, so a polymorphic scan of each would visit a subtype once per matching ancestor.
   * <p>
   * The cost model sums its estimate over this same list, so what a disjunction anchor is costed at and what it
   * actually visits stay the same set (issue #6363).
   *
   * @param schema      the database schema
   * @param labels      the labels written on the pattern (already resolved, dynamic labels included)
   * @param disjunction whether the labels were written as alternatives ({@code A|B}) rather than as a conjunction
   *
   * @return the vertex types to scan, empty when nothing in the schema can match
   */
  public static List<DocumentType> matchingVertexTypes(final Schema schema, final List<String> labels,
      final boolean disjunction) {
    final Collection<? extends DocumentType> allTypes = schema.getTypes();
    final List<DocumentType> matching = new ArrayList<>(allTypes.size());
    for (final DocumentType type : allTypes)
      if (type instanceof VertexType && matches(type, labels, disjunction))
        matching.add(type);
    return matching;
  }

  /**
   * Walks every vertex that can satisfy a node pattern's label constraint, in one lazy pass and without visiting a
   * vertex twice, over the types {@code matchingVertexTypes} selects.
   * <p>
   * A single label is served by one polymorphic scan of that type, which is the same set of records at the price of
   * one schema lookup instead of a walk of the whole type list.
   *
   * @param database    the database to scan
   * @param labels      the labels written on the pattern (already resolved, dynamic labels included)
   * @param disjunction whether the labels were written as alternatives ({@code A|B}) rather than as a conjunction
   *
   * @return an iterator over the candidate vertices, empty when nothing in the schema can match
   */
  public static Iterator<Record> iterateMatchingVertices(final Database database, final List<String> labels,
      final boolean disjunction) {
    final Schema schema = database.getSchema();

    if (labels != null && labels.size() == 1) {
      final String label = labels.get(0);
      // A type name that names an edge or document type is not a label: labels and relationship types are separate
      // namespaces in Cypher, so such a pattern matches no node rather than yielding records that are not vertices.
      final DocumentType type = schema.getTypeOrNull(label);
      if (!(type instanceof VertexType)) {
        // ...except a time-series type, whose samples a query asking for them would silently never see (issue #10440)
        requireNotTimeSeriesType(type, "label");
        return Collections.emptyIterator();
      }
      return database.iterateType(label, true);
    }

    final List<DocumentType> types = matchingVertexTypes(schema, labels, disjunction);
    if (types.isEmpty())
      return Collections.emptyIterator();
    if (types.size() == 1)
      return database.iterateType(types.get(0).getName(), false);
    return new ChainedTypeIterator(database, types);
  }

  /**
   * Refuses a node label or relationship type that names a TIMESERIES type (issue #10440). Time-series samples are
   * stored in their own engine, not as records of the type's buckets, and they are neither vertices nor edges, so a
   * pattern naming the type can match nothing. Answering that as zero rows reads as "there is no data", while SQL
   * over the same type returns the samples, so the pattern is an error instead.
   *
   * @param type the type the name resolves to, or {@code null} when it names none
   * @param kind {@code "label"} or {@code "relationship type"}, for the message
   *
   * @throws CommandSemanticException when {@code type} is a time-series type
   */
  public static void requireNotTimeSeriesType(final DocumentType type, final String kind) {
    if (type instanceof TimeSeriesType)
      throw new CommandSemanticException("Cypher cannot match the " + kind + " '" + type.getName() + "', a TIMESERIES type: "
          + "time-series samples are neither nodes nor relationships. Query it with SQL (SELECT FROM `" + type.getName()
          + "`) or PromQL instead");
  }

  /**
   * Walks a list of types one after the other, opening each type's iterator only when the previous one is drained.
   */
  private static final class ChainedTypeIterator implements Iterator<Record>, ScanPressureReporter {
    private final Database           database;
    private final List<DocumentType> types;
    private       int                nextType = 0;
    private       Iterator<Record>   current  = Collections.emptyIterator();
    // The batches the types already drained read under memory pressure
    private       long               shrunk   = 0;

    private ChainedTypeIterator(final Database database, final List<DocumentType> types) {
      this.database = database;
      this.types = types;
    }

    @Override
    public boolean hasNext() {
      while (!current.hasNext() && nextType < types.size()) {
        shrunk = getBudgetShrunkBatches();
        current = database.iterateType(types.get(nextType++).getName(), false);
      }
      return current.hasNext();
    }

    @Override
    public long getBudgetShrunkBatches() {
      return current instanceof ScanPressureReporter reporter ? shrunk + reporter.getBudgetShrunkBatches() : shrunk;
    }

    @Override
    public void releaseReadAhead() {
      if (current instanceof ScanPressureReporter reporter)
        reporter.releaseReadAhead();
    }

    @Override
    public Record next() {
      if (!hasNext())
        throw new NoSuchElementException();
      return current.next();
    }
  }

  /**
   * Appends the label(s) a Cypher 25 dynamic label expression evaluated to on a READ path - a pattern
   * {@code (n:$(expr))}, a relationship type {@code [:$(expr)]}, a predicate {@code n:$(expr)}. Every read consumer resolves
   * through here so a dynamic label means the same thing to all of them (issue #11776).
   * <p>
   * The value must be a {@code STRING NOT NULL} (one label) or a {@code LIST<STRING NOT NULL> NOT NULL} (that many labels,
   * none for an empty list), as the Cypher manual states and Neo4j enforces. Anything else is a type error (issue #12338):
   * {@code null} used to add no label, so a missing {@code $label} parameter turned {@code MATCH (n:$($label))} into a match of
   * the whole graph (and a {@code DELETE} after it into a delete of it), and any other value was {@code toString()}-ed into a
   * label name. The NAME is not validated: a label nobody carries matches nothing, which is the answer (see
   * {@link #appendDynamicLabels} for the write side, which also checks that a type can be created under it).
   *
   * @param target the list to append to
   * @param value  the value the dynamic label expression evaluated to
   *
   * @return false when the value is an empty list, which appends nothing: an operand of a disjunction that is the empty
   * conjunction, true for every element, so the disjunction places no constraint at all
   *
   * @throws TypeMismatchException when the value is not a string or a list of strings
   */
  public static boolean appendDynamicMatchLabels(final List<String> target, final Object value) {
    if (value instanceof String label)
      return target.add(label);
    final int before = target.size();
    if (value instanceof Iterable<?> iterable) {
      for (final Object item : iterable)
        target.add(requireDynamicMatchLabel(item));
    } else if (value instanceof Object[] array) {
      for (final Object item : array)
        target.add(requireDynamicMatchLabel(item));
    } else
      throw dynamicMatchLabelTypeError(value, false);
    return target.size() > before;
  }

  /**
   * Whether an element of {@code type} satisfies a dynamic label that evaluated to {@code value}: {@code $all(expr)} (the
   * same as {@code $(expr)}) when {@code any} is false, {@code $any(expr)} when it is true. The value is checked as
   * {@link #appendDynamicMatchLabels} checks it, every element of a list included, without building the label list: a
   * per-row label predicate asks this for every element it filters. {@code $all} of an empty list holds and {@code $any} of
   * one does not, as in Neo4j.
   *
   * @throws TypeMismatchException when the value is not a string or a list of strings
   */
  public static boolean matchesDynamicLabels(final DocumentType type, final Object value, final boolean any) {
    if (value instanceof String label)
      return type.instanceOf(label);
    // the answer stays !any until one label decides it, and every element is still type-checked after that
    boolean result = !any;
    if (value instanceof Iterable<?> iterable) {
      for (final Object item : iterable)
        if (type.instanceOf(requireDynamicMatchLabel(item)) == any)
          result = any;
    } else if (value instanceof Object[] array) {
      for (final Object item : array)
        if (type.instanceOf(requireDynamicMatchLabel(item)) == any)
          result = any;
    } else
      throw dynamicMatchLabelTypeError(value, false);
    return result;
  }

  /**
   * The same read as {@link #matchesDynamicLabels(DocumentType, Object, boolean)} for an element that has no schema type
   * and carries exactly the labels {@code own}: a virtual node or relationship (issue #12109).
   *
   * @throws TypeMismatchException when the value is not a string or a list of strings
   */
  public static boolean matchesDynamicLabels(final Collection<String> own, final Object value, final boolean any) {
    if (value instanceof String label)
      return own.contains(label);
    boolean result = !any;
    if (value instanceof Iterable<?> iterable) {
      for (final Object item : iterable)
        if (own.contains(requireDynamicMatchLabel(item)) == any)
          result = any;
    } else if (value instanceof Object[] array) {
      for (final Object item : array)
        if (own.contains(requireDynamicMatchLabel(item)) == any)
          result = any;
    } else
      throw dynamicMatchLabelTypeError(value, false);
    return result;
  }

  private static String requireDynamicMatchLabel(final Object item) {
    if (item instanceof String label)
      return label;
    throw dynamicMatchLabelTypeError(item, true);
  }

  private static TypeMismatchException dynamicMatchLabelTypeError(final Object offender, final boolean listElement) {
    final String kind = offender == null ? "null" : offender.getClass().getSimpleName() + " (" + offender + ")";
    return new TypeMismatchException("TypeError: a dynamic label or relationship type $(...) must evaluate to a STRING or a "
        + "LIST<STRING> with no null element, but " + (listElement ? "the list contains " : "it evaluated to ") + kind);
  }

  /**
   * Appends the label(s) a Cypher 25 dynamic label expression - {@code SET n:$(expr)}, {@code REMOVE n:$(expr)} -
   * evaluated to, validating each one as a name a type can actually be created under.
   * <p>
   * The contract on the value follows Neo4j: a string is one label, a list (or array) of strings is that many
   * labels. {@code null}, or a {@code null} entry of a list, is refused as anything else is, rather than contributing nothing: a
   * missing {@code $label} parameter would otherwise create an unlabelled node, set nothing, and make {@code MERGE (n:$($label)
   * {id: 5})} match a node of any label (issue #13983); the read paths refuse it since #12338.
   * <p>
   * The write clauses validate where the read clauses ({@code MatchNodeStep} and friends) deliberately do not:
   * a nonsense label in a pattern matches nothing and is harmless, whereas the same value on a write path becomes
   * a <i>vertex type</i>. Issue #7059 is what happens without the check - the source text {@code $(node.labels)}
   * was itself turned into a type, and the schema corruption only surfaced when a client read those nodes back.
   * {@code toString()}-ing a number or a map into a type name would land in exactly the same place, so the value
   * has to be a usable label or the statement fails.
   *
   * @param target the list to append to
   * @param value  the value the dynamic label expression evaluated to
   * @param clause the clause name to name in the error message, e.g. {@code "SET"}
   *
   * @throws CommandSemanticException when the value, or an entry of it, cannot be used as a label
   */
  public static void appendDynamicLabels(final List<String> target, final Object value, final String clause) {
    if (value instanceof Iterable<?> iterable) {
      for (final Object item : iterable)
        target.add(requireUsableLabel(item, clause));
      return;
    }

    if (value instanceof Object[] array) {
      for (final Object item : array)
        target.add(requireUsableLabel(item, clause));
      return;
    }

    target.add(requireUsableLabel(value, clause));
  }

  private static String requireUsableLabel(final Object value, final String clause) {
    if (value == null)
      throw new CommandSemanticException("A dynamic label expression in " + clause + " must evaluate to a string or a "
          + "list of strings, but it evaluated to null");
    if (!(value instanceof String label))
      throw new CommandSemanticException("A dynamic label expression in " + clause + " must evaluate to a string or a "
          + "list of strings, but it evaluated to " + value.getClass().getSimpleName() + " (" + value + ")");
    return requireUsableLabelName(label, "a dynamic label expression in " + clause);
  }

  /**
   * Refuses a label that cannot be used as the name of a vertex type, naming {@code source} so the message says
   * where the label came from.
   * <p>
   * Two names are unusable. A blank one is not a type name at all. A name containing {@link #LABEL_SEPARATOR} is
   * worse than unusable: that character is how {@link #ensureCompositeType} encodes the boundary between the
   * labels of a composite type, so a label carrying it makes two different label sets compute the same type name -
   * {@code [A~B, C]} and {@code [A, B~C]} both produce {@code A~B~C} - and a write under one of them silently
   * matches a node created under the other. The composite then collects both spellings as supertypes, and
   * {@link #getLabels} stops recognising the type as the composite of its own supertype set and reports the
   * synthetic name itself (issue #8100).
   * <p>
   * This is the shared half of the check {@link #appendDynamicLabels} has applied to {@code SET n:$(expr)} since
   * issue #7059; {@code ensureCompositeType} applies it to every other write path, and {@code merge.node} applies
   * it to its own arguments before it computes a type name from them.
   *
   * @param label  the label to check
   * @param source a noun phrase naming where the label came from, read as the subject of "... produced it", e.g.
   *               {@code "a label passed to merge.node()"}
   *
   * @return {@code label}, when it is usable
   *
   * @throws CommandSemanticException when the label is blank or contains {@link #LABEL_SEPARATOR}
   */
  public static String requireUsableLabelName(final String label, final String source) {
    requireNonBlankLabelName(label, source);
    if (NO_LABEL_TYPE.equals(label))
      throw reservedSentinelLabel();
    if (label.contains(LABEL_SEPARATOR))
      throw new CommandSemanticException("'" + label + "' cannot be used as a label - " + source + " produced it - "
          + "because '" + LABEL_SEPARATOR + "' is reserved as the separator between the labels of a composite type "
          + "and cannot appear inside a single label");
    return label;
  }

  /**
   * Applies {@link #requireUsableLabelName} to every label a statement is about to <i>introduce</i>.
   * <p>
   * The distinction is the whole point of validating here rather than inside {@link #ensureCompositeType}. That
   * method is handed the vertex's resulting label set, which on a relabelling includes the labels it already
   * carries, and a type somebody created under a name containing {@link #LABEL_SEPARATOR} - {@code CREATE VERTEX
   * TYPE `a~b`} in SQL - is a label a vertex may legitimately already answer to, which openCypher has to keep
   * reading and relabelling (issue #6363). Refusing it there would have moved such a vertex out of its own type on
   * the next {@code SET}. Only a label the statement is adding is refused.
   *
   * @param labels the labels the statement writes
   * @param source a noun phrase naming the clause, e.g. {@code "a label in CREATE"}
   *
   * @throws CommandSemanticException when any of them cannot be used as a label
   */
  public static void requireUsableLabelNames(final List<String> labels, final String source) {
    if (labels == null)
      return;
    for (int i = 0; i < labels.size(); i++)
      requireUsableLabelName(labels.get(i), source);
  }

  private static CommandSemanticException reservedSentinelLabel() {
    return new CommandSemanticException(
        "'" + NO_LABEL_TYPE + "' is a reserved type name and cannot be used as a label");
  }

  /**
   * The blank half of {@link #requireUsableLabelName}, for the one caller that has to apply the two checks at
   * different points.
   * <p>
   * {@code TypeBuilder.create()} refuses a null or empty type name but not a whitespace-only one, so such a type
   * can already exist in a database written by SQL or the Java API. The DDL auto-create in
   * {@code OpenCypherQueryEngine} therefore has to refuse a blank label before it asks whether the type exists,
   * while still applying the separator check only when it is about to create one (CodeRabbit on the #8100 PR).
   *
   * @param label  the label to check
   * @param source a noun phrase naming where the label came from, read as the subject of "... produced one"
   *
   * @return {@code label}, when it is not blank
   *
   * @throws CommandSemanticException when the label is null or blank
   */
  public static String requireNonBlankLabelName(final String label, final String source) {
    if (label == null || label.isBlank())
      throw new CommandSemanticException(
          "A blank label is not a usable type name, and " + source + " produced one");
    return label;
  }

  /**
   * Rejects a relationship (edge) type name carrying {@link #LABEL_SEPARATOR}.
   * <p>
   * ArcadeDB shares one type namespace between vertex and edge types. An edge type named e.g. {@code A~B} is
   * cosmetic on its own - an edge type is never composite, so there is no label set for it to collapse - but it
   * collides with the vertex namespace: once it exists, the composite vertex type that the ordinary label set
   * {@code [A, B]} computes can never be created, so {@code CREATE (n:A:B)} fails for good with no way to recover
   * short of dropping the edge type (issue #8118, a follow-up to the vertex-label guards in
   * {@link #requireUsableLabelName} and {@link #requireUsableLabel}).
   * <p>
   * Callers apply this only on the path that would create a brand-new type ({@code !schema.existsType(...)}), never
   * unconditionally, so that writing to or indexing an edge type that already exists keeps working regardless of
   * its name.
   *
   * @param relationshipType the relationship type name about to be created
   *
   * @throws CommandSemanticException if the name contains {@link #LABEL_SEPARATOR}
   */
  public static void requireUsableRelationshipTypeName(final String relationshipType) {
    if (relationshipType != null && relationshipType.contains(LABEL_SEPARATOR))
      throw new CommandSemanticException("Relationship type '" + relationshipType + "' cannot contain '"
          + LABEL_SEPARATOR + "', which is reserved as the separator between the labels of a composite vertex type "
          + "and would otherwise collide with the vertex type namespace");
  }

  /**
   * Ensures composite type exists, creating it if necessary.
   * Returns the type name to use for creating vertices.
   * <p>
   * If a single label is provided (or after deduplication only one unique label remains),
   * creates/returns that type directly. If multiple unique labels are provided,
   * ensures all base types exist and creates a composite type that extends all of them.
   * <p>
   * Duplicate labels are automatically ignored, matching Neo4j's behavior
   * (GitHub issue #3264).
   * <p>
   * A label literally equal to {@link #NO_LABEL_TYPE} is refused rather than created: {@link #LABEL_SEPARATOR}
   * makes the sentinel unwritable as one label among several (it can never survive {@link #isLabelComposite}'s
   * name match), but a single-label {@code CREATE (:`~NO_LABEL~`)} bypasses that entirely and would otherwise
   * land the vertex on the sentinel type itself - the exact {@code V}/{@code Vertex} collision this class exists
   * to close, reopened under a name a query merely has to spell correctly instead of guess (issue #6395 review).
   * A label containing {@link #LABEL_SEPARATOR} is <i>not</i> refused here, deliberately. {@code labels} is the
   * vertex's resulting label set, so on a relabelling it carries the labels the vertex already had, and a type
   * created under such a name outside openCypher - {@code CREATE VERTEX TYPE `a~b`} in SQL - has to keep being
   * readable and relabellable (issue #6363). The separator guard therefore lives at the points a statement
   * <i>introduces</i> a label: {@link #requireUsableLabelNames} in {@code CreateStep} and {@code MergeStep}, the
   * per-label check in {@code SetClauseApplier}, {@link #appendDynamicLabels} for {@code SET n:$(expr)}, and the
   * {@code merge.node} procedure's own argument validation (issue #8100).
   *
   * @param schema the database schema
   * @param labels list of labels for the vertex (duplicates are ignored)
   * @return the type name to use (composite type name if multiple unique labels)
   *
   * @throws CommandSemanticException when {@code labels} contains {@link #NO_LABEL_TYPE}
   */
  public static String ensureCompositeType(final Schema schema, final List<String> labels) {
    if (labels == null || labels.isEmpty())
      return NO_LABEL_TYPE;

    // Deduplicate and sort labels using TreeSet
    final Set<String> uniqueLabels = new TreeSet<>(labels);

    if (uniqueLabels.contains(NO_LABEL_TYPE))
      throw reservedSentinelLabel();

    // Handle single label case (including after deduplication)
    if (uniqueLabels.size() == 1) {
      final String label = uniqueLabels.iterator().next();
      schema.getOrCreateVertexType(label);
      return label;
    }

    final String compositeTypeName = String.join(LABEL_SEPARATOR, uniqueLabels);

    // ONE SCHEMA PUBLICATION FOR THE WHOLE LABEL SET (issue #10537): every label that is missing and then the composite used to be a
    // frame of their own, so CREATE (n:A:B) on two new labels shipped three schema entries under Raft, which a follower asking the
    // leader for the type in a transaction that had already written reads as somebody else's schema change. The frame is opened only
    // when something is missing: on labels that all exist and whose composite is complete this runs on every CREATE and MERGE, and
    // must not take the database write lock, nor ask for the right to change the schema, to find that out.
    if (isCompositeInPlace(schema, uniqueLabels, compositeTypeName)) {
      createCompositeType(schema, uniqueLabels, compositeTypeName);
      return compositeTypeName;
    }

    // A replica in a transaction its client opened cannot make the types itself, and a local frame would be refused before the builder
    // below could ask the leader (issue #11063): the leader makes them all in one frame, and what is left here finds them in place.
    // Asked also for a composite that exists but is incomplete, a label type missing or not linked (issue #11064): the leader completes it
    if (((DatabaseInternal) schema.getEmbedded().getDatabase()).getWrappedDatabaseInstance()
        .createMissingTypeOnTheLeader(compositeTypeName, () -> ensureLabelTypesStatement(uniqueLabels))
        && isCompositeInPlace(schema, uniqueLabels, compositeTypeName)) {
      createCompositeType(schema, uniqueLabels, compositeTypeName);
      return compositeTypeName;
    }

    // The async quiescence OUTSIDE the frame, which holds the database write lock the workers need to commit their batch: linking a
    // super type that has indexes waits for them to drain. Reentrant, so the builder inside rides on it
    try (final AsyncQuiesce asyncPaused = ((DatabaseInternal) schema.getEmbedded().getDatabase()).quiesceAsync()) {
      schema.bulkChange(() -> createCompositeType(schema, uniqueLabels, compositeTypeName));
    }

    return compositeTypeName;
  }

  /** The statement that has the leader make the types of a label set in one schema frame, see {@code SQLFunctionEnsureLabelTypes}. */
  public static String ensureLabelTypesStatement(final Set<String> uniqueLabels) {
    final StringBuilder sql = new StringBuilder("SELECT ensureLabelTypes([");
    boolean first = true;
    for (final String label : uniqueLabels) {
      if (!first)
        sql.append(", ");
      first = false;
      sql.append('\'').append(label.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")).append('\'');
    }
    return sql.append("]) AS created").toString();
  }

  /** True when every label is a type, and so is the composite, which already inherits each of them: nothing to create or link. */
  private static boolean isCompositeInPlace(final Schema schema, final Set<String> uniqueLabels, final String compositeTypeName) {
    if (!schema.existsType(compositeTypeName))
      return false;

    final DocumentType composite = schema.getType(compositeTypeName);
    for (final String label : uniqueLabels)
      if (!schema.existsType(label) || !composite.instanceOf(label))
        return false;
    return true;
  }

  private static void createCompositeType(final Schema schema, final Set<String> uniqueLabels, final String compositeTypeName) {
    // Always ensure all base types exist first, regardless of whether
    // the composite type already exists. This fixes GitHub issue #3266
    // where pre-existing composite types would prevent label type creation.
    for (final String label : uniqueLabels) {
      schema.getOrCreateVertexType(label);
    }

    // IF NOT EXISTS, whatever the schema looked like a moment ago: a type a statement needs implicitly is ensured, so another
    // writer creating the same composite concurrently is never an error for either of them (issue #10145). The builder
    // answers every case under the schema lock: missing (created extending every label), already complete (returned), and
    // created by hand without inheritance (the missing super types linked, issue #3266). The lookup below only spares a label
    // the existing type already inherits, directly or through another label, from being linked a second time (the builder
    // knows direct super types only); it decides nothing, so a type created right after it is still answered by the builder
    final DocumentType existing = schema.existsType(compositeTypeName) ? schema.getType(compositeTypeName) : null;
    var builder = schema.buildVertexType().withName(compositeTypeName).withIgnoreIfExists(true);
    for (final String label : uniqueLabels)
      if (existing == null || !existing.instanceOf(label))
        builder = builder.withSuperType(label);
    builder.create();
  }

  /**
   * Checks if a type name appears to be a composite type name.
   * <p>
   * This is a heuristic check based on the presence of the label separator (~).
   * Type names with underscores are no longer falsely detected as composite types.
   *
   * @param typeName the type name to check
   * @return true if the type name contains the label separator
   */
  public static boolean isCompositeTypeName(final String typeName) {
    return typeName != null && typeName.contains(LABEL_SEPARATOR);
  }
}
