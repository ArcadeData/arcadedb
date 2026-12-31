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
package com.arcadedb.graphql.schema;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graphql.parser.AbstractField;
import com.arcadedb.graphql.parser.Argument;
import com.arcadedb.graphql.parser.Directive;
import com.arcadedb.graphql.parser.Directives;
import com.arcadedb.graphql.parser.FieldDefinition;
import com.arcadedb.graphql.parser.ObjectTypeDefinition;
import com.arcadedb.graphql.parser.Selection;
import com.arcadedb.graphql.parser.SelectionSet;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.TimeSeriesType;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

import static com.arcadedb.schema.Property.CAT_PROPERTY;
import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class GraphQLResultSet implements ResultSet {
  /**
   * The meta-field every object type answers (spec 4.4.1, "Type Name Introspection"). Names starting with {@code __} are
   * reserved for introspection, so it is never read from a record property of the same name. See issue #8745.
   */
  private static final String TYPENAME_FIELD = "__typename";

  /**
   * The heap charged for one object of the answer beside the entries it holds: the result, its map and the slot that holds it in
   * the list or the map above it. Each entry is charged {@link HeapEstimator#HASH_ENTRY_BYTES}.
   */
  private static final int OBJECT_HEAP_BYTES = HeapEstimator.RESULT_BYTES + HeapEstimator.OBJECT_BYTES + HeapEstimator.REFERENCE_BYTES;

  /** The entries every object of the answer holds beside its fields: {@code @rid}, {@code @type} and {@code @cat}. */
  private static final int METADATA_ENTRIES = 3;

  private final GraphQLSchema        schema;
  private final GraphQLTypeRegistry  registry;
  private final ResultSet            resultSet;
  private final List<Selection>      projections;
  private final ObjectTypeDefinition returnType;

  /** The user the rows are read as, null for the one bound to the thread. A row can be computed, and checked, only when it is read. */
  private final SecurityDatabaseUser limitedUser;

  /**
   * The variable values of the operation, for the directives written in the query document. Never used for a
   * directive declared in the schema: see {@link #evaluateDirectives}.
   */
  private final Map<String, Object> variables;

  /**
   * The fragments of the query document, which the selections of every level are expanded through before they are
   * resolved: see {@link #mapBySelections}.
   */
  private final GraphQLFragments fragments;

  /**
   * The projections built for a selection list, by identity, reused for every record that list is resolved against
   * (issue #8623). What they can depend on is the outcome of the fragment type conditions evaluated while the list was
   * expanded (the {@code @skip} and {@code @include} conditions read the operation's variables, the same for every
   * record), and that outcome depends only on the schema type the list is written against and on the database type of
   * the record. So the projections are cached once for all records when every condition evaluated was decided by the
   * schema type alone, and once per database type otherwise: a document written with fragments, the default output of
   * Apollo, Relay and codegen clients, no longer expands a level again for every record.
   * <p>
   * Only a list reached through a chain of cached lists is a key: a list merged for one record only (see
   * {@link #mapBySelections}) never is, so the cache is bounded by the size of the document times the number of
   * database types, not by the number of records.
   */
  private final IdentityHashMap<List<Selection>, CachedProjections> projectionCache = new IdentityHashMap<>();

  /**
   * The projections of one selection list written against {@code parentType}: {@code shared} when they are the same for
   * every record, otherwise one entry per database type of the records met, {@code null} standing for a record that has
   * no database type.
   * <p>
   * The same list can be resolved against more than one schema type - a named fragment spread under fields of different
   * types shares its selection lists - so the entries for the other types are chained through {@code next}. Replacing
   * the entry instead made the two types evict each other on every record, and every rebuild minted new merged lists that
   * the level below then cached as new keys.
   */
  private static final class CachedProjections {
    private final ObjectTypeDefinition                            parentType;
    private final CachedProjections                               next;
    private       List<Projection>                                shared;
    private       IdentityHashMap<DocumentType, List<Projection>> byRecordType;

    private CachedProjections(final ObjectTypeDefinition parentType, final CachedProjections next) {
      this.parentType = parentType;
      this.next = next;
    }

    private CachedProjections forParentType(final ObjectTypeDefinition type) {
      for (CachedProjections entry = this; entry != null; entry = entry.next)
        if (entry.parentType == type)
          return entry;
      return null;
    }

    private List<Projection> get(final Result record) {
      if (shared != null)
        return shared;
      return byRecordType != null ? byRecordType.get(recordTypeOf(record)) : null;
    }

    private void put(final Result record, final boolean dependsOnRecord, final List<Projection> projections) {
      if (!dependsOnRecord) {
        shared = projections;
        byRecordType = null;
        return;
      }
      if (byRecordType == null)
        byRecordType = new IdentityHashMap<>(4);
      byRecordType.put(recordTypeOf(record), projections);
    }
  }

  /**
   * The type conditions of the level being expanded, evaluated against its record. One instance serves every level:
   * the expansion of a level completes, and {@link #dependsOnRecord} is read, before the level below is expanded.
   */
  private final TypeConditions typeConditions = new TypeConditions();

  /**
   * The {@code __typename} of a record by the schema type it is resolved against, then by its database type, see
   * {@link #typeNameOf}: it depends only on the two types and on the SDL, fixed for the life of the result set, so a
   * client that selects {@code __typename} everywhere (Apollo does) walks the type hierarchy once per pair of types
   * rather than once per record.
   */
  private final IdentityHashMap<ObjectTypeDefinition, IdentityHashMap<DocumentType, String>> typeNames =
      new IdentityHashMap<>(4);

  /**
   * How many times the projections of a level were built rather than taken from {@link #projectionCache}, for tests.
   */
  private long projectionBuilds;

  /**
   * The types currently being expanded from the schema by {@link #mapByReturnType}, innermost last. It guards the
   * automatic expansion against a cyclic schema (e.g. {@code Book.authors -> Author.wrote -> Book}), which would
   * otherwise recurse until the stack overflows once directives are resolved against the right type. It is only
   * touched by {@code mapByReturnType}, always in a push/pop pair, so it is empty again at the end of every
   * {@link #next()}: an explicit selection set states its own depth and is never limited by it.
   */
  private final List<ObjectTypeDefinition> expansionPath = new ArrayList<>(4);

  /**
   * What stops the work of this query when it is terminated or reaches the command timeout. The size of a document says little of
   * the work it asks for, which is the product of the aliases and fragment spreads written at each level, so the validation of the
   * document and the building of every object of the answer check it as they go.
   */
  private final WorkGuard guard;

  /**
   * The objects of the answer, counted for the row being built against the cap of elements, and charged by their estimated bytes to
   * the heap budget of the JVM until this result set is closed: the rows read so far are held by whoever reads them, a response
   * buffer for one. Neither the nesting depth of the document nor the length of a chain of fragments bounds the size of a row.
   */
  private final OperationHeapLimit heap;

  /** The objects built for the row being resolved by {@link #next()}. */
  private long rowObjects;

  /** The units of work done so far, which {@link #guard} reads to check periodically. */
  private int steps;

  /**
   * @param name        output key: the alias when present, otherwise the field name
   * @param fieldName   real field/property name to resolve, ignoring any alias
   * @param field       the field as written in the query document, carrying any inline directive
   * @param schemaField the field of the schema type this selection belongs to, carrying any schema-declared
   *                    directive. Resolved against the type of the enclosing selection, not against the top-level
   *                    query return type: see issue #6833
   * @param type        the object type this field returns, when the schema declares one
   * @param set         the sub-selections written in the query document, if any
   * @param cacheable   whether {@code set} is the same list for every record, so its projections can be cached
   * @param typeName    whether the field is the {@code __typename} meta-field, resolved from the type of the object
   *                    rather than from a property: see issue #8745
   */
  private record Projection(String name, String fieldName, AbstractField field, FieldDefinition schemaField,
                            ObjectTypeDefinition type, List<Selection> set, boolean cacheable, boolean typeName) {
  }

  /**
   * @param registry    the SDL the operation runs against, read once by the operation: every type this result set meets is resolved
   *                    against it, whatever a concurrent document declares meanwhile (#10764)
   * @param limitedUser the user to read the rows as, for the statement of a directive, or null for the one bound to the thread
   */
  GraphQLResultSet(final GraphQLSchema schema, final GraphQLTypeRegistry registry, final ResultSet resultSet,
      final List<Selection> projections, final ObjectTypeDefinition returnType, final Map<String, Object> variables,
      final GraphQLFragments fragments, final SecurityDatabaseUser limitedUser) {
    if (resultSet == null)
      throw new IllegalArgumentException("NULL resultSet");

    this.schema = schema;
    this.registry = registry;
    this.resultSet = resultSet;
    this.projections = projections;
    this.returnType = returnType;
    this.variables = variables;
    this.fragments = fragments;
    this.limitedUser = limitedUser;

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(schema.getDatabase());
    this.guard = WorkGuard.forCommandDeadline(context);
    this.heap = OperationHeapLimit.of(context, "objects", "GraphQL result");

    // VALIDATED BEFORE ANY RECORD IS READ, SO A DOCUMENT THE SPECIFICATION REJECTS IS REJECTED ALSO WHEN NO RECORD MATCHES
    if (projections != null)
      try {
        guard.check();
        checkScalarLeafs(projections, returnType, new IdentityHashMap<>());
      } catch (final RuntimeException e) {
        // the caller never receives this wrapper, so nobody else would close the result set it wraps
        resultSet.close();
        throw e;
      }
  }

  /**
   * Refuses a selection set written on a field the SDL declares as a built-in scalar (ScalarLeafs, spec 5.3.3, #10762): {@code
   * { books { name { nope } } } }} used to answer the row without the field at all. Walked over the document against the SDL, as
   * far as the SDL describes it: a field the SDL does not declare, or one of a type it does not declare, is checked against the
   * value it resolves to instead (see {@link #resolveSelection}). A fragment is followed when its type condition is the type the
   * level is written against, or names no type the SDL declares, since that is all the SDL alone can decide.
   * <p>
   * What is decided for a selection list depends only on the list and on the type it is written against, and a fragment is one list
   * for every place that spreads it: each pair is walked once, however many paths of the document reach it, so the walk is
   * proportional to the size of the document and not to the number of paths through its fragments.
   *
   * @param checked the types each selection list has been walked against, by identity of the list
   */
  private void checkScalarLeafs(final List<Selection> selections, final ObjectTypeDefinition parentType,
      final IdentityHashMap<List<Selection>, List<ObjectTypeDefinition>> checked) {
    if (parentType == null)
      return;

    final List<ObjectTypeDefinition> types = checked.computeIfAbsent(selections, k -> new ArrayList<>(1));
    for (int i = 0; i < types.size(); i++)
      if (types.get(i) == parentType)
        return;
    types.add(parentType);
    guard.checkPeriodically(++steps);

    for (final Selection selection : fragments.expand(selections,
        typeCondition -> typeCondition.equals(parentType.getName()) || !registry.isObjectType(typeCondition))) {
      final SelectionSet set = selection.getSelectionSet();
      if (set == null)
        continue;
      final FieldDefinition schemaField = parentType.getFieldDefinitionByName(selection.getFieldName());
      if (schemaField == null)
        continue;
      final String namedType = namedTypeOf(schemaField.getType());
      if (namedType != null && GraphQLSchema.isBuiltInScalar(namedType))
        throw scalarWithSelection(selection.getName(), "it is declared as " + namedType);
      checkScalarLeafs(set.getSelections(), registry.getTypeFromField(schemaField), checked);
    }
  }

  /** The named type at the bottom of the list and non-null wrappers of a field type. */
  private static String namedTypeOf(com.arcadedb.graphql.parser.Type type) {
    while (type != null) {
      if (type.getTypeName() != null)
        return type.getTypeName().getName();
      type = type.getListType() != null ? type.getListType().getType() : null;
    }
    return null;
  }

  private static CommandParsingException scalarWithSelection(final String field, final String why) {
    return new CommandParsingException(
        "GraphQL field '" + field + "' is a leaf (" + why + ") and cannot have a selection set of sub-fields");
  }

  @Override
  public boolean hasNext() {
    if (limitedUser == null)
      return resultSet.hasNext();

    final SecurityDatabaseUser previous = bind();
    try {
      return resultSet.hasNext();
    } finally {
      restore(previous);
    }
  }

  @Override
  public Result next() {
    if (limitedUser == null)
      return nextRow();

    final SecurityDatabaseUser previous = bind();
    try {
      return nextRow();
    } finally {
      restore(previous);
    }
  }

  private SecurityDatabaseUser bind() {
    return GraphQLDeclarer.bind((DatabaseInternal) schema.getDatabase(), limitedUser);
  }

  private void restore(final SecurityDatabaseUser previous) {
    GraphQLDeclarer.restore((DatabaseInternal) schema.getDatabase(), previous);
  }

  private Result nextRow() {
    guard.check();
    rowObjects = 0L;
    try {
      return projections != null ?
          mapBySelections(resultSet.next(), projections, returnType, true) :
          mapByReturnType(resultSet.next(), returnType);
    } catch (final RuntimeException e) {
      // A ROW THAT FAILS ENDS THE ANSWER: WHAT THE ROWS BEFORE IT TOOK GOES BACK TO THE BUDGET WITHOUT WAITING FOR THE CLOSE
      heap.release();
      throw e;
    }
  }

  /**
   * Counts one more object of the answer, built from {@code fields} fields, against the cap of elements for the row and against the
   * heap budget, and checks that the query may go on. Called before the object is built, so a row that passes a limit stops at the
   * object that passes it, whatever the document asks for beyond.
   */
  private void chargeObject(final int fields) {
    guard.checkPeriodically(++steps);
    heap.check(++rowObjects);
    heap.charge(OBJECT_HEAP_BYTES + (long) (fields + METADATA_ENTRIES) * HeapEstimator.HASH_ENTRY_BYTES);
  }

  private GraphQLResult mapByReturnType(final Result current, final ObjectTypeDefinition type) {
    expansionPath.add(type);
    try {
      final List<Projection> projections = new ArrayList<>(type.getFieldDefinitions().size());
      // ADD ALL THE TYPE FIELDS AUTOMATICALLY
      for (final FieldDefinition fieldDefinition : type.getFieldDefinitions()) {
        final ObjectTypeDefinition subType = registry.getTypeFromField(fieldDefinition);
        if (subType != null && isBeingExpanded(subType))
          // THE SCHEMA IS CYCLIC ON THIS FIELD: STOP THE AUTOMATIC EXPANSION HERE RATHER THAN RECURSE FOREVER.
          // ONLY A QUERY THAT ASKS FOR THE FIELD EXPLICITLY GETS IT, AND THEN AT THE DEPTH IT ASKS FOR
          continue;

        projections.add(
            new Projection(fieldDefinition.getName(), fieldDefinition.getName(), null, fieldDefinition, subType, null, false,
                false));
      }
      return mapProjections(current, projections, type);
    } finally {
      expansionPath.removeLast();
    }
  }

  /**
   * @param parentType the schema type the selections are written against - the type of the enclosing field, not the
   *                   top-level query return type, so a schema directive declared two levels deep is found (#6833)
   */
  private GraphQLResult mapBySelections(final Result current, final List<Selection> definedProjections,
      final ObjectTypeDefinition parentType, final boolean cacheable) {
    CachedProjections cached = null;
    if (cacheable) {
      final CachedProjections head = projectionCache.get(definedProjections);
      cached = head != null ? head.forParentType(parentType) : null;
      if (cached == null) {
        cached = new CachedProjections(parentType, head);
        projectionCache.put(definedProjections, cached);
      } else {
        final List<Projection> projections = cached.get(current);
        if (projections != null)
          return mapProjections(current, projections, parentType);
      }
    }

    // A FRAGMENT SPREAD OR AN INLINE FRAGMENT HAS NO FIELD NAME OF ITS OWN: IT IS REPLACED BY THE FIELDS IT SELECTS, IF
    // ITS TYPE CONDITION APPLIES TO THIS RECORD. LEFT IN, IT DROPPED THOSE FIELDS AND TURNED INTO A NULL RESPONSE KEY
    // THAT NO SERIALIZER CAN RENDER. SEE ISSUE #7770
    typeConditions.reset(current, parentType);
    final List<Selection> selections = fragments.expand(definedProjections, typeConditions);
    final boolean dependsOnRecord = typeConditions.dependsOnRecord;
    ++projectionBuilds;

    final List<Projection> projections = new ArrayList<>(selections.size());
    for (final Selection selection : selections) {
      // A selection written as `alias: field` parses into fieldWithAlias (name = the real field,
      // alias carried by Selection.getName()); an unaliased selection parses into field instead.
      final AbstractField field = selection.getAnyField();
      final String        fieldName = selection.getFieldName();
      final SelectionSet  set = selection.getSelectionSet();
      final String        responseKey = selection.getName();

      final int existing = indexOf(projections, responseKey);
      if (existing > -1) {
        // THE SAME RESPONSE KEY SELECTED TWICE, WHICH A FRAGMENT MAKES ORDINARY (`{ authors { a } ...F }` WITH
        // `F { authors { b } }`): THE SPECIFICATION MERGES THE SUB-SELECTIONS INTO ONE FIELD RATHER THAN LETTING THE
        // LAST ONE WIN. THE MERGED LIST CAN REPEAT A KEY IN TURN, WHICH THE NEXT LEVEL MERGES THE SAME WAY
        //
        // TWO SELECTIONS UNDER ONE KEY THAT DO NOT RESOLVE TO THE SAME FIELD (`a: name` AND `a: id`) ARE A VALIDATION
        // ERROR IN THE SPECIFICATION, WHICH THIS MODULE DOES NOT PERFORM: THE FIRST ONE WRITTEN IS KEPT. SO IT IS WHEN ONLY
        // ONE OF THE TWO HAS A SUB-SELECTION, THE SAME INVALID SHAPE
        final Projection first = projections.get(existing);
        if (set != null && first.set() != null) {
          final List<Selection> merged = new ArrayList<>(first.set().size() + set.getSelections().size());
          merged.addAll(first.set());
          merged.addAll(set.getSelections());
          projections.set(existing, new Projection(first.name(), first.fieldName(), first.field(), first.schemaField(),
              first.type(), merged, cacheable, first.typeName()));
        }
        continue;
      }

      final FieldDefinition schemaField = parentType != null ? parentType.getFieldDefinitionByName(fieldName) : null;
      final ObjectTypeDefinition subType = schemaField != null ? registry.getTypeFromField(schemaField) : null;

      // THE PROJECTIONS OF A CACHED LEVEL ARE BUILT ONCE PER CACHE ENTRY, SO THE LISTS THEY HOLD, A MERGED ONE INCLUDED,
      // ARE THE SAME OBJECTS FOR EVERY RECORD THAT ENTRY SERVES: THE LEVEL BELOW IS CACHED BY THEIR IDENTITY TOO
      projections.add(new Projection(responseKey, fieldName, field, schemaField, subType,
          set != null ? set.getSelections() : null, cacheable, TYPENAME_FIELD.equals(fieldName)));
    }

    if (cached != null)
      cached.put(current, dependsOnRecord, projections);

    return mapProjections(current, projections, parentType);
  }

  /**
   * The fragment type conditions of one level, against one record. Records whether any of them had to look at the
   * record, rather than being decided by the schema type the level is written against: only then can the outcome differ
   * for a record of another database type.
   */
  private final class TypeConditions implements Predicate<String> {
    private Result               current;
    private ObjectTypeDefinition parentType;
    private boolean              dependsOnRecord;

    private void reset(final Result current, final ObjectTypeDefinition parentType) {
      this.current = current;
      this.parentType = parentType;
      this.dependsOnRecord = false;
    }

    @Override
    public boolean test(final String typeCondition) {
      if (parentType != null && typeCondition.equals(parentType.getName()))
        return true;
      dependsOnRecord = true;
      return typeConditionApplies(typeCondition, recordTypeOf(current), parentType);
    }
  }

  /** The database type of the record a result wraps, or null when it wraps none (a map, a projection) or it has none. */
  private static DocumentType recordTypeOf(final Result result) {
    final Document element = result.isElement() ? result.toElement() : null;
    return element != null ? element.getType() : null;
  }

  /** @see #projectionBuilds */
  long getProjectionBuilds() {
    return projectionBuilds;
  }

  /**
   * Whether a fragment written {@code on typeCondition} applies to a record of {@code recordType}: it does when it names
   * the schema type the selections are written against, or the database type of the record or one of its super types.
   * <p>
   * Otherwise it is refuted only when the condition names a concrete type this module can reason about - an object type
   * of the SDL or a type of the database - and the type of what is being resolved is known. A condition on anything
   * else, such as an SDL {@code interface} or {@code union}, which this module does not model and so cannot check
   * membership of, is applied rather than silently dropping the fields it selects. So is any condition when neither the
   * schema type nor the record type is known.
   */
  private boolean typeConditionApplies(final String typeCondition, final DocumentType recordType,
      final ObjectTypeDefinition parentType) {
    boolean typeKnown = parentType != null;
    if (typeKnown && typeCondition.equals(parentType.getName()))
      return true;

    if (recordType != null) {
      if (recordType.instanceOf(typeCondition))
        return true;
      typeKnown = true;
    }

    if (!typeKnown)
      return true;

    return !registry.isObjectType(typeCondition) && !schema.isDatabaseType(typeCondition);
  }

  private static int indexOf(final List<Projection> projections, final String responseKey) {
    for (int i = 0; i < projections.size(); i++)
      if (Objects.equals(projections.get(i).name(), responseKey))
        return i;
    return -1;
  }

  /**
   * Identity lookup over the (at most a handful of entries deep) automatic-expansion path. The schema keeps one
   * {@link ObjectTypeDefinition} instance per type name, so reference equality is the right comparison and costs
   * nothing.
   */
  private boolean isBeingExpanded(final ObjectTypeDefinition type) {
    for (int i = 0; i < expansionPath.size(); i++)
      if (expansionPath.get(i) == type)
        return true;
    return false;
  }

  @Override
  public void close() {
    final SecurityDatabaseUser previous = limitedUser != null ? bind() : null;
    try {
      resultSet.close();
    } finally {
      if (limitedUser != null)
        restore(previous);
      heap.release();
    }
  }

  @Override
  public Optional<ExecutionPlan> getExecutionPlan() {
    return Optional.empty();
  }

  /**
   * @param variables the operation's variable values when {@code fieldDefinition} is a field of the query document,
   *                  whose inline directives can reference them; {@code null} for a field of the schema, whose
   *                  directives are authored in the SDL and have no operation in scope to take a variable from
   */
  private Object evaluateDirectives(final Result current, final AbstractField fieldDefinition,
      final Map<String, Object> variables) {
    Object projectionValue = null;

    if (fieldDefinition != null) {
      final Directives directives = fieldDefinition.getDirectives();
      if (directives != null) {
        for (final Directive directive : directives.getDirectives()) {
          if ("relationship".equals(directive.getName())) {
            if (directive.getArguments() != null) {
              String type = null;
              Vertex.DIRECTION direction = Vertex.DIRECTION.BOTH;
              for (final Argument argument : directive.getArguments().getList()) {
                if ("type".equals(argument.getName())) {
                  final Object value = GraphQLSchema.resolveValue(argument.getValueWithVariable(), variables);
                  type = value != null ? value.toString() : null;
                } else if ("direction".equals(argument.getName())) {
                  final Object value = GraphQLSchema.resolveValue(argument.getValueWithVariable(), variables);
                  if (value != null)
                    direction = Vertex.DIRECTION.valueOf(value.toString());
                }
              }

              if (type != null)
                requireNotTimeSeriesType(type);

              if (current.getElement().isPresent()) {
                final Vertex vertex = current.getElement().get().asVertex();
                final Iterable<Vertex> connected =
                    type != null ? vertex.getVertices(direction, type) : vertex.getVertices(direction);
                projectionValue = connected;
              } else if (current.getIdentity().isPresent()) {
                final Vertex vertex = current.getIdentity().get().asVertex();
                final Iterable<Vertex> connected =
                    type != null ? vertex.getVertices(direction, type) : vertex.getVertices(direction);
                projectionValue = connected;
              }
            }
          }
        }
      }
    }
    return projectionValue;
  }

  /**
   * Refuses a {@code @relationship} whose type names a TIMESERIES type (issue #10442, the GraphQL side of #10440). A time-series
   * type keeps its samples in its own engine and they are not edges, so no vertex is connected through one: the field would
   * answer an empty list, which reads as "no data", while a field returning the type itself reads the samples with SQL.
   */
  private void requireNotTimeSeriesType(final String typeName) {
    if (schema.getDatabase().getSchema().getTypeOrNull(typeName) instanceof TimeSeriesType)
      throw new CommandSemanticException("GraphQL @relationship cannot follow the type '" + typeName + "', a TIMESERIES type: "
          + "time-series samples are not edges. Declare a query field returning the type to read its samples instead");
  }

  /**
   * The value of {@code __typename} for a record resolved against {@code parentType}: the most specific object type of
   * the SDL the record is an instance of that the field can return - its database type, or the nearest super type of
   * it, that the SDL declares and that is {@code parentType} or a sub type of it - so a record of a database sub type of
   * the type the field returns reports its own type when the SDL declares it. Otherwise {@code parentType}, also when the
   * record is of an unrelated type, as a native query directive can return: naming a type the field cannot return
   * breaks clients that check it against the possible types of the field (Apollo's {@code possibleTypes}). With no
   * schema type at this level, the nearest declared type of the record, or its database type.
   * <p>
   * The hierarchy is walked level by level, so with multiple inheritance a declared direct parent wins over a declared
   * grandparent reached through another parent; within one level the order of the super types decides. The other fields
   * of a record are resolved against {@code parentType} either way.
   */
  private String typeNameOf(final Result current, final ObjectTypeDefinition parentType) {
    final DocumentType recordType = recordTypeOf(current);
    if (recordType == null)
      return parentType != null ? parentType.getName() : null;

    final IdentityHashMap<DocumentType, String> byRecordType = typeNames.computeIfAbsent(parentType,
        k -> new IdentityHashMap<>(4));
    String typeName = byRecordType.get(recordType);
    if (typeName == null) {
      typeName = parentType != null ? parentType.getName() : recordType.getName();
      final List<DocumentType> level = new ArrayList<>(2);
      level.add(recordType);
      for (int i = 0; i < level.size(); i++) {
        final DocumentType candidate = level.get(i);
        if (registry.isObjectType(candidate.getName()) && (parentType == null || candidate.instanceOf(parentType.getName()))) {
          typeName = candidate.getName();
          break;
        }
        for (final DocumentType superType : candidate.getSuperTypes())
          if (!level.contains(superType))
            level.add(superType);
      }
      byRecordType.put(recordType, typeName);
    }
    return typeName;
  }

  /**
   * @param parentType the schema type the projections are resolved against, or {@code null} when the SDL declares none
   */
  private GraphQLResult mapProjections(final Result current, final List<Projection> projections,
      final ObjectTypeDefinition parentType) {
    // EVERY OBJECT OF THE ANSWER IS BUILT HERE, WHETHER IT IS SELECTED BY THE DOCUMENT OR EXPANDED FROM THE SCHEMA, AND WHETHER IT IS
    // THE VALUE OF A FIELD OR ONE OF THE ELEMENTS OF A LIST
    chargeObject(projections.size());

    final Map<String, Object> map = new HashMap<>();
    Map<String, String> aliases = null;

    if (current.getElement().isPresent()) {
      final Document element = current.getElement().get();
      final RID rid = element.getIdentity();
      if (rid != null)
        map.put(RID_PROPERTY, rid);
      map.put(TYPE_PROPERTY, element.getTypeName());
      map.put(CAT_PROPERTY, element instanceof Vertex ? "v" : element instanceof Edge ? "e" : "d");
    }

    for (final Projection entry : projections) {
      final String projName = entry.name();
      final String realName = entry.fieldName();

      if (!projName.equals(realName)) {
        if (aliases == null)
          aliases = new HashMap<>(4);
        aliases.put(projName, realName);
      }

      // ONE KEY PER PROJECTION, WRITTEN UNCONDITIONALLY: A FIELD THAT RESOLVES TO NOTHING IS PRESENT WITH null, AS THE
      // SPECIFICATION REQUIRES (CompleteValue, 6.4.2), NOT ABSENT. Two arms of the resolution used to skip the write for a null
      // object field while a null scalar of the same row was written (#10762); no arm of resolveProjection can skip it now
      map.put(projName, resolveProjection(current, entry, parentType));
    }

    return new GraphQLResult(map, current, aliases);
  }

  /**
   * The value of one projection for {@code current}: a scalar as read, an object (or a list of them) resolved against its
   * selection set or, with none, against the type the SDL declares for it, and {@code null} when the record has nothing there.
   */
  private Object resolveProjection(final Result current, final Projection entry, final ObjectTypeDefinition parentType) {
    if (entry.typeName())
      return typeNameOf(current, parentType);

    final String realName = entry.fieldName();
    Object projectionValue = current.getProperty(realName);

    if (projectionValue == null && current.getElement().isPresent())
      // PROPERTY NOT FOUND IN PROJECTION, TRY DIRECTLY FROM THE ELEMENT (E.G. CYPHER RETURN)
      projectionValue = current.getElement().get().get(realName);

    if (projectionValue == null) {
      // TRY THE FIELD FIRST
      // AN INLINE DIRECTIVE IS WRITTEN IN THE QUERY DOCUMENT, SO IT CAN REFERENCE THE OPERATION'S VARIABLES
      projectionValue = evaluateDirectives(current, entry.field(), variables);
      if (projectionValue == null)
        // SEARCH IN THE SCHEMA, IN THE TYPE THIS SELECTION BELONGS TO. A DIRECTIVE DECLARED THERE IS PART OF THE
        // SDL, NOT OF THE OPERATION, SO NO VARIABLE IS IN SCOPE FOR IT
        projectionValue = evaluateDirectives(current, entry.schemaField(), null);
    }

    final AbstractField field = entry.field();
    if (projectionValue == null && field != null) {
      if (field.getDirectives() != null) {
        for (final Directive directive : field.getDirectives().getDirectives()) {
          if ("rid".equals(directive.getName())) {
            if (current.getElement().isPresent())
              projectionValue = current.getElement().get().getIdentity();
          } else if ("type".equals(directive.getName())) {
            if (current.getElement().isPresent())
              projectionValue = current.getElement().get().getTypeName();
          }
        }
      }
    }

    final List<Selection> selectionSet = entry.set();
    final boolean cacheable = entry.cacheable();
    final ObjectTypeDefinition projectionType = entry.type();

    if (selectionSet != null || projectionType != null)
      // A LINK IS READ AS A BARE RID: LOAD THE RECORD IT POINTS TO, OTHERWISE NO ARM BELOW COULD RESOLVE IT (ISSUE #9467)
      projectionValue = loadLinks(projectionValue);

    if (selectionSet != null)
      return switch (projectionValue) {
        case null -> null;
        case Map m -> mapBySelections(new ResultInternal(m), selectionSet, projectionType, cacheable);
        case EmbeddedDocument emb -> mapBySelections(new ResultInternal(emb), selectionSet, projectionType, cacheable);
        case Document document -> mapBySelections(new ResultInternal(document), selectionSet, projectionType, cacheable);
        case Result result -> mapBySelections(result, selectionSet, projectionType, cacheable);
        case Iterable iterable -> {
          final List<Result> subResults = new ArrayList<>();
          for (final Object o : iterable) {
            final Result item = toResult(o);
            if (item != null)
              subResults.add(mapBySelections(item, selectionSet, projectionType, cacheable));
            else if (o != null)
              throw scalarWithSelection(entry.name(), "its elements are " + o.getClass().getSimpleName() + " values");
          }
          yield subResults;
        }
        // A SELECTION SET ON A VALUE WITH NO FIELDS: WHAT checkScalarLeafs REFUSES FROM THE SDL, MET HERE ON A FIELD THE SDL DOES
        // NOT DESCRIBE. DROPPING THE FIELD ANSWERED A ROW WITHOUT IT AND WITHOUT A WORD (#10762)
        default -> throw scalarWithSelection(entry.name(), "its value is a " + projectionValue.getClass().getSimpleName());
      };

    if (projectionType != null)
      return switch (projectionValue) {
        case null -> null;
        case Map m -> mapByReturnType(new ResultInternal(m), projectionType);
        // MIRRORS THE Map/Result ARMS: THIS BRANCH IS THE ONE WHERE selectionSet IS NULL BY CONSTRUCTION, SO
        // DELEGATING TO mapBySelections() WITH IT WAS A GUARANTEED NPE. SEE ISSUE #6835
        case EmbeddedDocument emb -> mapByReturnType(new ResultInternal(emb), projectionType);
        case Document document -> mapByReturnType(new ResultInternal(document), projectionType);
        case Result result -> mapByReturnType(result, projectionType);
        case Iterable iterable -> {
          final List<Result> subResults = new ArrayList<>();
          for (final Object o : iterable) {
            final Result item = toResult(o);
            if (item != null)
              subResults.add(mapByReturnType(item, projectionType));
          }
          yield subResults;
        }
        // THE SDL DECLARES AN OBJECT AND THE RECORD HOLDS A SCALAR: A FIELD ERROR, WHICH COMPLETES A NULLABLE FIELD AS null
        default -> null;
      };

    return projectionValue;
  }

  /** An element of a list that a sub-selection can be resolved against, or null for anything else. */
  private static Result toResult(final Object o) {
    return switch (o) {
      case Result result -> result;
      case Document document -> new ResultInternal(document);
      case Map<?, ?> m -> new ResultInternal((Map<String, Object>) m);
      case null, default -> null;
    };
  }

  /**
   * Replaces a link with the record it points to, and the links of a collection with their records, so a sub-selection
   * can be resolved against them. A link to a record that no longer exists resolves to null (dropped from a
   * collection). Any other value is returned as is.
   */
  private static Object loadLinks(final Object value) {
    if (value instanceof Identifiable identifiable && !(value instanceof Document))
      return loadLink(identifiable);

    // ONLY A LIST IS SCANNED, AND COPIED ONLY WHEN IT HOLDS A LINK: A LAZY ITERABLE IS NEVER MATERIALIZED HERE
    if (value instanceof List<?> list) {
      List<Object> loaded = null;
      for (int i = 0; i < list.size(); i++) {
        final Object o = list.get(i);
        if (o instanceof Identifiable identifiable && !(o instanceof Document)) {
          if (loaded == null)
            loaded = new ArrayList<>(list.subList(0, i));
          final Object record = loadLink(identifiable);
          if (record != null)
            loaded.add(record);
        } else if (loaded != null)
          loaded.add(o);
      }
      return loaded != null ? loaded : value;
    }
    return value;
  }

  private static Object loadLink(final Identifiable link) {
    try {
      return link.getRecord();
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }
}
