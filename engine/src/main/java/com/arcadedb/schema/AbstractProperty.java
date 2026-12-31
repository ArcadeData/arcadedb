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
package com.arcadedb.schema;

import com.arcadedb.database.Database;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.Record;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.index.Index;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.SqlAstInspector;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.FunctionCall;
import com.arcadedb.query.sql.parser.MethodCall;
import com.arcadedb.query.sql.parser.Modifier;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.SuffixIdentifier;
import com.arcadedb.serializer.json.JSONObject;

import java.util.*;
import java.util.logging.Level;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

public abstract class AbstractProperty implements Property {
  protected final        DocumentType        owner;
  protected final        String              name;
  protected final        Type                type;
  protected final        int                 id;
  // Issue #9989: every constraint below is reassigned by ALTER PROPERTY under the schema lock and read LOCK FREE by
  // DocumentValidator on every write, so each is volatile, as `external` and `defaultValue` already were for the same reason:
  // without the happens-before edge a write could be validated against a constraint that was altered or dropped. The custom
  // map is read by toJSON() after the lock is released, so it is copy-on-write: an unmodifiable map replaced as a whole.
  // PolymorphicBucketCacheTest.SchemaCopyOnWritePublication sweeps the class for both rules.
  protected volatile     Map<String, Object> custom          = Collections.emptyMap();
  protected volatile     boolean             readonly        = false;
  protected volatile     boolean             mandatory       = false;
  protected volatile     boolean             notNull         = false;
  protected volatile     boolean             hidden          = false;
  // Volatile because BinarySerializer.serializeProperties reads isExternal() outside the schema write lock
  // on the per-record write hot path. The schema lock serialises mutations, but a reader that came in just
  // before setExternal() flipped the bit must observe the latest value to route the value through the
  // correct write path (inline vs paired bucket). volatile is the cheapest correctness fix and matches the
  // memory-model role of {@link LocalDocumentType#ownExternalPropertyCount}'s atomic.
  protected volatile     boolean             external        = false;
  // Compression policy for EXTERNAL property values: "none" | "fast" | "max" | "auto" (legacy alias: "lz4" -> "fast").
  // STORAGE CONVENTION: null means "none" (the default), so toJSON omits the key. Read access MUST go through
  // getCompression(), which materialises null as the literal string "none". LocalProperty.setCompression
  // normalises "none" / null / "" all to null on write. Direct field reads from outside this class would see
  // null when the user wrote "none"; always use the getter.
  protected volatile     String              compression     = null;
  protected volatile     String              max             = null;
  protected volatile     String              min             = null;
  // the pattern and its compiled form, published as one value so a reader never pairs one with the other's predecessor
  protected volatile     Regexp              regexp          = null;
  protected volatile     String              ofType          = null;
  protected final static Object              DEFAULT_NOT_SET = "<DEFAULT_NOT_SET>";
  /** The JSON key of {@link DefaultValue#creator}, optional: a version that does not know it ignores it. */
  static final           String              DEFAULT_CREATOR = "defaultCreator";
  // Issue #6134. volatile, and one field rather than two: a reader on the record-create hot path must never observe a
  // new default value paired with the expression compiled for the previous one (or with none at all, which would write
  // the expression's own source text into the record). Publishing the pair as one immutable value makes that
  // impossible; schema mutations themselves are serialised by the schema lock.
  protected volatile     DefaultValue        defaultValue    = DefaultValue.NOT_SET;

  /**
   * A REGEXP together with its compiled form, which the write path matches on every insert and update instead of compiling
   * the pattern per write.
   *
   * @param source   the pattern as declared
   * @param compiled the pattern compiled, or null when it does not compile (a schema written before invalid patterns were
   *                 refused, which loads with a warning): the write path then compiles it, and reports why it fails
   */
  protected record Regexp(String source, Pattern compiled) {
    public static Regexp of(final String source) {
      if (source == null)
        return null;
      Pattern compiled;
      try {
        compiled = Pattern.compile(source);
      } catch (final PatternSyntaxException e) {
        compiled = null;
      }
      return new Regexp(source, compiled);
    }
  }

  /**
   * A property's default value together with the compiled form of the SQL expression it is written as (issue #6134).
   * <p>
   * A String default is an SQL expression, compiled once when the default is set rather than re-parsed on every record
   * create. The compiled EXPRESSION is cached, never the evaluated result: {@code DEFAULT sysdate()} has to produce a
   * fresh value on every record.
   * <p>
   * <b>One compiled instance is executed concurrently</b> by every thread creating a record of the owning type, so
   * {@code execute()} over the expression tree must stay side-effect-free. The engine already relies on that -
   * {@link com.arcadedb.query.sql.parser.StatementCache} hands one parsed {@code Statement} to every concurrent caller
   * of an SQL string and it is executed without copying - but the sharing here lasts longer: a cached statement is
   * shared only while it stays cached, whereas this instance backs every record create of the type for as long as the
   * default is set. A default calling a user-defined function that keeps mutable state would therefore misbehave
   * persistently rather than intermittently. Pinned by
   * {@code PropertyDefaultValueTest.aCompiledDefaultIsSafeToEvaluateConcurrently}.
   *
   * @param value      what the schema stores and {@code schema.json} round-trips: the source text for a String default,
   *                   the value itself for one set through the API, or {@link #DEFAULT_NOT_SET} when none is defined
   * @param expression the compiled expression, or {@code null} when there is nothing to evaluate - the default is
   *                   unset, is not a String, or is a pre-#6134 default already persisted in {@code schema.json} that
   *                   does not compile (see {@link #compileDefaultValue})
   * @param runsAsCreator whether the expression holds a query, a call or a read of another record, which are run with the
   *                   permissions of {@code creator} (see {@link CreatorScope}). Decided once here, so any other default is
   *                   evaluated with no lookup at all
   * @param creator    the user who defined such a default, or {@code null} when none is recorded: it then runs as whoever
   *                   creates the record
   */
  protected record DefaultValue(Object value, Expression expression, boolean runsAsCreator, String creator) {
    static final DefaultValue NOT_SET = new DefaultValue(DEFAULT_NOT_SET, null);

    DefaultValue(final Object value, final Expression expression) {
      this(value, expression, false, null);
    }
  }

  /**
   * Whether evaluating {@code expression} runs a query, a function or a method, or goes through a modifier, which can read another
   * record ({@code (#1:0).name}). An expression whose tree cannot be walked counts as one.
   */
  static boolean runsCode(final Expression expression) {
    return expression != null && !expression.isLiteral() && !SqlAstInspector.allNodesMatch(expression,
        node -> !(node instanceof Statement || node instanceof FunctionCall || node instanceof MethodCall || node instanceof Modifier));
  }

  public AbstractProperty(final DocumentType owner, final String name, final Type type, final int id) {
    this.owner = owner;
    this.name = name;
    this.type = type;
    this.id = id;
  }

  /**
   * Creates an index on this property.
   *
   * @param type   Index type between LSM_TREE and FULL_TEXT
   * @param unique true if the index is unique
   *
   * @return The index instance
   */
  @Override
  public Index createIndex(final Schema.INDEX_TYPE type, final boolean unique) {
    return owner.createTypeIndex(type, unique, name);
  }

  /**
   * Returns an index on this property or creates it if does not exist.
   *
   * @param type   Index type between LSM_TREE and FULL_TEXT
   * @param unique true if the index is unique
   *
   * @return The index instance
   */
  @Override
  public Index getOrCreateIndex(final Schema.INDEX_TYPE type, final boolean unique) {
    return owner.getSchema().buildTypeIndex(owner.getName(), new String[] { name }).withType(type).withUnique(unique)
        .withIgnoreIfExists(true).create();
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public Type getType() {
    return type;
  }

  @Override
  public int getId() {
    return id;
  }

  @Override
  public Object getDefaultValueDefinition() {
    final Object value = defaultValue.value();
    return value == DEFAULT_NOT_SET ? null : value;
  }

  @Override
  public Object getDefaultValue() {
    final DefaultValue current = defaultValue;
    if (current.expression() == null)
      // Nothing to evaluate: the default is unset, is null, is not a String (set through the API and used verbatim), or
      // is a persisted one that does not compile, which falls back to its source text. The DEFAULT_NOT_SET sentinel is
      // never handed out - it used to leak into the `default` field of every plain property in schema:types.
      return current.value() == DEFAULT_NOT_SET ? null : current.value();

    final Database database = owner.getSchema().getEmbedded().getDatabase();
    // The scope covers the conversion too, which can read the records the expression answered
    try (final CreatorScope ignored = current.runsAsCreator() ? CreatorScope.openForDefault(database, current.creator()) : null) {
      // A record attribute has no record to be read from here and must fail, not answer the null it answers a planner
      final Object result = current.expression().execute((Record) null, new DefaultValueContext().setDatabase(database));
      return Type.convert(database, result, type.javaDefaultType);
    } catch (final SecurityException e) {
      // Stays a refusal of a permission for the caller, and says which default it is about
      throw new SecurityException(
          "Error on evaluating the default value `" + current.value() + "` defined on property '" + owner.getName() + "." + name
              + "': " + e.getMessage(), e);
    } catch (Exception e) {
      // Reported, not swallowed: the expression was accepted at DDL time because it parses, so a failure here is a real
      // error - `DEFAULT @rid` resolves only against a current record, and a default is always evaluated against none.
      // Swallowing it wrote the expression's own source text onto every record of the type (issue #6134).
      throw new SchemaException(
          "Error on evaluating the default value `" + current.value() + "` defined on property '" + owner.getName() + "."
              + name + "'", e);
    }
  }

  /**
   * The context a default value is evaluated in. It answers {@link SuffixIdentifier#RECORD_ATTRIBUTE_NEEDS_RECORD}, so a
   * record attribute in the default is refused instead of read as null. Answered by the class and not stored with
   * {@code setCachedValue}, which would allocate a map for every record created.
   */
  private static final class DefaultValueContext extends BasicCommandContext {
    @Override
    protected Object getCachedValueFromParentHierarchy(final String key) {
      return SuffixIdentifier.RECORD_ATTRIBUTE_NEEDS_RECORD.equals(key) ? Boolean.TRUE : super.getCachedValueFromParentHierarchy(key);
    }
  }

  /**
   * Compiles a default value into the SQL {@link Expression} that {@link #getDefaultValue()} evaluates on every record
   * create, rejecting - at DDL time, once - the shapes that could only ever produce garbage (issue #6134):
   * <ul>
   * <li>an expression that does not parse, which used to be stored as its own source text on every record of the type
   * with no error at DDL time, no error at insert time and no log line;</li>
   * <li>a bare identifier, which is a field reference: the default expression is always evaluated against a
   * {@code null} record, so it can never resolve and silently yielded {@code null} forever. {@code DEFAULT active} is
   * the obvious thing to type for a literal, and has to be written {@code DEFAULT 'active'}.</li>
   * <li>a default written as literals alone that cannot be converted to the property's type ({@code INTEGER DEFAULT 'dflt'},
   * {@code DATE DEFAULT 'notadate'}), which failed every record create of the type (issue #12040). A default that calls a
   * function is evaluated per record, and stays a per-record question.</li>
   * <li>a default that calls a function that does not exist ({@code DATETIME DEFAULT now()}), which failed every record create
   * of the type the same way (issue #14482). The function is looked up, not run, and only once the schema is loaded.</li>
   * </ul>
   * While the schema is still hydrating from {@code schema.json} this never throws: an existing database whose schema
   * already holds an invalid default must still open. Such a default is logged as a warning and left uncompiled, which
   * makes {@link #getDefaultValue()} return exactly what it returned before this validation existed.
   *
   * @param value    the default value to compile
   * @param database the database to parse against, passed in because the caller has already resolved it
   *
   * @return the compiled expression, or {@code null} when there is nothing to compile
   *
   * @throws SchemaException if the default cannot ever produce a value and the schema is fully loaded
   */
  protected Expression compileDefaultValue(final Object value, final Database database) {
    if (value == DEFAULT_NOT_SET || !(value instanceof String text))
      return null;

    Expression compiled = null;
    String reason = null;
    // set when the default compiles but its value cannot be converted: the load path words its warning for that case
    boolean unconvertible = false;
    try {
      compiled = new SQLAntlrParser(database).parseExpression(text);
      if (compiled.isBaseIdentifier())
        reason = "it is a field reference, not a value: a default value is evaluated with no current record, so it would"
            + " always resolve to null. Quote it as '" + text + "' to use it as a literal";
    } catch (Exception e) {
      // A cause with no message contributes nothing, so it is left off rather than rendered as a trailing ": null".
      reason = "it cannot be parsed as an SQL expression" + (e.getMessage() == null ? "" : ": " + e.getMessage());
    }

    // A default written as literals alone ('dflt', 42, null, arithmetic over them) has the one value every record would get, so it is
    // converted to the property's type now: one that cannot be converted used to fail every record create of the type with a 500
    // (issue #12040). A default calling a function (sysdate()) is evaluated per record and stays a per-record question.
    if (reason == null && compiled.isLiteral()) {
      try {
        requireConvertible(compiled, database);
      } catch (final Exception e) {
        unconvertible = true;
        reason = "it cannot be converted to the property type " + type + (e.getMessage() == null ? "" : ": " + e.getMessage());
      }
    }

    // A default that calls a function nobody registered fails every record create of the type, as an unconvertible literal does
    // (issue #14482). The calls are resolved, never run: evaluating the expression here would call sysdate() or uuid() for
    // nothing, and a user function for real. Every call of the expression is looked up, the nested ones included
    // (ifnull(null, now()), 1 + now()), with the lookup the execution uses. Not while the schema loads: the types are read
    // before the function libraries a default may call, and a function registered through the Java API comes after the open,
    // so a lookup made now would refuse a default that works.
    final boolean schemaLoaded = owner.getSchema().getEmbedded().isSchemaLoaded();
    RuntimeException unresolvedCall = null;
    if (reason == null && schemaLoaded && !compiled.isLiteral()) {
      try {
        final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
        SqlAstInspector.allNodesMatch(compiled, node -> {
          if (node instanceof FunctionCall call && call.getName() != null)
            sql.getFunction(call.getName().getStringValue());
          return true;
        });
      } catch (final UnknownFunctionException e) {
        unresolvedCall = e;
        reason = "it calls a function that does not exist" + (e.getMessage() == null ? "" : ": " + e.getMessage());
      } catch (final RuntimeException e) {
        // any refusal of the lookup, not only an unknown name: `distinct(x)` is refused with another exception
        unresolvedCall = e;
        reason = "it calls a function that cannot be resolved" + (e.getMessage() == null ? "" : ": " + e.getMessage());
      }
    }

    if (reason == null)
      return compiled;

    final String message =
        "Invalid default value `" + text + "` on property '" + owner.getName() + "." + name + "' because " + reason;

    // Every rejection leaves as a SchemaException whatever the parser or the function lookup threw, because the catches
    // above turn any exception into a `reason` first. OrientDBImporter.setImportedDefaultValue keys its fallback off exactly
    // this type, so do not let another one escape from here.
    if (schemaLoaded)
      throw unresolvedCall != null ? new SchemaException(message, unresolvedCall) : new SchemaException(message);

    // Schema load: never block the database from opening over a default an earlier release accepted.
    LogManager.instance().log(this, Level.WARNING, message + (compiled == null ?
        ". Every new record will keep receiving the expression's own source text as its value" :
        unconvertible ?
            ". Every new record of the type will keep being refused until the default is changed with ALTER PROPERTY" :
            ". Every new record will keep leaving the property unset"));

    // Lenient path only - the strict one threw above - and `compiled` carries the outcome of the two rejection kinds:
    // a bare identifier compiled, and keeping it preserves the null it has always evaluated to; an unparseable one is
    // null here, which is what makes getDefaultValue() fall back to the source text.
    return compiled;
  }

  /**
   * Refuses a default with one fixed value that the property's own MIN, MAX or REGEXP refuse: every record create that leaves the
   * property out gets that value and fails validation, so the declaration could never be satisfied by a record that relies on it
   * (issue #14482). The fixed value is the one a record create stores: a default written as literals alone, converted as
   * {@link #requireConvertible} does, or a value set through the API ({@code setDefaultValue(5)}), which is used as it is. A
   * default that calls a function has a value per record and stays a per-record question.
   * <p>
   * Only the constraints passed are asked, so the caller passes the ones it is declaring: a bound being cleared is {@code null}
   * and asks nothing, which is what lets a pair an older release accepted be repaired one attribute at a time. For the same
   * reason a schema being loaded is not refused: a database written before this rule may carry such a pair, and must still open.
   * <p>
   * One detached record, one context and one compiled pattern per call: this runs on a schema change, never on a record.
   *
   * @param declared the default to check, the current one or the one about to be published
   */
  protected void requireDefaultWithin(final DefaultValue declared, final String min, final String max, final String regexp) {
    if ((min == null && max == null && regexp == null) || declared.value() == DEFAULT_NOT_SET || owner.getSchema().getEmbedded()
        .isReadingFromFile())
      return;

    final Expression expression = declared.expression();
    if (expression == null ? declared.value() instanceof String : !expression.isLiteral())
      // a function call, or a text an older release stored that does not compile: no fixed value to check
      return;

    final Database database = owner.getSchema().getEmbedded().getDatabase();
    final MutableDocument probe;
    try {
      final Object value = expression == null ?
          declared.value() :
          Type.convert(database, expression.execute((Record) null, new BasicCommandContext().setDatabase(database)), type.javaDefaultType);
      if (value == null)
        return;
      // an edge cannot be made without its endpoints through its type, and needs none to hold a value
      probe = owner instanceof EdgeType edgeType ? new MutableEdge(database, edgeType, null) : owner.newRecord();
      probe.set(name, value);
    } catch (final RuntimeException e) {
      // A default no record can take is not this check's to report: it is refused where it is declared, and one loaded from an
      // older schema was warned about at the open. Failing here would refuse the ALTER PROPERTY of another attribute
      return;
    }

    try {
      DocumentValidator.validateStoredValue(probe, this, DocumentValidator.StoredValueConstraints.of(database, false, min, max, regexp));
    } catch (final ValidationException e) {
      throw new SchemaException("The default value of property '" + owner.getName() + "." + name + "' is refused by the property's own constraint, so a record that relies on it could not be saved: "
          + e.getMessage(), e);
    }
  }

  /**
   * Evaluates a literal default and converts the value the way a record create does, so a value the property cannot hold is
   * found now and not on every record (issue #12040). A record create converts it twice: {@link #getDefaultValue()} to the
   * default class of the type, then the record's {@code set()} to the class the property is stored as, which is also where the
   * {@code OF} type of a collection applies ({@code MutableDocument.convertValueToSchemaType}). Both are asked here, in that
   * order, with the same calls.
   *
   * @throws RuntimeException the one a record create would raise
   */
  private void requireConvertible(final Expression literal, final Database database) {
    final Object value = Type.convert(database, literal.execute((Record) null, new BasicCommandContext().setDatabase(database)),
        type.javaDefaultType);
    Type.convert(database, value, type.getJavaImplementation(database), this);
  }

  /**
   * Publishes a default value that carries no compiled expression, for an implementation that never evaluates one - a
   * remote property, which reports the definition the server sent and has no embedded database to evaluate against.
   */
  protected void setDefaultValueDefinition(final Object value) {
    this.defaultValue = new DefaultValue(value, null);
  }

  /**
   * The compiled form of the default value, or {@code null} when there is nothing to evaluate. Visible for testing that
   * the expression is compiled once and not re-parsed per record.
   */
  Expression getDefaultValueExpression() {
    return defaultValue.expression();
  }

  @Override
  public String getOfType() {
    return ofType;
  }

  @Override
  public boolean isReadonly() {
    return readonly;
  }

  @Override
  public boolean isMandatory() {
    return mandatory;
  }

  /**
   * Returns true if the current property has set the constraint `not null`. If true, the property cannot be null.
   */
  @Override
  public boolean isNotNull() {
    return notNull;
  }

  @Override
  public boolean isHidden() {
    return hidden;
  }

  @Override
  public boolean isExternal() {
    return external;
  }

  @Override
  public String getCompression() {
    return compression == null ? "none" : compression;
  }

  @Override
  public String getMax() {
    return max;
  }

  @Override
  public String getMin() {
    return min;
  }

  @Override
  public String getRegexp() {
    final Regexp current = regexp;
    return current != null ? current.source() : null;
  }

  @Override
  public Pattern getRegexpPattern() {
    final Regexp current = regexp;
    if (current == null)
      return null;
    return current.compiled() != null ? current.compiled() : Pattern.compile(current.source());
  }

  @Override
  public Set<String> getCustomKeys() {
    return Collections.unmodifiableSet(custom.keySet());
  }

  @Override
  public Object getCustomValue(final String key) {
    return custom.get(key);
  }

  /**
   * Sets or, with a null value, removes one custom value by publishing a new map: the map a reader holds never changes under
   * it, and a reload never shows it empty half way (#9989).
   *
   * @return the previous value
   */
  protected Object replaceCustomValue(final String key, final Object value) {
    final Map<String, Object> copy = new HashMap<>(custom);
    final Object previous = value == null ? copy.remove(key) : copy.put(key, value);
    custom = Collections.unmodifiableMap(copy);
    return previous;
  }

  /**
   * {@link #replaceCustomValue} for every entry of {@code values}, in one copy of the map published once: n values cost n
   * insertions rather than the n^2 / 2 of a copy per value (issue #14831).
   */
  protected void replaceCustomValues(final Map<String, Object> values) {
    custom = withCustomValues(custom, values);
  }

  /**
   * A new unmodifiable map holding {@code current} with every entry of {@code values} applied, a null value removing its key: one
   * copy for all the values, where a copy per value costs n^2 / 2 insertions (issue #14831). The custom values of a property and of
   * a type ({@link LocalDocumentType#setCustomValues}) are both published this way, so a reader never sees its map change under it.
   */
  static Map<String, Object> withCustomValues(final Map<String, Object> current, final Map<String, Object> values) {
    final Map<String, Object> copy = HashMap.newHashMap(current.size() + values.size());
    copy.putAll(current);
    for (final Map.Entry<String, Object> entry : values.entrySet())
      if (entry.getValue() == null)
        copy.remove(entry.getKey());
      else
        copy.put(entry.getKey(), entry.getValue());
    return Collections.unmodifiableMap(copy);
  }

  /** What setting {@code values} over {@code current} adds to the schema document, negative when it removes some. */
  static long growthOfCustomValues(final Map<String, Object> current, final Map<String, Object> values) {
    long growth = 0L;
    for (final Map.Entry<String, Object> entry : values.entrySet())
      growth += SchemaValueSize.ofEntry(entry.getKey(), entry.getValue()) - SchemaValueSize.ofEntry(entry.getKey(),
          current.get(entry.getKey()));
    return growth;
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();

    json.put("type", type.name);

    if (ofType != null)
      json.put("of", ofType);

    final DefaultValue currentDefault = defaultValue;
    if (currentDefault.value() != DEFAULT_NOT_SET) {
      json.put("default", currentDefault.value());
      if (currentDefault.creator() != null)
        json.put(DEFAULT_CREATOR, currentDefault.creator());
    }

    if (readonly)
      json.put("readonly", readonly);
    if (mandatory)
      json.put("mandatory", mandatory);
    if (notNull)
      json.put("notNull", notNull);
    if (hidden)
      json.put("hidden", hidden);
    if (external)
      json.put("external", external);
    if (compression != null && !"none".equalsIgnoreCase(compression))
      json.put("compression", compression);
    if (max != null)
      json.put("max", max);
    if (min != null)
      json.put("min", min);
    final Regexp currentRegexp = regexp;
    if (currentRegexp != null)
      json.put("regexp", currentRegexp.source());

    json.put("custom", new JSONObject(new TreeMap<>(custom)));

    return json;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final AbstractProperty property = (AbstractProperty) o;
    return getId() == property.getId() && Objects.equals(name, property.name) && Objects.equals(type, property.type) && Objects.equals(ofType,
        property.ofType);
  }

  @Override
  public int hashCode() {
    // Not the id, which a property read while the dictionary did not hold its name learns later (issue #16334)
    return Objects.hashCode(name);
  }
}
