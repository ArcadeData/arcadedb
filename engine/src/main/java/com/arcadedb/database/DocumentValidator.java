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
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.RegexOverAlphabet;
import com.arcadedb.utility.TimeBoundRegex;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Validates documents against constraints defined in the schema.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class DocumentValidator {
  // the budget of the search for a text form a pattern on a number or a temporal can match, paid once per declaration. The
  // probes are what normally ends it (every BYTE is about 12,000 of them, a few milliseconds); the time only stops a
  // pattern that backtracks catastrophically on a probe
  private static final int  REGEXP_SEARCH_MAX_LENGTH = 64;
  private static final int  REGEXP_SEARCH_MAX_PROBES = 65_536;
  private static final long REGEXP_SEARCH_TIMEOUT_MS = 1_000;

  // Threads with a link-target deferral open (issue #10483), so the write path pays one volatile read for it unless a restore is running
  private static final AtomicInteger      LINK_TARGET_DEFERRING_THREADS = new AtomicInteger();
  // No initial value: a thread that never opens a scope allocates nothing, whatever the others do
  private static final ThreadLocal<int[]> LINK_TARGET_DEFERRAL_DEPTH    = new ThreadLocal<>();

  /**
   * The scope returned by {@link #deferLinkTargetTypeChecks()}. Closing it ends the scope once: a second close is ignored, so it can
   * neither end an enclosing scope nor lift the deferral of another one, and a try-with-resources on it needs no catch. It has to be
   * closed on the thread that opened it, or {@link IllegalStateException} tells the caller it was not.
   */
  public interface LinkTargetTypeDeferral extends AutoCloseable {
    @Override
    void close();
  }

  private static final class LinkTargetTypeScope implements LinkTargetTypeDeferral {
    private final Thread  owner = Thread.currentThread();
    // Plain: only the owner thread reads and writes it, close() refuses any other thread before touching it
    private       boolean closed;

    @Override
    public void close() {
      if (closed)
        return;
      if (Thread.currentThread() != owner)
        throw new IllegalStateException("A link target type deferral has to be closed on the thread that opened it ('" + owner.getName()
            + "'), not on '" + Thread.currentThread().getName() + "'");
      closed = true;
      endLinkTargetTypeDeferral();
    }
  }

  /**
   * Suspends, on the calling thread until the returned scope is closed, the check that the record a {@code LINK OF T}, {@code LIST OF T}
   * or {@code MAP OF T} points at is a {@code T}. For a restore that writes the records in the order of a file and so meets a link
   * BEFORE the record it names: the link still holds the identity it had in the source database, which names - if anything - a record
   * of another type in this one, and refusing the write for that would refuse every restore of such a schema (issue #10483). The
   * REGEXP of a {@code LINK} is suspended with it: it describes the identity of the target, which the link does not hold yet (issue
   * #15981). The caller owes the checks back: it writes the record again once the link is resolved, and that write validates the whole
   * record, these checks included. Nothing else is relaxed - MANDATORY, NOTNULL, MIN, MAX, the REGEXP of any other type and the rest
   * are checked as always. Scopes nest.
   * <p>
   * The scope belongs to the thread that opened it: close it on that thread, in the same try-with-resources. It relaxes the check for
   * every record that thread writes while it is open, a listener's or a trigger's included, so keep it as narrow as the one write that
   * needs it. Closing it from another thread throws and leaves it open on the owner, whose writes stay relaxed until it closes it.
   */
  public static LinkTargetTypeDeferral deferLinkTargetTypeChecks() {
    int[] depth = LINK_TARGET_DEFERRAL_DEPTH.get();
    if (depth == null) {
      depth = new int[1];
      LINK_TARGET_DEFERRAL_DEPTH.set(depth);
    }
    if (depth[0]++ == 0)
      LINK_TARGET_DEFERRING_THREADS.incrementAndGet();
    return new LinkTargetTypeScope();
  }

  private static void endLinkTargetTypeDeferral() {
    final int[] depth = LINK_TARGET_DEFERRAL_DEPTH.get();
    if (depth != null && depth[0] > 0 && --depth[0] == 0) {
      LINK_TARGET_DEFERRING_THREADS.decrementAndGet();
      LINK_TARGET_DEFERRAL_DEPTH.remove();
    }
  }

  private static boolean linkTargetTypeCheckDeferred() {
    if (LINK_TARGET_DEFERRING_THREADS.get() == 0)
      return false;
    final int[] depth = LINK_TARGET_DEFERRAL_DEPTH.get();
    return depth != null && depth[0] > 0;
  }

  // Threads with a readonly deferral open (issue #12722), so the write path pays one volatile read for it, and only for a READONLY property
  private static final AtomicInteger              READONLY_DEFERRING_THREADS = new AtomicInteger();
  // The innermost scope the thread has open, each one naming the scope that encloses it. No initial value: a thread that never opens a
  // scope allocates nothing
  private static final ThreadLocal<ReadonlyScope> READONLY_DEFERRALS         = new ThreadLocal<>();

  /**
   * The scope returned by {@link #deferReadonlyChecks(MutableDocument, Set)}. Closing it ends the scope once, on the thread that opened
   * it, exactly as {@link LinkTargetTypeDeferral} does: a second close is ignored, a close from another thread throws
   * {@link IllegalStateException} and leaves the scope open.
   */
  public interface ReadonlyDeferral extends AutoCloseable {
    @Override
    void close();
  }

  private static final class ReadonlyScope implements ReadonlyDeferral {
    private final Thread          owner = Thread.currentThread();
    private final MutableDocument document;
    private final Set<String>     properties;
    // Plain, as closed is: only the owner thread reads and writes them, close() refuses any other thread before touching them
    private       ReadonlyScope   enclosing;
    private       boolean         closed;

    private ReadonlyScope(final MutableDocument document, final Set<String> properties, final ReadonlyScope enclosing) {
      this.document = document;
      this.properties = properties;
      this.enclosing = enclosing;
    }

    @Override
    public void close() {
      if (closed)
        return;
      if (Thread.currentThread() != owner)
        throw new IllegalStateException("A readonly deferral has to be closed on the thread that opened it ('" + owner.getName()
            + "'), not on '" + Thread.currentThread().getName() + "'");
      closed = true;

      final ReadonlyScope innermost = READONLY_DEFERRALS.get();
      if (innermost == this) {
        if (enclosing != null)
          READONLY_DEFERRALS.set(enclosing);
        else {
          READONLY_DEFERRALS.remove();
          READONLY_DEFERRING_THREADS.decrementAndGet();
        }
        return;
      }
      // Closed before a scope opened inside it: taken out of the chain, the inner ones stay open
      for (ReadonlyScope scope = innermost; scope != null; scope = scope.enclosing)
        if (scope.enclosing == this) {
          scope.enclosing = enclosing;
          return;
        }
    }
  }

  /**
   * Suspends, on the calling thread until the returned scope is closed, the refusal to alter the named {@code READONLY} properties of
   * one record that already exists. For a restore that creates a record in two writes: it holds a link to a record the file reaches
   * later, which only the second write can name, and that write is part of creating the record, not an alteration of it (issue #12722).
   * <p>
   * Nothing else is relaxed. The record's other READONLY properties are refused as always, and so is every other record the thread
   * writes while the scope is open, one written by a listener or a trigger of that write included: the scope is for this very
   * {@code document} instance, not for a copy of the record loaded again. MANDATORY, NOTNULL, MIN, MAX, REGEXP and the rest are
   * checked as always. Scopes nest.
   * <p>
   * The scope belongs to the thread that opened it: close it on that thread, in the same try-with-resources.
   *
   * @param document   the instance whose write is the second half of its creation
   * @param properties the names of the READONLY properties that write completes. Not copied: do not change it while the scope is open
   */
  public static ReadonlyDeferral deferReadonlyChecks(final MutableDocument document, final Set<String> properties) {
    Objects.requireNonNull(document, "document");
    Objects.requireNonNull(properties, "properties");
    final ReadonlyScope enclosing = READONLY_DEFERRALS.get();
    final ReadonlyScope scope = new ReadonlyScope(document, properties, enclosing);
    READONLY_DEFERRALS.set(scope);
    if (enclosing == null)
      READONLY_DEFERRING_THREADS.incrementAndGet();
    return scope;
  }

  private static boolean readonlyCheckDeferred(final MutableDocument document, final Property p) {
    if (READONLY_DEFERRING_THREADS.get() == 0)
      return false;
    for (ReadonlyScope scope = READONLY_DEFERRALS.get(); scope != null; scope = scope.enclosing)
      if (scope.document == document && scope.properties.contains(p.getName()))
        return true;
    return false;
  }

  // The innermost existence deferral the thread has open (issue #14509). Read only where a constraint is unmet, which is the refusal
  // path, so it needs no counter of the threads that hold one: a thread that never opens a scope allocates nothing
  private static final ThreadLocal<ExistenceScope> EXISTENCE_DEFERRALS = new ThreadLocal<>();

  /**
   * The scope returned by {@link #deferExistenceChecks(MutableDocument)}. Closing it ends the scope once, on the thread that opened it,
   * exactly as {@link LinkTargetTypeDeferral} does: a second close is ignored, a close from another thread throws
   * {@link IllegalStateException} and leaves the scope open.
   */
  public interface ExistenceDeferral extends AutoCloseable {
    @Override
    void close();
  }

  private static final class ExistenceScope implements ExistenceDeferral {
    private final Thread          owner = Thread.currentThread();
    private final MutableDocument document;
    // null defers every property
    private final Set<String>     properties;
    private final ExistenceScope  enclosing;
    // Plain: only the owner thread reads and writes it, close() refuses any other thread before touching it
    private       boolean         closed;

    private ExistenceScope(final MutableDocument document, final Set<String> properties, final ExistenceScope enclosing) {
      this.document = document;
      this.properties = properties;
      this.enclosing = enclosing;
    }

    @Override
    public void close() {
      if (closed)
        return;
      if (Thread.currentThread() != owner)
        throw new IllegalStateException("An existence deferral has to be closed on the thread that opened it ('" + owner.getName()
            + "'), not on '" + Thread.currentThread().getName() + "'");
      closed = true;
      // An enclosing scope that was closed first is skipped: only the scopes still open are left on the thread
      ExistenceScope open = enclosing;
      while (open != null && open.closed)
        open = open.enclosing;
      if (EXISTENCE_DEFERRALS.get() == this) {
        if (open != null)
          EXISTENCE_DEFERRALS.set(open);
        else
          EXISTENCE_DEFERRALS.remove();
      }
    }

    private boolean covers(final MutableDocument candidate) {
      if (candidate == document)
        return true;
      // The record the scope was opened for, found again by another instance once it has an identity (an edge written to it loads it)
      final RID rid = document.getIdentity();
      return rid != null && rid.equals(candidate.getIdentity());
    }
  }

  /**
   * Suspends, on the calling thread until the returned scope is closed, the refusal of an existence constraint ({@code MANDATORY},
   * {@code NOTNULL}) that one record does not satisfy yet: the record {@code document} names, whether it is created or written while
   * the scope is open (an edge attached to it, found again by its identity). For a write that stores the record in two steps and
   * supplies the property in the second, and that owes the check back: it ends the scope and asks {@link
   * #requireExistenceConstraints(Document)} once the record is complete, so that a record left incomplete is still refused (issue
   * #14509, a label write that moves a node under the type of the new label before the items that follow it have been applied).
   * <p>
   * Nothing else is relaxed: every other constraint of the record is checked as always, and so is every other record the thread writes
   * while the scope is open, one written by a listener or a trigger of that write included. Scopes nest.
   * <p>
   * The scope belongs to the thread that opened it: close it on that thread, in the same try-with-resources.
   */
  public static ExistenceDeferral deferExistenceChecks(final MutableDocument document) {
    return openExistenceScope(document, null);
  }

  /** As {@link #deferExistenceChecks(MutableDocument)}, for the named properties only: every other one is still checked. */
  public static ExistenceDeferral deferExistenceChecks(final MutableDocument document, final Set<String> properties) {
    return openExistenceScope(document, Objects.requireNonNull(properties, "properties"));
  }

  private static ExistenceDeferral openExistenceScope(final MutableDocument document, final Set<String> properties) {
    Objects.requireNonNull(document, "document");
    final ExistenceScope scope = new ExistenceScope(document, properties, EXISTENCE_DEFERRALS.get());
    EXISTENCE_DEFERRALS.set(scope);
    return scope;
  }

  private static boolean existenceCheckDeferred(final MutableDocument document, final Property p) {
    for (ExistenceScope scope = EXISTENCE_DEFERRALS.get(); scope != null; scope = scope.enclosing)
      if (!scope.closed && (scope.properties == null || scope.properties.contains(p.getName())) && scope.covers(document))
        return true;
    return false;
  }

  /**
   * Refuses {@code document} when it does not satisfy an existence constraint ({@code MANDATORY}, {@code NOTNULL}) of its type: the
   * check an {@link #deferExistenceChecks(MutableDocument) existence deferral} owes, made on the record as it is once the write that
   * completes it has been applied.
   */
  public static void requireExistenceConstraints(final Document document) throws ValidationException {
    for (final Property p : existenceConstrainedProperties(document.getType())) {
      final ExistenceConstraint unmet = unmetExistenceConstraint(document, p);
      if (unmet == ExistenceConstraint.MANDATORY)
        throwValidationException(document.getType(), p, ValidationException.Kind.MANDATORY, "is mandatory, but not found on record: " + document);
      else if (unmet != null)
        throwValidationException(document.getType(), p, ValidationException.Kind.NOT_NULL, "cannot be null, record: " + document);
    }
  }

  public static void validate(final MutableDocument document) throws ValidationException {
    // An embedded document too: it is validated with its owner, and its type can be older than the one of the owner (issue #16329)
    document.useCurrentType();
    document.checkForLazyLoadingProperties();
    // One shared deadline for every REGEXP-constrained property on this document (issue #5886 follow-up): each
    // property getting its own full regexTimeout budget would let a document with N such properties, each
    // crafted to backtrack catastrophically, cost up to N * regexTimeout instead of one bounded validation -
    // the same N-times-timeout shape closed everywhere else in this issue, reopened here at the property level.
    // Computed lazily on the first REGEXP-constrained property encountered, not unconditionally: most document
    // types have none, and this runs on every insert/update, so paying System.nanoTime() + the overflow-safe
    // arithmetic in newDeadline() for types that never use REGEXP at all would be pure waste on that hot path.
    long regexDeadline = 0;
    boolean regexDeadlineComputed = false;
    boolean deferred = false;
    for (Property entry : document.getType().getPolymorphicProperties()) {
      if (!regexDeadlineComputed && entry.getRegexp() != null) {
        regexDeadline = TimeBoundRegex.newDeadline(GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(document.getDatabase()));
        regexDeadlineComputed = true;
      }
      deferred |= validateFieldInternal(document, entry, regexDeadline);
    }

    // The document satisfies every existence constraint it has: if it was provisional - created moments ago by this
    // same statement, missing a property a later clause was going to supply (issue #7945) - this is the write that
    // completed it, and the end-of-statement check has nothing left to do for it. Skipped entirely unless some
    // statement somewhere in this JVM is holding a provisional record right now, so the ordinary write path pays
    // one volatile read.
    if (!deferred && DeferredExistenceChecks.anyScopeArmed() && document.getIdentity() != null)
      DeferredExistenceChecks.completed(document);
  }

  /**
   * Validates a single field in isolation, outside the context of a whole-document {@link #validate}. Computes
   * its own {@code regexTimeout} deadline; callers validating multiple fields of the same document should use
   * {@link #validateField(MutableDocument, Property, long)} with one shared deadline instead, the way
   * {@link #validate} does, so a document with several REGEXP-constrained properties is bounded once rather
   * than once per property.
   */
  public static void validateField(final MutableDocument document, final Property p) throws ValidationException {
    validateField(document, p, TimeBoundRegex.newDeadline(GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(document.getDatabase())));
  }

  /**
   * Validates one field, discarding whether the check was deferred - see {@link DeferredExistenceChecks}. That is
   * correct for a caller validating a whole document field by field, which is what {@link #validate} does and the
   * reason this overload exists. A caller validating a single field in isolation, in the middle of an openCypher
   * write statement, would register the record as provisional without anything ever reporting it complete again,
   * leaving it to be taken back at the end of the statement; no caller does that today.
   */
  public static void validateField(final MutableDocument document, final Property p, final long regexDeadline) throws ValidationException {
    validateFieldInternal(document, p, regexDeadline);
  }

  /**
   * The kinds of existence constraint a property can carry, i.e. the ones that are about the property being there
   * at all rather than about the value it holds.
   */
  public enum ExistenceConstraint {
    MANDATORY, NOT_NULL
  }

  /**
   * The existence constraint the document fails to satisfy on this property, or null when it satisfies both.
   * <p>
   * The single definition of that rule. It has three callers who must agree on it exactly: the write path below,
   * which refuses (or defers) the write; {@link DeferredExistenceChecks}, which asks the same question again of the
   * same record once the statement that deferred it has finished; and {@code DatabaseChecker}, which asks it of
   * every record already in the database (issue #7952). Written three times, a later constraint kind added to one
   * would be silently invisible to the others - which is the drift this method exists to make impossible. Only the
   * rule is shared; the write path phrases its own error, because it is raised at a different moment and says a
   * different thing about the record - the two that describe a record already written share
   * {@link #describeUnmetExistenceConstraint}.
   * <p>
   * Takes a {@link Document} rather than a {@link MutableDocument} because the end-of-statement caller re-reads the
   * record and holds the immutable form; nothing in the rule needs more than {@code has()} and {@code get()}.
   */
  public static ExistenceConstraint unmetExistenceConstraint(final Document document, final Property p) {
    return unmetExistenceConstraint(document, p.getName(), p.isMandatory(), p.isNotNull());
  }

  /**
   * Refuses a null written to a NOTNULL property by a write path that never stores the null it is given: openCypher removes
   * the property on {@code SET n += {p: null}} and leaves it out on {@code CREATE (n {p: null})}, so the presence-based rule
   * of {@link #unmetExistenceConstraint} would never see the null, and the write SQL refuses would be accepted (issue
   * #13227). The caller asks before it writes anything, so a refused statement leaves nothing behind. A removal
   * ({@code REMOVE n.p}) is not a null write and is not checked here.
   *
   * @param type         the type of the record written, null when unknown (nothing is checked then)
   * @param propertyName the property the null is written to
   * @param record       the record written, only for the message: null for a record not created yet
   */
  public static void requireNullAllowed(final DocumentType type, final String propertyName, final Document record)
      throws ValidationException {
    if (type == null || propertyName == null)
      return;
    if (type.getPolymorphicPropertyIfExists(propertyName) == null)
      return;
    // every declaration the record is held to, not only the first one: two super types can both declare the name (#14766)
    for (final Property p : type.getPolymorphicProperties())
      if (p.isNotNull() && propertyName.equals(p.getName()))
        throwValidationException(type, p, ValidationException.Kind.NOT_NULL,
            record != null ? "cannot be null, record: " + record : "cannot be null");
  }

  /**
   * The same rule for constraint flags the property does not carry yet: lets a caller that is about to add MANDATORY or
   * NOTNULL ask whether a stored record would violate it (#8943) without changing the schema first.
   */
  public static ExistenceConstraint unmetExistenceConstraint(final Document document, final String name, final boolean mandatory,
      final boolean notNull) {
    if (mandatory && !document.has(name))
      return ExistenceConstraint.MANDATORY;
    if (notNull && document.has(name) && document.get(name) == null)
      return ExistenceConstraint.NOT_NULL;
    return null;
  }

  /**
   * The value constraints a stored record is checked against when a constraint is about to be declared over existing
   * records (#9112). Only the constraints being added are set, so an {@code ALTER PROPERTY ... MAX} asks nothing about
   * the others.
   *
   * @param checkType whether the stored value has to be readable as the property's declared type
   * @param min       lower bound, or null
   * @param max       upper bound, or null
   * @param regexp    pattern the value has to match, or null
   */
  public record StoredValueConstraints(boolean checkType, String min, String max, String regexp, Pattern pattern,
                                       long regexTimeoutMs) {
    /**
     * Compiles the pattern once, so the scan over a whole type does not compile it per record, and refuses an invalid one
     * up front rather than only when the first record is read.
     */
    public static StoredValueConstraints of(final Database database, final boolean checkType, final String min,
        final String max, final String regexp) {
      final Pattern pattern;
      try {
        pattern = regexp != null ? Pattern.compile(regexp) : null;
      } catch (final PatternSyntaxException e) {
        throw new InvalidArgumentException("Invalid regular expression '" + regexp + "': " + e.getMessage(), e);
      }
      // read once per scan, not per record
      return new StoredValueConstraints(checkType, min, max, regexp, pattern,
          regexp != null ? GlobalConfiguration.COMMAND_REGEX_TIMEOUT.getValueAsLong(database) : 0L);
    }

    public static StoredValueConstraints of(final Database database, final Property p) {
      return of(database, true, p.getMin(), p.getMax(), p.getRegexp());
    }

    /**
     * @return false when no stored value can violate these constraints on a property of this type, so a scan would read
     * every record for nothing
     */
    public boolean canBeViolatedOn(final Property p) {
      final Type type = p.getType();
      return checkType && (isScalarType(type) || type == Type.STRING || isShapeCheckedType(type)) || min != null || max != null
          || regexp != null;
    }
  }

  /**
   * Checks the value a record ALREADY HOLDS for a property against constraints that are about to be declared, and throws
   * a {@link ValidationException} naming the property and the value when it does not satisfy them (#9112). The value is
   * first read the way the write path would read it, so an INTEGER stored before a LONG declaration is a legal LONG, while
   * {@code 'abc'} or {@code true} is not under an INTEGER one. A value that reads as the declared type but is not of it in the
   * way a scan compares it, a text under any type but STRING, a number under a BOOLEAN, or a FLOAT, DOUBLE or DECIMAL under another
   * of the three, is refused too: the record would keep it as it is and an index on the property would disagree with a scan
   * (issues #10204, #14795, #15826). An integer is accepted under the three when it reads as the same number.
   * <p>
   * Existence (MANDATORY / NOTNULL) is not part of this: it has its own rule, {@link #unmetExistenceConstraint}.
   * A LIST, MAP, EMBEDDED or LINK declaration (with or without {@code OF}) holds the stored value to exactly the check the save path
   * applies to it, without converting it first: the save of a record that only touches another property hands the stored value
   * to that check as it is, so a shape it refuses would make every later write of the record fail (issue #12932).
   */
  public static void validateStoredValue(final Document document, final Property p, final StoredValueConstraints constraints) {
    validateStoredValue(document, p, constraints, document.get(p.getName()));
  }

  /** As the check above, of a value the record does not hold under the name of {@code p} (yet). */
  static void validateStoredValue(final Document document, final Property p, final StoredValueConstraints constraints,
      final Object stored) {
    if (stored == null)
      return;

    final Type type = p.getType();
    // Every value has a string form, so converting cannot be what accepts it: an index on the property compares its keys as
    // text, while a scan compares the stored number, date or boolean natively, and the two disagree on ranges and order
    // (issue #10204)
    if (type == Type.STRING && constraints.checkType() && !(stored instanceof String)) {
      final String property = Identifier.quote(p.getName());
      throwValidationException(document.getType(), p, ValidationException.Kind.TYPE, "is declared as STRING but a stored value is a " + stored.getClass()
          .getSimpleName() + ", not a string: " + truncatedValue(stored)
          + " (convert the stored values first, e.g. with UPDATE " + Identifier.quote(document.getTypeName()) + " SET "
          + property + " = " + property + ".asString())");
    }

    Object value = stored;
    if (isScalarType(type)) {
      final Database database = document.getDatabase();
      final Class<?> target = type.getJavaImplementation(database);
      Object converted;
      try {
        converted = Type.convert(database, stored, target, p);
      } catch (final RuntimeException e) {
        converted = null;
      }
      final boolean readable = converted != null && (target.isInstance(converted) || type.isDateOrDateTime() && Type.isDateValue(
          converted));
      if (!readable) {
        if (constraints.checkType())
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "is declared as " + type + " but a stored value cannot be read as such: " + truncatedValue(stored));
        return;
      }
      if (converted instanceof Number narrowed && stored instanceof Number original && isIntegralType(type)
          && !sameIntegralValue(original, narrowed)) {
        // a LONG over an INTEGER declaration, or 3.7 over a SHORT, would be silently truncated: not the same value
        if (constraints.checkType())
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "is declared as " + type + " but a stored value does not fit it without loss: " + stored);
        return;
      }
      if (constraints.checkType() && (stored instanceof String || type == Type.BOOLEAN && !(stored instanceof Boolean)
          || comparesUnlikeItsKey(type, stored))) {
        // Readable is not enough: the record keeps the text (or the number under a BOOLEAN), an index on the property keys the
        // converted value while a scan compares the stored one, and the two disagree on equality, ranges and order. The mirror of
        // the STRING refusal above (issues #10204, #14795). So do a FLOAT, a DOUBLE and a DECIMAL under one another: each equals a
        // different set of numbers (Type.numbersEqual), so 0.1f under a DECIMAL equals (double) 0.1f, which its key 0.1 does not (#15826)
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "is declared as " + type + " but " + describeUnlikeItsKey(document, p.getName(), type, stored));
      }
      value = converted;
    }

    if (isShapeCheckedType(type)) {
      // THE CHECK THE SAVE PATH RUNS ON THE VALUE AS STORED, SO THE TWO CANNOT DISAGREE ABOUT WHAT A RECORD MAY KEEP (#12932)
      try {
        validateEmbeddedValues(document, p, type, stored);
      } catch (final ValidationException e) {
        if (constraints.checkType())
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "is declared as " + type + (p.getOfType() != null ? " OF " + p.getOfType() : "")
                  + " but a stored value cannot be read as such: " + printableValue(stored));
        // Only MIN, MAX or REGEXP is being added (ALTER PROPERTY): skip the record, as an unreadable scalar is skipped above. The
        // bounds of a LIST or a MAP are a number of items, which a value of another shape does not have, and the save path refuses
        // this record for its shape whatever bound or pattern is declared, so neither can decide whether the record still saves
        return;
      }
    }

    if (constraints.pattern() != null && !TimeBoundRegex.matchesUntil(constraints.pattern(),
        regexpTextOrRefuse(document, p, value), TimeBoundRegex.newDeadline(constraints.regexTimeoutMs())))
      throwValidationException(document.getType(), p, ValidationException.Kind.REGEXP,
          "does not match the regular expression '" + constraints.regexp() + "'. Field value is: " + stored);

    if (constraints.min() != null)
      validateMinValue(document, p, value, constraints.min());

    if (constraints.max() != null)
      validateMaxValue(document, p, value, constraints.max());
  }

  /**
   * The text form of a stored value for a refusal message, capped at 100 characters: the value can be a multi-MB text, which would
   * otherwise be copied whole into the exception and the log
   */
  private static String truncatedValue(final Object stored) {
    final String text = String.valueOf(stored);
    return text.length() > 100 ? text.substring(0, 100) + "..." : text;
  }

  /**
   * Whether the two are the same number, one of them being an integer. A FLOAT or a DOUBLE is read by its shortest text, as a scan
   * reads it. NaN and the infinities have no integral value at all, so they never survive a narrowing
   */
  private static boolean sameIntegralValue(final Number original, final Number narrowed) {
    if (isIntegralValue(original) && isIntegralValue(narrowed))
      // the common case, and an allocation-free one
      return original.longValue() == narrowed.longValue();
    if (isIntegralValue(original) && Math.abs(original.doubleValue()) <= 1 << 24)
      // a FLOAT or a DOUBLE holds every integer up to 2^24
      return true;

    final double asDouble = original.doubleValue();
    if (Double.isNaN(asDouble) || Double.isInfinite(asDouble))
      return false;
    return new BigDecimal(original.toString()).compareTo(new BigDecimal(narrowed.toString())) == 0;
  }

  /**
   * Whether a scan compares {@code stored} unlike the key an index on a FLOAT, DOUBLE or DECIMAL property holds for it: a value of
   * another of the three, or an integer that a FLOAT or a DOUBLE reads as another number (possible past 2^24 and 2^53). An index
   * would not find such a record by its own value (issue #15826).
   */
  public static boolean comparesUnlikeItsKey(final Type type, final Object stored) {
    return switch (type) {
      case FLOAT -> stored instanceof Number number && (isIntegralValue(number) ?
          !sameIntegralValue(number, number.floatValue()) :
          !(number instanceof Float));
      case DOUBLE -> stored instanceof Number number && (isIntegralValue(number) ?
          !sameIntegralValue(number, number.doubleValue()) :
          !(number instanceof Double));
      case DECIMAL -> stored instanceof Float || stored instanceof Double;
      default -> false;
    };
  }

  /** What a refusal says about a stored value an index on a property of {@code type} would not compare as a scan does. */
  public static String describeUnlikeItsKey(final Document document, final String propertyName, final Type type, final Object stored) {
    final String property = Identifier.quote(propertyName);
    return "a stored value is a " + stored.getClass().getSimpleName() + ", which an index on it would not compare as a scan does: "
        + truncatedValue(stored) + " (convert the stored values first, e.g. with UPDATE " + Identifier.quote(document.getTypeName())
        + " SET " + property + " = " + property + ".convert('" + type + "'))";
  }

  private static boolean isIntegralValue(final Number value) {
    return value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte;
  }

  private static boolean isIntegralType(final Type type) {
    return type == Type.BYTE || type == Type.SHORT || type == Type.INTEGER || type == Type.LONG;
  }

  /**
   * Refuses a MIN or MAX bound that cannot be read as the property's type, up front, so it is refused over an empty type
   * too instead of failing every later write.
   */
  public static void requireReadableBound(final Database database, final DocumentType owner, final Property p, final String bound, final String side) {
    final String reason = unreadableBound(database, p.getType(), bound);
    if (reason != null)
      throw new InvalidArgumentException("The " + side + " '" + bound + "' of property '" + owner.getName() + "." + p.getName()
          + "' " + reason);
  }

  /**
   * Throws when {@code regexp} cannot serve as the REGEXP of {@code p}, see {@link #unusableRegexp}: the REGEXP twin of
   * {@link #requireReadableBound}, for the paths that check a declaration before applying it.
   */
  public static void requireUsableRegexp(final DocumentType owner, final Property p, final String regexp) {
    requireUsableRegexp(null, owner, p, regexp);
  }

  /**
   * Throws when {@code regexp} cannot serve as the REGEXP of {@code p} in {@code database}, see {@link #unusableRegexp}.
   */
  public static void requireUsableRegexp(final Database database, final DocumentType owner, final Property p,
      final String regexp) {
    final String reason = unusableRegexp(database, p.getType(), regexp);
    if (reason != null)
      throw new InvalidArgumentException("The REGEXP '" + regexp + "' of property '" + owner.getName() + "." + p.getName()
          + "' " + reason);
  }

  /**
   * Why {@code regexp} cannot serve as the REGEXP of a property of {@code type} with the default DATE and DATETIME
   * implementations, or null when it can: {@link #unusableRegexp(Database, Type, String)} without a database.
   */
  public static String unusableRegexp(final Type type, final String regexp) {
    return unusableRegexp(null, type, regexp);
  }

  /**
   * Why {@code regexp} cannot serve as the REGEXP of a property of {@code type}, or null when it can, see
   * {@link #regexpUsability}.
   */
  public static String unusableRegexp(final Database database, final Type type, final String regexp) {
    return regexpUsability(database, type, regexp).refusal();
  }

  /**
   * What is known about {@code regexp} as the REGEXP of a property of {@code type}.
   *
   * @param refusal why the pattern cannot serve, or null when it can
   * @param doubt   when the pattern is not refused, why it may still refuse every value: no value of the type was shown to
   *                match it within the search budget. Null when one was, or when the type has no fixed set of characters
   */
  public record RegexpUsability(String refusal, String doubt) {
    private static final RegexpUsability USABLE = new RegexpUsability(null, null);
  }

  /**
   * Whether {@code regexp} can serve as the REGEXP of a property of {@code type} (issues #9808, #9853, #9990). A pattern is
   * matched against the text form of the value ({@link #regexpText}), which only a scalar and a LINK have: on a BINARY, a
   * LIST, a MAP, an EMBEDDED document or an ARRAY_OF_* it would be a class name, a hash or a bracketed dump no pattern was
   * written for. On a BOOLEAN the text forms are {@code true} and {@code false}, so a pattern matching neither refuses every
   * value. A LINK is written as the RID of the record it points to ({@code #12:0}).
   * <p>
   * A number, a temporal or a RID has a great many text forms, but all of them are written with a small, fixed set of
   * characters and have a known shape ({@link TextForm}): a pattern no string over those characters, of that shape, matches
   * cannot match any value either, and is refused. A pattern some such string matches stays legal ({@code '[0-9]{5}'} on a
   * LONG), even when no actual value happens to be written that way: the form over-approximates the texts, it does not
   * enumerate them. The answer is decided whatever the width of the type for every regular pattern; only a pattern using a
   * back reference or a look-around can be left undecided, and is then not refused but carries a {@code doubt}. Kept next to
   * {@link #unreadableBound}, its MIN/MAX twin.
   *
   * @param database the database the property belongs to, which decides how a DATE or DATETIME value is held (and so
   *                 written as text); null for the default implementations
   */
  public static RegexpUsability regexpUsability(final Database database, final Type type, final String regexp) {
    return regexpUsability(database, type, regexp, true);
  }

  /**
   * @param searchTextForm false to skip the check against the text forms of a number, a temporal or a RID, the one part of
   *                       the check that costs more than a few comparisons: a schema loaded from disk only warns anyway, and
   *                       is loaded on every open and every replicated schema change
   */
  public static RegexpUsability regexpUsability(final Database database, final Type type, final String regexp,
      final boolean searchTextForm) {
    return regexpUsability(type, heldClass(database, type), regexp, searchTextForm);
  }

  /**
   * The same check for a value held as {@code held}, which is how a change of the DATE or DATETIME implementation asks about
   * the class it is about to put in force (issue #9976) before the database holds anything as it.
   */
  public static RegexpUsability regexpUsability(final Type type, final Class<?> held, final String regexp,
      final boolean searchTextForm) {
    return regexpUsability(type, held, regexp, searchTextForm, TimeBoundRegex.newDeadline(REGEXP_SEARCH_TIMEOUT_MS));
  }

  /**
   * @param deadlineNanos when the search over the text forms gives up, leaving the pattern undecided: an absolute
   *                      {@link System#nanoTime()} deadline, see {@link TimeBoundRegex#newDeadline}
   */
  private static RegexpUsability regexpUsability(final Type type, final Class<?> held, final String regexp,
      final boolean searchTextForm, final long deadlineNanos) {
    if (regexp == null)
      return RegexpUsability.USABLE;
    final String noTextForm = noTextForm(type);
    if (noTextForm != null)
      return new RegexpUsability(noTextForm, null);
    if (type == Type.STRING)
      return RegexpUsability.USABLE;

    final Pattern pattern;
    try {
      pattern = Pattern.compile(regexp);
    } catch (final PatternSyntaxException e) {
      return new RegexpUsability("is not a valid regular expression: " + e.getDescription(), null);
    }

    if (type == Type.BOOLEAN) {
      if (!pattern.matcher("true").matches() && !pattern.matcher("false").matches())
        return new RegexpUsability("matches neither 'true' nor 'false', so it would refuse every value of a BOOLEAN", null);
      return RegexpUsability.USABLE;
    }

    if (!searchTextForm)
      return RegexpUsability.USABLE;

    final TextForm form = TextForm.of(held);
    if (form == null)
      return RegexpUsability.USABLE;

    // how a DATE or DATETIME is written depends on the class the database holds it as, so the message names it
    final String typeName = type.isDateOrDateTime() ? type + " (held as " + held.getSimpleName() + ")" : type.toString();
    return switch (form.admits(pattern, REGEXP_SEARCH_MAX_LENGTH, REGEXP_SEARCH_MAX_PROBES, deadlineNanos)) {
      case SATISFIABLE -> RegexpUsability.USABLE;
      case UNSATISFIABLE -> new RegexpUsability(
          "matches no text a value of " + typeName + " can be written as (one of the shape '" + form.shape().pattern()
              + "'), so it would refuse every value", null);
      case UNDECIDED -> new RegexpUsability(null,
          "was not shown to match any text a value of " + typeName + " can be written as (one of the shape '"
              + form.shape().pattern() + "')");
    };
  }

  /**
   * {@link #regexpText}, refusing the write of a value that has no text: a pattern on such a type is refused at declaration
   * time, and a schema written before that rule only loads with a warning, so the write says the same thing the declaration
   * would have said instead of matching the pattern against whatever {@code toString()} the value happens to have.
   */
  private static String regexpTextOrRefuse(final Document document, final Property p, final Object value) {
    final String text = regexpText(p.getType(), value);
    if (text == null)
      throwValidationException(document.getType(), p, null,
          "has the REGEXP '" + p.getRegexp() + "', which " + noTextForm(p.getType()) + ". Remove it with ALTER PROPERTY `"
              + document.getType().getName() + "`.`" + p.getName() + "` REGEXP null");
    return text;
  }

  /**
   * The compiled REGEXP of {@code p}, refusing the write with the remedy when the pattern does not compile: only a schema
   * written before invalid patterns were refused at declaration can carry one, and it loads with a warning.
   */
  private static Pattern regexpPatternOrRefuse(final Document document, final Property p) {
    try {
      return p.getRegexpPattern();
    } catch (final PatternSyntaxException e) {
      throwValidationException(document.getType(), p, null,
          "has the REGEXP '" + p.getRegexp() + "', which is not a valid regular expression: " + e.getDescription()
              + ". Remove it with ALTER PROPERTY `" + document.getType().getName() + "`.`" + p.getName() + "` REGEXP null");
      return null; // unreachable: throwValidationException always throws
    }
  }

  /** The class a value of {@code type} is held as in {@code database}, which is what its text form depends on. */
  private static Class<?> heldClass(final Database database, final Type type) {
    return type == Type.LINK ? RID.class : type.getJavaImplementation(database);
  }

  /** Why a value of {@code type} has no text a pattern can be matched against, or null when it has one. */
  private static String noTextForm(final Type type) {
    return switch (type) {
      case BINARY, LIST, MAP, EMBEDDED, ARRAY_OF_SHORTS, ARRAY_OF_INTEGERS, ARRAY_OF_LONGS, ARRAY_OF_FLOATS, ARRAY_OF_DOUBLES ->
          "is not applicable to type " + type + ": its values have no text form a pattern can describe";
      default -> null;
    };
  }

  /**
   * The text the REGEXP of a property of {@code type} is matched against for {@code value}: the single definition shared by
   * the write path, the check of the records already stored and, through {@link TextForm}, the declaration-time check, so
   * the three cannot disagree about a type (issue #9992). The text of a scalar is its {@code toString()}, the value being
   * held as the property's type by then. A LINK is matched as the RID of the record it points to, whatever the object the
   * link arrived as: a selected record writes itself as {@code #1:0[n=0]}, a RID as {@code #1:0}, and the same link used to
   * pass or fail depending on which of the two it was.
   *
   * @param value the value, never null: a null value is not matched against any pattern
   *
   * @return the text, or null for a type whose values have none ({@link #noTextForm}), which no pattern can be matched
   * against
   */
  public static String regexpText(final Type type, final Object value) {
    if (type == Type.LINK && value instanceof Identifiable identifiable)
      return String.valueOf(identifiable.getIdentity());
    if (noTextForm(type) != null)
      return null;
    return value.toString();
  }

  /**
   * {@link #requireDateConstraintsSatisfiableUnder} for a change of {@code arcadedb.dateImplementation} or
   * {@code arcadedb.dateTimeImplementation} to {@code implementation}, every other date setting staying as it is in force.
   * Shared by {@code ALTER DATABASE} and the {@code set database setting} server command, so the two refuse the same
   * changes (issues #9976, #9949). Any other setting is not checked. The caller holds the database's write lock, which
   * {@code ALTER PROPERTY} takes too, so a pattern declared meanwhile is either checked here or checked against the new class.
   *
   * @param described the setting being changed and its new value, for the message
   */
  public static void requireDateImplementationChangeSatisfiable(final DatabaseInternal database,
      final GlobalConfiguration setting, final Class<?> implementation, final String described) {
    if (setting != GlobalConfiguration.DATE_IMPLEMENTATION && setting != GlobalConfiguration.DATE_TIME_IMPLEMENTATION)
      return;
    final BinarySerializer serializer = database.getSerializer();
    requireDateConstraintsSatisfiableUnder(database, described,
        setting == GlobalConfiguration.DATE_IMPLEMENTATION ? implementation : serializer.getDateImplementation(),
        setting == GlobalConfiguration.DATE_TIME_IMPLEMENTATION ? implementation : serializer.getDateTimeImplementation(),
        database.getSchema().getDateTimeFormat(), database.getSchema().getDateFormat());
  }

  /**
   * Refuses a change of how the database holds or reads dates that would leave a DATE or DATETIME property with a constraint
   * no value can satisfy (issue #9976). A REGEXP is matched against the text of the value, and that text is the
   * {@code toString()} of the class the database holds the value as, which {@code arcadedb.dateImplementation} and
   * {@code arcadedb.dateTimeImplementation} decide for the whole database: a pattern checked against one class at its
   * declaration can match no text of the next one. A MIN or MAX is read through {@code arcadedb.dateFormat} and
   * {@code arcadedb.dateTimeFormat} on every write, and a bound written in the old pattern can be unreadable in the new one.
   * Either way every later write of the property would fail, which is what the declaration-time checks exist to prevent, so
   * the change is refused naming the properties, before anything is changed. A pattern only left undecided under the new
   * class is not refused but logged, as at its declaration.
   * <p>
   * The arguments are the settings as they would be after the change; only a property whose held class or whose patterns
   * change is checked, so a constraint the change does not touch never blocks it.
   *
   * @param setting the setting being changed and its new value, for the message
   */
  public static void requireDateConstraintsSatisfiableUnder(final Database database, final String setting,
      final Class<?> dateImplementation, final Class<?> dateTimeImplementation, final String dateTimeFormat,
      final String dateFormat) {
    final Schema schema = database.getSchema();
    // one walk for both kinds of change: ALTER DATABASE on an implementation passes the formats in force, so only the
    // patterns are checked, and the schema's format setters pass the implementations in force, so only the bounds are
    final boolean formatsChanged = !dateTimeFormat.equals(schema.getDateTimeFormat()) || !dateFormat.equals(
        schema.getDateFormat());

    // one deadline for the whole walk, which runs under the write lock: however many properties carry a pattern, the lock
    // is held for one search budget at most, and a pattern the budget did not settle is only warned about
    final long deadline = TimeBoundRegex.newDeadline(REGEXP_SEARCH_TIMEOUT_MS);
    final List<String> broken = new ArrayList<>();
    for (final DocumentType type : schema.getTypes())
      for (final Property p : type.getProperties()) {
        final Class<?> held = heldClassUnder(p.getType(), dateImplementation, dateTimeImplementation);
        if (held == null)
          continue;
        final String named = type.getName() + "." + p.getName();

        if (p.getRegexp() != null && held != p.getType().getJavaImplementation(database)) {
          final RegexpUsability usability = regexpUsability(p.getType(), held, p.getRegexp(), true, deadline);
          if (usability.refusal() != null) {
            // a pattern the class in force refuses too predates the declaration-time check, and is not this change's doing
            if (regexpUsability(p.getType(), p.getType().getJavaImplementation(database), p.getRegexp(), true, deadline)
                .refusal() == null)
              broken.add(named + ": the REGEXP '" + p.getRegexp() + "' " + usability.refusal());
          } else if (usability.doubt() != null)
            LogManager.instance().log(DocumentValidator.class, Level.WARNING,
                "After %s the REGEXP '%s' of property '%s' %s: if no value matches it, every write of the property fails. Remove it with ALTER PROPERTY `%s`.`%s` REGEXP null",
                setting, p.getRegexp(), named, usability.doubt(), type.getName(), p.getName());
        }

        if (formatsChanged) {
          checkDateBound(database, named, "MIN", p.getMin(), dateTimeFormat, dateFormat, broken);
          checkDateBound(database, named, "MAX", p.getMax(), dateTimeFormat, dateFormat, broken);
        }
      }

    if (!broken.isEmpty())
      throw new InvalidArgumentException("Cannot set " + setting + ": " + (broken.size() == 1 ? "a property" : broken.size()
          + " properties") + " would be left with a constraint no value can satisfy, and every write of it would fail. "
          + String.join("; ", broken) + ". Change or remove the constraint first (ALTER PROPERTY ... REGEXP null, MIN null, MAX null)");
  }

  /**
   * The REGEXP of a DATE or DATETIME property that matches no text a value of the class the database holds it as NOW can be
   * written as, so that every write of the property fails (issue #10104). The check {@link #requireDateConstraintsSatisfiableUnder}
   * makes before a change, run after one instead: for the routes that put a class in force without a statement that can refuse
   * - the context configuration an open reads, the public setters of the serializer, the apply of a replicated setting - and
   * cannot be made to, since an open must not fail over a constraint. Only a pattern shown to match nothing is reported, not one
   * the search could not settle, which {@link #requireDateConstraintsSatisfiableUnder} already warns about at the change.
   * <p>
   * The pattern was declared against some class, and the schema does not record which one, so every pattern is checked against
   * the class in force. One search budget serves the whole walk, and a schema with no pattern on a date property - nearly all of
   * them - costs a pass over its properties.
   *
   * @return one message per property, each naming it and the remedy, empty when every pattern can still match
   */
  public static List<String> findUnsatisfiableDateRegexps(final DatabaseInternal database) {
    final BinarySerializer serializer = database.getSerializer();
    List<String> found = null;
    long deadline = 0L;
    for (final DocumentType type : database.getSchema().getTypes())
      for (final Property p : type.getProperties()) {
        if (p.getRegexp() == null)
          continue;
        final Class<?> held = heldClassUnder(p.getType(), serializer.getDateImplementation(), serializer.getDateTimeImplementation());
        if (held == null)
          continue;

        if (found == null) {
          found = new ArrayList<>();
          // one deadline for the whole walk, started when the first pattern is searched
          deadline = TimeBoundRegex.newDeadline(REGEXP_SEARCH_TIMEOUT_MS);
        }
        final String refusal = regexpUsability(p.getType(), held, p.getRegexp(), true, deadline).refusal();
        if (refusal != null)
          found.add("the REGEXP '" + p.getRegexp() + "' of property '" + type.getName() + "." + p.getName() + "' " + refusal
              + ": every write of the property fails. Remove it with ALTER PROPERTY `" + type.getName() + "`.`" + p.getName()
              + "` REGEXP null, or hold the value as the class the pattern was written for (arcadedb.dateImplementation, "
              + "arcadedb.dateTimeImplementation)");
      }
    return found == null ? List.of() : found;
  }

  /**
   * Logs, one WARNING per property, what {@link #findUnsatisfiableDateRegexps} finds.
   *
   * @param cause what put the class in force, for the message
   */
  public static void warnAboutUnsatisfiableDateRegexps(final DatabaseInternal database, final String cause) {
    for (final String finding : findUnsatisfiableDateRegexps(database))
      LogManager.instance().log(DocumentValidator.class, Level.WARNING, "After %s, %s", cause, finding);
  }

  /**
   * The class a value of {@code type} is held as when DATE is held as {@code dateImplementation} and DATETIME as
   * {@code dateTimeImplementation}, or null for a type those two settings do not decide. The one place the mapping is
   * written for the checks of a change of them, mirroring {@link Type#getJavaImplementation}; a test holds the two to
   * agree on every type.
   */
  static Class<?> heldClassUnder(final Type type, final Class<?> dateImplementation, final Class<?> dateTimeImplementation) {
    return switch (type) {
      case DATE -> dateImplementation;
      case DATETIME, DATETIME_SECOND -> dateTimeImplementation;
      case DATETIME_MICROS, DATETIME_NANOS -> BinarySerializer.subMillisDateTimeImplementation(dateTimeImplementation);
      default -> null;
    };
  }

  /** Adds to {@code broken} a bound the formats in force read and the new ones would not. */
  private static void checkDateBound(final Database database, final String named, final String side, final String bound,
      final String dateTimeFormat, final String dateFormat, final List<String> broken) {
    // a bound the formats in force cannot read either predates the declaration-time check
    if (bound != null && !readableDate(database, bound, dateTimeFormat, dateFormat) && readableDate(database, bound,
        database.getSchema().getDateTimeFormat(), database.getSchema().getDateFormat()))
      broken.add(named + ": the " + side + " '" + bound + "' cannot be read as a date with the date format '" + dateFormat
          + "' and the datetime format '" + dateTimeFormat + "'");
  }

  private static boolean readableDate(final Database database, final String text, final String dateTimeFormat,
      final String dateFormat) {
    try {
      Type.parseDate(database, text, dateTimeFormat, dateFormat);
      return true;
    } catch (final RuntimeException e) {
      return false;
    }
  }

  /**
   * @return false for a type whose values have no order and no size, so a MIN or MAX on it could never be checked: the
   * write path would refuse every value (issue #9026)
   */
  public static boolean isBoundApplicable(final Type type) {
    return switch (type) {
      case BOOLEAN, LINK, EMBEDDED, OFFSET_TIME, LOCAL_TIME, ZONED_DATETIME, DURATION -> false;
      default -> true;
    };
  }

  /**
   * What a MIN or MAX measures on a property of {@code type} (a length, a size, a value), or null for a type that takes no
   * bound. Kept next to {@link #unreadableBound}, which groups the types the same way, so the two stay in step when a type is
   * added. Two types with the same measure read a bound with the same meaning (#9645).
   */
  public static String boundMeasure(final Type type) {
    if (!isBoundApplicable(type))
      return null;
    return switch (type) {
      case STRING -> "number of characters";
      case BINARY -> "number of bytes";
      case LIST, MAP, ARRAY_OF_SHORTS, ARRAY_OF_INTEGERS, ARRAY_OF_LONGS, ARRAY_OF_FLOATS, ARRAY_OF_DOUBLES -> "number of items";
      case BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL -> "numeric value";
      case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> "date";
      // a type no case above names takes no bound this method knows how to compare: refuse rather than call two of them equal
      default -> null;
    };
  }

  /**
   * Why {@code bound} cannot serve as a MIN or MAX of a property of {@code type}, or null when it can. The bound is parsed
   * exactly the way {@link #validateMinValue}/{@link #validateMaxValue} parse it on every write, so a bound accepted here
   * never makes a later write fail on the bound itself (issue #9026): an INTEGER bound must be an int, not merely
   * something {@link Type#convert} could round to one.
   */
  public static String unreadableBound(final Database database, final Type type, final String bound) {
    if (bound == null)
      return null;
    try {
      switch (type) {
      case STRING, BINARY, LIST, MAP, ARRAY_OF_SHORTS, ARRAY_OF_INTEGERS, ARRAY_OF_LONGS, ARRAY_OF_FLOATS, ARRAY_OF_DOUBLES -> {
        // a length, a size
        final String unit = type == Type.STRING ? "characters" : type == Type.BINARY ? "bytes" : "items";
        final int size;
        try {
          size = Integer.parseInt(bound);
        } catch (final NumberFormatException e) {
          return "cannot be read as a number of " + unit;
        }
        if (size < 0)
          return "cannot be a negative number of " + unit;
      }
      case LONG -> Long.parseLong(bound);
      case INTEGER, SHORT, BYTE -> Integer.parseInt(bound);
      case FLOAT, DOUBLE -> {
        // NaN compares false against everything, so a NaN bound would never be enforced
        if (Double.isNaN(type == Type.FLOAT ? Float.parseFloat(bound) : Double.parseDouble(bound)))
          return "cannot be NaN";
      }
      case DECIMAL -> new BigDecimal(bound);
      case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> {
        if (Type.convert(database, bound, Date.class) == null)
          return "cannot be read as a date";
      }
      default -> {
      }
      }
    } catch (final RuntimeException e) {
      return "cannot be read as " + type;
    }
    return null;
  }

  private static boolean isScalarType(final Type type) {
    return switch (type) {
      case BOOLEAN, BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE, DECIMAL, DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS,
           DATETIME_NANOS -> true;
      default -> false;
    };
  }

  /**
   * The types whose stored value the save path refuses for its shape alone, whatever the other properties of the record:
   * {@link #validateEmbeddedValues} refuses a value that is not a list, a map or an embedded document of the declared type, and
   * a LINK that holds an embedded document (or, with {@code OF}, anything but a link to a record of that type). A BINARY or an
   * ARRAY_OF_* is not one of them: a stored value of another shape still saves.
   */
  private static boolean isShapeCheckedType(final Type type) {
    return type == Type.LIST || type == Type.MAP || type == Type.EMBEDDED || type == Type.LINK;
  }

  /**
   * The properties of a type that carry an existence constraint at all - the only ones
   * {@link #unmetExistenceConstraint} can answer anything but null for - polymorphic properties included.
   * <p>
   * Empty for a type that declares none, and that is what it is for (issue #7952): it lets a whole-database scan
   * decide it has no question to ask of a type WITHOUT reading a single record of it, which is how the check stays
   * free for the databases - the large majority - that define no {@code MANDATORY}/{@code NOTNULL} property.
   * <p>
   * An array rather than a list because the caller is a per-record scan loop: it walks this once per record and an
   * iterator per record is an allocation per record on the one path whose cost is proportional to the size of the
   * database. Computed once per type by the caller, never per record.
   */
  public static Property[] existenceConstrainedProperties(final DocumentType type) {
    return type.getPolymorphicProperties().stream()
        .filter(p -> p.isMandatory() || p.isNotNull())
        .toArray(Property[]::new);
  }

  /**
   * How one unsatisfied existence constraint reads for a record that IS ALREADY IN THE DATABASE, or null when the
   * record satisfies it. Shared by the two callers that describe such a record - {@link DeferredExistenceChecks} at
   * the end of the statement that left it incomplete, and {@code DatabaseChecker} when a scan meets it later
   * (#7952) - so an operator reads the same sentence about the same defect whichever of them reported it.
   * <p>
   * Names the property and not the value, deliberately: a NOT NULL violation has no value to quote, and a MANDATORY
   * one has no property to quote it from. The RID is left to the caller, which has its own place for it.
   */
  public static String describeUnmetExistenceConstraint(final Document record, final Property property) {
    return describeUnmetExistenceConstraint(record, property.getName(), unmetExistenceConstraint(record, property));
  }

  /** The sentence for a constraint already found unmet, so a caller that tested prospective flags words it the same way. */
  public static String describeUnmetExistenceConstraint(final Document record, final String propertyName,
      final ExistenceConstraint unmet) {
    if (unmet == null)
      return null;

    final String named = "property '" + record.getType().getName() + "." + propertyName + "'";
    return unmet == ExistenceConstraint.MANDATORY ?
        named + " is mandatory, but was never set" :
        named + " cannot be null";
  }

  /**
   * @return true when an existence constraint the document does not satisfy has been deferred to the end of the
   * statement instead of being raised here - see {@link DeferredExistenceChecks}
   */
  private static boolean validateFieldInternal(final MutableDocument document, final Property p, final long regexDeadline)
      throws ValidationException {
    boolean deferred = false;

    final ExistenceConstraint unmetExistence = unmetExistenceConstraint(document, p);
    if (unmetExistence != null) {
      if (existenceCheckDeferred(document, p) || DeferredExistenceChecks.defer(document))
        deferred = true;
      else if (unmetExistence == ExistenceConstraint.MANDATORY)
        throwValidationException(document.getType(), p, ValidationException.Kind.MANDATORY, "is mandatory, but not found on record: " + document);
      else
        // NULLITY
        throwValidationException(document.getType(), p, ValidationException.Kind.NOT_NULL, "cannot be null, record: " + document);
    }

    final Object fieldValue = document.get(p.getName());

    if (fieldValue != null) {
      final Pattern regexp = regexpPatternOrRefuse(document, p);
      if (regexp != null && !(p.getType() == Type.LINK && linkTargetTypeCheckDeferred()))
        // REGEXP - bounded against catastrophic backtracking (issue #5886): this runs on every insert/update of
        // a validated property, reachable through any write path (REST, any wire protocol) with no query
        // privileges needed, so an admin-defined pattern with a vulnerable shape (classic email/URL validation
        // regexes are notorious for this) combined with an attacker-supplied field value is enough to hang a
        // worker thread indefinitely.
        if (!TimeBoundRegex.matchesUntil(regexp, regexpTextOrRefuse(document, p, fieldValue), regexDeadline))
          // the pattern matched, not a second read of the property that a concurrent ALTER PROPERTY may have changed
          throwValidationException(document.getType(), p, ValidationException.Kind.REGEXP,
              "does not match the regular expression '" + regexp.pattern() + "'. Field value is: " + fieldValue + ", record: "
                  + document);

      final Type propertyType = p.getType();

      if (propertyType != null) {
        validateEmbeddedValues(document, p, propertyType, fieldValue);
      }

      if (p.getMin() != null) {
        validateMinValue(document, p, fieldValue, p.getMin());
      }

      if (p.getMax() != null) {
        validateMaxValue(document, p, fieldValue, p.getMax());
      }
    }

    if (p.isReadonly() && !readonlyCheckDeferred(document, p)) {
      if (document.isDirty() && document.getIdentity() != null) {
        // document.getDatabase() returns the wrapper instance (e.g. RaftReplicatedDatabase) when
        // the database is HA-wrapped, so we must unwrap to the embedded LocalDatabase before
        // calling LocalDatabase-specific APIs. Issue #4144.
        final LocalDatabase embedded = (LocalDatabase) ((DatabaseInternal) document.getDatabase()).getEmbedded();
        final Document originalDocument = embedded.getOriginalDocument(document);
        final Object originalFieldValue = originalDocument.get(p.getName());
        if (!sameReadonlyValue(fieldValue, originalFieldValue) && !isReadonlyValueOfDeferredWrite(embedded, document, p, fieldValue))
          throwValidationException(document.getType(), p, ValidationException.Kind.READONLY,
              "is immutable and cannot be altered. Field value is: " + printableValue(fieldValue));
      } else if (document.isDirty() && document instanceof EmbeddedDocument && document.getBuffer() != null) {
        // #14768: an embedded document has no identity, but one read from the stored content of its owner keeps that image as its
        // buffer (ImmutableEmbeddedDocument.modify() copies it in), and that image holds the original value. One created now has no
        // buffer: its values are its first ones, as a record's are on create. getBuffer() and not getStoredBuffer() on purpose: when an
        // after-read listener rewrote the owner (#12579) this image is the listener's content, the same one the current values were
        // decoded from, so both sides of the comparison are values of one rendering (the stored bytes would differ on every check)
        final Binary stored = document.getBuffer().slice();
        final Document originalDocument = (Document) ((DatabaseInternal) document.getDatabase()).getRecordFactory()
            .newImmutableRecord(document.getDatabase(), document.getType(), null, stored, null);
        if (!sameReadonlyValue(fieldValue, originalDocument.get(p.getName())))
          throwValidationException(document.getType(), p, ValidationException.Kind.READONLY,
              "is immutable and cannot be altered. Field value is: " + printableValue(fieldValue));
      }
    }

    return deferred;
  }

  private static boolean isReadonlyValueOfDeferredWrite(final LocalDatabase database, final MutableDocument document, final Property p,
      final Object fieldValue) {
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null && tx.isActive() && tx.isReadonlyValueOfDeferredWrite(document.getIdentity(), p.getName(), fieldValue);
  }

  /**
   * Called by an update the transaction has just queued for its commit (issue #12612): the READONLY properties a deferral scope of the
   * calling thread opened for this very {@code document} were written by this update as the second half of the record's creation
   * ({@link #deferReadonlyChecks}), so the values it wrote stay allowed for the rest of the transaction, the commit included, as well
   * as the stored ones. Only a write that completed is remembered: one a later check, a listener or an index refused leaves nothing. A
   * snapshot of the value is kept, so that changing a container in place afterwards does not change what is allowed. Costs one volatile
   * read unless a restore holds a deferral open.
   */
  static void rememberReadonlyValuesOfDeferredWrite(final TransactionContext tx, final MutableDocument document) {
    if (READONLY_DEFERRING_THREADS.get() == 0 || document.getIdentity() == null)
      return;
    for (ReadonlyScope scope = READONLY_DEFERRALS.get(); scope != null; scope = scope.enclosing)
      if (scope.document == document)
        for (final String name : scope.properties)
          if (isDeclaredReadonly(document.getType(), name))
            tx.setReadonlyValueOfDeferredWrite(document.getIdentity(), name, readonlySnapshot(document.get(name)));
  }

  /**
   * Whether any declaration of {@code name} the records of {@code type} are held to is READONLY: two super types can both declare the
   * name, and the validation checks each declaration, not only the first one along the lineage (#14766).
   */
  private static boolean isDeclaredReadonly(final DocumentType type, final String name) {
    for (final Property p : type.getPolymorphicProperties())
      if (p.isReadonly() && name.equals(p.getName()))
        return true;
    return false;
  }

  /**
   * A copy of {@code value} that compares as it does with {@link #sameReadonlyValue} and that no change made in place to the original
   * reaches: arrays, lists, maps and embedded documents are copied, recursively. Everything else is kept as it is.
   */
  static Object readonlySnapshot(final Object value) {
    return switch (value) {
      case null -> null;
      case Object[] array -> {
        final Object[] copy = array.clone();
        for (int i = 0; i < copy.length; i++)
          copy[i] = readonlySnapshot(copy[i]);
        yield copy;
      }
      case byte[] array -> array.clone();
      case short[] array -> array.clone();
      case int[] array -> array.clone();
      case long[] array -> array.clone();
      case float[] array -> array.clone();
      case double[] array -> array.clone();
      case boolean[] array -> array.clone();
      case char[] array -> array.clone();
      case List<?> list -> {
        final List<Object> copy = new ArrayList<>(list.size());
        for (final Object item : list)
          copy.add(readonlySnapshot(item));
        yield copy;
      }
      case Map<?, ?> map -> {
        final Map<Object, Object> copy = new LinkedHashMap<>(map.size());
        for (final Map.Entry<?, ?> entry : map.entrySet())
          copy.put(entry.getKey(), readonlySnapshot(entry.getValue()));
        yield copy;
      }
      // a document of its own, holding no buffer and bound to no record: only compared, never saved
      case EmbeddedDocument embedded -> MutableEmbeddedDocument.detachedCopyOf(embedded, DocumentValidator::readonlySnapshot);
      default -> value;
    };
  }

  /**
   * Content equality for the READONLY check (issue #9023). BINARY and ARRAY_OF_* values are Java arrays, whose
   * {@code equals()} is identity, and the current and stored values are always two independently deserialized
   * instances: comparing them with {@link Objects#equals} refused every update of the record, even one that did not
   * touch the property. Arrays are compared by content, and lists, maps and embedded documents element by element, so
   * an array nested inside them is compared the same way.
   */
  public static boolean sameReadonlyValue(final Object a, final Object b) {
    if (a == b)
      return true;
    if (a == null || b == null)
      return false;

    if (a.getClass().isArray() || b.getClass().isArray()) {
      if (a instanceof Object[] aa && b instanceof Object[] ba) {
        if (aa.length != ba.length)
          return false;
        for (int i = 0; i < aa.length; i++)
          if (!sameReadonlyValue(aa[i], ba[i]))
            return false;
        return true;
      }
      // PRIMITIVE ARRAYS OF THE SAME COMPONENT TYPE ARE COMPARED BY CONTENT, ANY OTHER MIX IS A CHANGE
      return Objects.deepEquals(a, b);
    }

    if (a instanceof List<?> al && b instanceof List<?> bl) {
      if (al.size() != bl.size())
        return false;
      final Iterator<?> ai = al.iterator();
      final Iterator<?> bi = bl.iterator();
      while (ai.hasNext())
        if (!sameReadonlyValue(ai.next(), bi.next()))
          return false;
      return true;
    }

    if (a instanceof Map<?, ?> am && b instanceof Map<?, ?> bm)
      return sameReadonlyMap(am, bm);

    if (a instanceof EmbeddedDocument ad && b instanceof EmbeddedDocument bd)
      return Objects.equals(ad.getTypeName(), bd.getTypeName()) && sameReadonlyMap(ad.toMap(false), bd.toMap(false));

    // the same number in another class (an Integer from SQL, a Long from Cypher) or a DECIMAL with another scale (1.5, 1.50) is no
    // change (issue #14640). Two numbers of one other class keep equals(). -0.0 and 0.0 stay distinct in every pair: the comparison
    // by value reads a negative zero as 0, so its sign is checked apart
    if (a instanceof Number an && b instanceof Number bn && (a.getClass() != b.getClass() || a instanceof BigDecimal))
      return BinaryComparator.compareNumbers(an, bn) == 0 && isNegativeZero(an) == isNegativeZero(bn);

    return a.equals(b);
  }

  private static boolean isNegativeZero(final Number value) {
    return value instanceof Double d ?
        Double.doubleToRawLongBits(d) == Long.MIN_VALUE :
        value instanceof Float f && Float.floatToRawIntBits(f) == Integer.MIN_VALUE;
  }

  private static boolean sameReadonlyMap(final Map<?, ?> a, final Map<?, ?> b) {
    if (a.size() != b.size())
      return false;
    for (final Map.Entry<?, ?> entry : a.entrySet()) {
      final Object key = entry.getKey();
      if (!b.containsKey(key) || !sameReadonlyValue(entry.getValue(), b.get(key)))
        return false;
    }
    return true;
  }

  /** The value as the refusal message shows it: arrays by content, also inside lists and maps, where toString() prints [B@1a2b. */
  private static String printableValue(final Object value) {
    final StringBuilder buffer = new StringBuilder();
    appendPrintable(buffer, value);
    return buffer.toString();
  }

  private static void appendPrintable(final StringBuilder buffer, final Object value) {
    switch (value) {
    case byte[] array -> buffer.append(Arrays.toString(array));
    case short[] array -> buffer.append(Arrays.toString(array));
    case int[] array -> buffer.append(Arrays.toString(array));
    case long[] array -> buffer.append(Arrays.toString(array));
    case float[] array -> buffer.append(Arrays.toString(array));
    case double[] array -> buffer.append(Arrays.toString(array));
    case char[] array -> buffer.append(Arrays.toString(array));
    case boolean[] array -> buffer.append(Arrays.toString(array));
    case Object[] array -> appendPrintable(buffer, Arrays.asList(array));
    case Collection<?> collection -> {
      buffer.append('[');
      int i = 0;
      for (final Object element : collection) {
        if (i++ > 0)
          buffer.append(", ");
        appendPrintable(buffer, element);
      }
      buffer.append(']');
    }
    case Map<?, ?> map -> {
      buffer.append('{');
      int i = 0;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        if (i++ > 0)
          buffer.append(", ");
        buffer.append(entry.getKey()).append('=');
        appendPrintable(buffer, entry.getValue());
      }
      buffer.append('}');
    }
    case null, default -> buffer.append(value);
    }
  }

  /**
   * The value of a DECIMAL property as a {@link BigDecimal}. A record keeps the value it was written with, and a DECIMAL
   * declared after the record was written (or a bound added to one) finds a DOUBLE, FLOAT or integer there: every other numeric bound
   * reads the value as a {@link Number}, and this one cast it, so every later save of such a record failed with a
   * {@link ClassCastException} (issue #14469).
   * <p>
   * Any other value is read as the declaration of the property read it ({@link #validateStoredValue}, through
   * {@link Type#convert}), so a value accepted there is compared the same way here. One that has no decimal (NaN, an infinity, a value
   * of no numeric kind), which a database written before the declaration was held to its records can hold, is refused as a value of
   * the wrong type, not with the {@link NumberFormatException} the conversion raises.
   */
  private static BigDecimal asDecimal(final Document document, final Property p, final Object value) {
    if (value instanceof BigDecimal decimal)
      return decimal;
    if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte)
      // the common stored shape of a number, and an allocation-light one: no text to print and parse
      return BigDecimal.valueOf(((Number) value).longValue());

    Object converted;
    try {
      converted = Type.convert(document.getDatabase(), value, BigDecimal.class, p);
    } catch (final RuntimeException e) {
      converted = null;
    }
    if (converted instanceof BigDecimal decimal)
      return decimal;
    throw validationException(document.getType(), p, ValidationException.Kind.TYPE,
        "is declared as DECIMAL but a stored value cannot be read as such: " + printableValue(value));
  }

  private static void validateMaxValue(final Document document, final Property p, final Object fieldValue, final String max) {
    // CHECK MAX VALUE
    final Type type = p.getType();
    switch (type) {
    case LONG -> {
      final long maxAsLong = Long.parseLong(max);
      if (((Number) fieldValue).longValue() > maxAsLong)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
    }
    case INTEGER -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (((Number) fieldValue).intValue() > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
    }
    case SHORT -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (((Number) fieldValue).shortValue() > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
    }
    case BYTE -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (((Number) fieldValue).byteValue() > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
    }
    case FLOAT -> {
      final float maxAsFloat = Float.parseFloat(max);
      final float value = ((Number) fieldValue).floatValue();
      if (value > maxAsFloat)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
      // every comparison with NaN is false, so the check above never refuses it: NaN is within no range (#14251)
      if (Float.isNaN(value))
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value NaN is not less than or equal to " + max);
    }
    case DOUBLE -> {
      final double maxAsDouble = Double.parseDouble(max);
      final double value = ((Number) fieldValue).doubleValue();
      if (value > maxAsDouble)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
      // as for FLOAT: NaN is within no range (#14251)
      if (Double.isNaN(value))
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value NaN is not less than or equal to " + max);
    }
    case DECIMAL -> {
      final BigDecimal maxAsDecimal = new BigDecimal(max);
      if (asDecimal(document, p, fieldValue).compareTo(maxAsDecimal) > 0)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
    }
    case STRING -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (fieldValue.toString().length() > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX_LENGTH, "contains more characters than " + max + " requested");
    }
    case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> {
      if (compareToDateBound(document, p, fieldValue, max, "max") > 0)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX,
            "contains the date " + fieldValue + " which is after the last acceptable date (" + max + ")");
    }
    case BINARY -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (fieldValue instanceof Binary binary) {
        if (binary.size() > maxAsInteger)
          throwValidationException(document.getType(), p, ValidationException.Kind.MAX_LENGTH, "contains more bytes than " + max + " requested");
      } else if (((byte[]) fieldValue).length > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX_LENGTH, "contains more bytes than " + max + " requested");
    }
    case LIST -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (((Collection) fieldValue).size() > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "contains more items than " + max + " requested");
    }
    case MAP -> {
      final int maxAsInteger = Integer.parseInt(max);
      if (((Map) fieldValue).size() > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "contains more items than " + max + " requested");
    }
    case ARRAY_OF_SHORTS, ARRAY_OF_INTEGERS, ARRAY_OF_LONGS, ARRAY_OF_FLOATS, ARRAY_OF_DOUBLES -> {
      // the number of elements, as for a LIST (issue #9026)
      final int maxAsInteger = Integer.parseInt(max);
      if (sizeOf(document, p, fieldValue) > maxAsInteger)
        throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "contains more items than " + max + " requested");
    }
    default -> throwValidationException(document.getType(), p, ValidationException.Kind.MAX, "value " + fieldValue + " is greater than " + max);
    }
  }

  private static void validateMinValue(final Document document, final Property p, final Object fieldValue, final String min) {
    // CHECK MIN VALUE
    final ValidationResult result = switch (p.getType()) {
      case LONG -> {
        final long minAsLong = Long.parseLong(min);
        if (((Number) fieldValue).longValue() < minAsLong)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        yield new ValidationResult(false, null);
      }
      case INTEGER -> {
        final int minAsInteger = Integer.parseInt(min);
        if (((Number) fieldValue).intValue() < minAsInteger)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        yield new ValidationResult(false, null);
      }
      case SHORT -> {
        final int minAsInteger = Integer.parseInt(min);
        if (((Number) fieldValue).shortValue() < minAsInteger)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        yield new ValidationResult(false, null);
      }
      case BYTE -> {
        final int minAsInteger = Integer.parseInt(min);
        if (((Number) fieldValue).byteValue() < minAsInteger)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        yield new ValidationResult(false, null);
      }
      case FLOAT -> {
        final float minAsFloat = Float.parseFloat(min);
        final float value = ((Number) fieldValue).floatValue();
        if (value < minAsFloat)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        // every comparison with NaN is false, so the check above never refuses it: NaN is within no range (#14251)
        if (Float.isNaN(value))
          yield new ValidationResult(true, "value NaN is not greater than or equal to " + min);
        yield new ValidationResult(false, null);
      }
      case DOUBLE -> {
        final double minAsDouble = Double.parseDouble(min);
        final double value = ((Number) fieldValue).doubleValue();
        if (value < minAsDouble)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        // as for FLOAT: NaN is within no range (#14251)
        if (Double.isNaN(value))
          yield new ValidationResult(true, "value NaN is not greater than or equal to " + min);
        yield new ValidationResult(false, null);
      }
      case DECIMAL -> {
        final BigDecimal minAsDecimal = new BigDecimal(min);
        if (asDecimal(document, p, fieldValue).compareTo(minAsDecimal) < 0)
          yield new ValidationResult(true, "value " + fieldValue + " is less than " + min);
        yield new ValidationResult(false, null);
      }
      case STRING -> {
        final int minAsInteger = Integer.parseInt(min);
        if (fieldValue.toString().length() < minAsInteger)
          yield new ValidationResult(true, "contains fewer characters than " + min + " requested");
        yield new ValidationResult(false, null);
      }
      case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> {
        if (compareToDateBound(document, p, fieldValue, min, "min") < 0)
          yield new ValidationResult(true,
              "contains the date " + fieldValue + " which precedes the first acceptable date (" + min + ")");
        yield new ValidationResult(false, null);
      }
      case BINARY -> {
        final int minAsInteger = Integer.parseInt(min);
        if (fieldValue instanceof Binary binary) {
          if (binary.size() < minAsInteger)
            yield new ValidationResult(true, "contains fewer bytes than " + min + " requested");
        } else if (((byte[]) fieldValue).length < minAsInteger)
          yield new ValidationResult(true, "contains fewer bytes than " + min + " requested");
        yield new ValidationResult(false, null);
      }
      case LIST -> {
        final int minAsInteger = Integer.parseInt(min);
        if (((Collection) fieldValue).size() < minAsInteger)
          yield new ValidationResult(true, "contains fewer items than " + min + " requested");
        yield new ValidationResult(false, null);
      }
      case MAP -> {
        final int minAsInteger = Integer.parseInt(min);
        if (((Map) fieldValue).size() < minAsInteger)
          yield new ValidationResult(true, "contains fewer items than " + min + " requested");
        yield new ValidationResult(false, null);
      }
      case ARRAY_OF_SHORTS, ARRAY_OF_INTEGERS, ARRAY_OF_LONGS, ARRAY_OF_FLOATS, ARRAY_OF_DOUBLES -> {
        // the number of elements, as for a LIST (issue #9026)
        final int minAsInteger = Integer.parseInt(min);
        if (sizeOf(document, p, fieldValue) < minAsInteger)
          yield new ValidationResult(true, "contains fewer items than " + min + " requested");
        yield new ValidationResult(false, null);
      }
      default -> new ValidationResult(true, "value " + fieldValue + " is less than " + min);
    };

    if (result.hasError)
      throwValidationException(document.getType(), p, ValidationException.Kind.MIN, result.message);
  }

  private record ValidationResult(boolean hasError, String message) {
  }

  /** The number of elements of an ARRAY_OF_* value: a primitive or boxed array, or a collection not converted yet. */
  private static int sizeOf(final Document document, final Property p, final Object value) {
    if (value instanceof Collection<?> collection)
      return collection.size();
    if (!value.getClass().isArray())
      throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
          "has been declared as " + p.getType() + " but the value is not an array: " + value);
    return Array.getLength(value);
  }

  private static void validateEmbeddedValues(final Document document, final Property p, final Type propertyType,
      final Object fieldValue) {
    final String ofType = p.getOfType();

    // CHECK EMBEDDED VALUES
    switch (propertyType) {
    case LINK: {
      if (fieldValue instanceof EmbeddedDocument)
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "has been declared as LINK but an EMBEDDED document is used. Value: " + fieldValue);

      if (ofType != null && !linkTargetTypeCheckDeferred()) {
        // a value stored before the declaration reaches here unconverted: refuse it as the schema error it is, not as a
        // ClassCastException on every later save of the record (#12932)
        if (!(fieldValue instanceof Identifiable))
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "has been declared as LINK of '" + ofType + "' but a value that is not a link is used. Value: " + printableValue(fieldValue));
        final RID rid = ((Identifiable) fieldValue).getIdentity();
        final DocumentType embSchemaType = document.getDatabase().getSchema().getTypeByBucketId(rid.getBucketId());
        if (embSchemaType == null || !embSchemaType.instanceOf(ofType))
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "has been declared as LINK of '" + ofType + "' but a link to " + (
              embSchemaType != null ? "type '" + embSchemaType + "'" : "a record in a bucket that belongs to no type") + " is used. Value: "
              + fieldValue);
      }
    }
    break;

    case EMBEDDED: {
      if (!(fieldValue instanceof EmbeddedDocument))
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "has been declared as EMBEDDED but an incompatible type is used. Value: " + fieldValue);

      if (ofType != null) {
        final DocumentType embSchemaType = currentTypeOf((EmbeddedDocument) fieldValue);
        if (!embSchemaType.instanceOf(ofType))
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "has been declared as EMBEDDED of '" + ofType + "' but a document of type '" + embSchemaType
                  + "' is used. Value: " + fieldValue);
      }
      if (fieldValue instanceof MutableEmbeddedDocument embeddedDocument)
        validateEmbeddedDocument(embeddedDocument);
    }
    break;

    case LIST: {
      if (!(fieldValue instanceof List))
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "has been declared as LIST but an incompatible type is used. Value: " + fieldValue);

      final Type embType = ofType != null ? Type.getTypeByName(ofType) : null;

      for (final Object item : ((List<?>) fieldValue)) {
        validateCollectionElement(document, p, ofType, embType, item, false, fieldValue);

        if (item instanceof MutableEmbeddedDocument embeddedDocument)
          validateEmbeddedDocument(embeddedDocument);
      }
    }
    break;

    case MAP: {
      if (!(fieldValue instanceof Map))
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "has been declared as MAP but an incompatible type is used. Value: " + fieldValue);

      final Type embType = ofType != null ? Type.getTypeByName(ofType) : null;

      for (final Object item : ((Map<?, ?>) fieldValue).values()) {
        validateCollectionElement(document, p, ofType, embType, item, true, fieldValue);

        if (item instanceof MutableEmbeddedDocument embeddedDocument)
          validateEmbeddedDocument(embeddedDocument);
      }
    }
    break;
    }
  }

  /**
   * Validates an embedded document held by a declared property of the document being saved. One created by this write, not read from
   * its owner's stored content, first takes its type's defaults, as a record create does (issue #14767).
   */
  private static void validateEmbeddedDocument(final MutableEmbeddedDocument embeddedDocument) {
    embeddedDocument.applyDefaultValuesOnCreation();
    embeddedDocument.validate();
  }

  /** The super types an embedded document is checked for are the ones its type has now (issue #16329). */
  private static DocumentType currentTypeOf(final EmbeddedDocument embedded) {
    if (embedded instanceof BaseDocument document)
      document.useCurrentType();
    return embedded.getType();
  }

  private static String declaredAs(final boolean isMap, final String ofType) {
    return isMap ? "a MAP of <String,'" + ofType + "'>" : "LIST of '" + ofType + "'";
  }

  /**
   * Checks one element of a {@code LIST OF} / {@code MAP OF} property against the declared {@code ofType}.
   * <p>
   * A scalar {@code ofType} accepts the Java types the schema coerces to it; for the date family that is any date value,
   * because {@code Type.getTypeByValue()} only answers DATETIME for them and could never match DATE or a precision type
   * (#9111). A document {@code ofType} accepts an embedded document of that type or a link to a record of it, and
   * refuses everything else: a map has already been turned into an embedded document by the write path, so a value that
   * is still a plain scalar or map here is not one (#9111).
   * <p>
   * A number of a narrower type that widens to a numeric {@code ofType} without loss is accepted too (#12932): the write path
   * converts it on a fresh write, but the save of a record that only touches another property hands the stored element over
   * unconverted, so an exact-type check refused every such save of a list written before the declaration.
   */
  private static void validateCollectionElement(final Document document, final Property p, final String ofType,
      final Type embType, final Object item, final boolean isMap, final Object fieldValue) {
    if (ofType == null || (item == null && embType == null))
      return;

    if (embType != null) {
      if (Type.getTypeByValue(item) != embType && !(embType.isDateOrDateTime() && Type.isDateValue(item)) && !widensLosslessly(item,
          embType))
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "has been declared as " + declaredAs(isMap, ofType) + " but a value of type '" + Type.getTypeByValue(item) + "' is used. Value: "
                + fieldValue);
    } else if (item instanceof EmbeddedDocument embeddedDocument) {
      if (!currentTypeOf(embeddedDocument).instanceOf(ofType))
        throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
            "has been declared as " + declaredAs(isMap, ofType) + " but an embedded document of type '" + embeddedDocument.getType().getName()
                + "' is used. Value: " + fieldValue);
    } else if (item instanceof Identifiable identifiable) {
      if (!linkTargetTypeCheckDeferred()) {
        final RID rid = identifiable.getIdentity();
        final DocumentType embSchemaType = document.getDatabase().getSchema().getTypeByBucketId(rid.getBucketId());
        if (embSchemaType == null || !embSchemaType.instanceOf(ofType)) {
          throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
              "has been declared as " + declaredAs(isMap, ofType) + " but a link to " + (
              embSchemaType != null ? "type '" + embSchemaType.getName() + "'" : "a record in a bucket that belongs to no type")
              + " is used. Value: " + fieldValue);
        }
      }
    } else if (!(item instanceof String link && RID.is(link)))
      // a link written as a "#bucket:position" string is what JSON and HTTP clients send, and has always been accepted
      throwValidationException(document.getType(), p, ValidationException.Kind.TYPE,
          "has been declared as " + declaredAs(isMap, ofType) + " but a value that is not a document of that type is used (" + item.getClass()
              .getSimpleName() + "). Value: " + fieldValue);
  }

  /** Whether {@code item} is a number of a narrower type that {@code target} holds exactly, so converting it loses nothing. */
  private static boolean widensLosslessly(final Object item, final Type target) {
    return switch (target) {
      case SHORT -> item instanceof Byte;
      case INTEGER, FLOAT -> item instanceof Byte || item instanceof Short;
      case LONG -> item instanceof Byte || item instanceof Short || item instanceof Integer;
      case DOUBLE -> item instanceof Byte || item instanceof Short || item instanceof Integer || item instanceof Float;
      case DECIMAL -> item instanceof Byte || item instanceof Short || item instanceof Integer || item instanceof Long;
      default -> false;
    };
  }

  /**
   * Reads one side of a DATE/DATETIME {@code min}/{@code max} comparison, reporting a value neither side can read as
   * the schema layer's own {@link ValidationException} rather than letting the conversion's
   * {@link IllegalArgumentException} escape validation.
   * <p>
   * This is a write-time check, so the STRICT conversion is the right one - a bound or a value that cannot be read
   * must not be quietly treated as absent. What issue #8090 changed is only how that failure is reported: the
   * conversion used to answer {@code null} here, which then became an NPE on the comparison below. Naming the side
   * that could not be read turns that into something the caller can act on.
   * <p>
   * The precision-bearing types reach here at all now: {@code DATETIME_MICROS} and its siblings used to fall through
   * to the {@code default} arm, which reports a violation UNCONDITIONALLY, so setting a MIN or a MAX on such a
   * property failed every subsequent write to it whatever the value was - on the very type issue #8090 was reported
   * on.
   * <p>
   * {@link Date} is the frame only for a value held WITH an instant ({@code Date}, {@code Calendar}, {@code Instant},
   * {@code ZonedDateTime}): the write path stores a String into those classes as the instant the text names in the
   * database's zone, which is how this conversion reads the bound. A value held WITHOUT a zone ({@code LocalDateTime},
   * {@code LocalDate}) is not compared here but by {@link #boundAsWallClock}: the write path stores the text as its
   * wall clock, and converting it to a {@code Date} reads that wall clock as UTC while the bound is read in the
   * database's zone, so the same text named two instants an offset apart on every database whose zone is not UTC
   * (issue #15352).
   */
  private static Date boundAsDate(final Document document, final Property p, final Object value, final String side) {
    try {
      return (Date) Type.convert(document.getDatabase(), value, Date.class);
    } catch (final IllegalArgumentException e) {
      // an unreadable value is the caller's, an unreadable bound is the schema's own and violates no constraint
      throwValidationException(document.getType(), p, "value".equals(side) ? ValidationException.Kind.TYPE : null,
          "has a " + side + " that is not a readable date: " + value);
      return null; // unreachable: throwValidationException always throws
    }
  }

  /**
   * Orders a date value against the MIN or MAX bound of its property, in the frame the value is held in.
   * <p>
   * A value held without a zone ({@link LocalDateTime}: DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS, and DATETIME or DATE
   * under that implementation; {@link LocalDate}: DATE by default) is compared with the bound read as the write path reads the
   * same text into it, a wall clock, to the nanosecond (issue #15352).
   * <p>
   * A DATE held as a {@link Date} or a {@link Calendar} is compared by the day it stores with the day the write path stores for
   * the text of the bound ({@link #boundAsDay}): read in the zone of the JVM, a bound that names a day was the evening before
   * east of UTC, and the day itself was above its own MAX (issue #16381).
   * <p>
   * Any other value is compared as a {@link Date}: by milliseconds and, for a type that stores finer digits (DATETIME_MICROS,
   * DATETIME_NANOS), by those digits when both fall in the same millisecond (issue #14249). A zone offset is a whole number of
   * seconds, so the part of an instant below the millisecond is the same in every frame either side may be read in.
   */
  private static int compareToDateBound(final Document document, final Property p, final Object fieldValue, final String bound,
      final String side) {
    if (fieldValue instanceof LocalDateTime time)
      return time.compareTo(boundAsWallClock(document, p, bound, side, false));
    if (fieldValue instanceof LocalDate date)
      return date.atStartOfDay().compareTo(boundAsWallClock(document, p, bound, side, true));
    if (p.getType() == Type.DATE && (fieldValue instanceof Date || fieldValue instanceof Calendar))
      // the day the record stores against the day the bound names: a time of day either of them carries is not stored
      return Long.compare(DateUtils.dateToEpochDays(fieldValue), boundAsDay(document, p, bound, side));

    final int byMillis = boundAsDate(document, p, fieldValue, "value").compareTo(boundAsDate(document, p, bound, side));
    final Type type = p.getType();
    if (byMillis != 0 || (type != Type.DATETIME_MICROS && type != Type.DATETIME_NANOS))
      return byMillis;
    return Integer.compare(nanosBelowTheMillisecond(document, fieldValue), nanosBelowTheMillisecond(document, bound));
  }

  /**
   * The day a MIN or MAX bound of a DATE held as a {@link Date} or a {@link Calendar} names: the one the write path stores when it
   * is given the same text, so a value written as the text of its own bound is never outside it (issue #16381). An all-digits bound
   * stays the instant it has always been read as, epoch milliseconds, and is the UTC day of it.
   * <p>
   * The bound was accepted by {@link #unreadableBound}, which reads it as an instant. A text only that reading takes is the UTC
   * day of that instant, so a bound accepted then never fails a write now.
   */
  private static long boundAsDay(final Document document, final Property p, final String bound, final String side) {
    if (FileUtils.isLong(bound))
      return Math.floorDiv(Long.parseLong(bound), DateUtils.MS_IN_A_DAY);
    try {
      return DateUtils.dateToEpochDays(Type.convert(document.getDatabase(), bound, Date.class, p));
    } catch (final IllegalArgumentException e) {
      // a bound the declaration accepted, read without the property, whose day is before the first one the write path takes
      // (within a day of the first instant a Date holds): the day of the instant it was accepted as, so it never fails a write
      return Math.floorDiv(boundAsDate(document, p, bound, side).getTime(), DateUtils.MS_IN_A_DAY);
    }
  }

  /**
   * The nanoseconds of a date value below its millisecond, 0 for a form that carries none. Only asked on a millisecond tie of
   * a DATETIME_MICROS/DATETIME_NANOS property, so the conversion it allocates stays off the common validation path.
   */
  private static int nanosBelowTheMillisecond(final Document document, final Object value) {
    try {
      return Type.convert(document.getDatabase(), value, LocalDateTime.class) instanceof LocalDateTime time ?
          time.getNano() % 1_000_000 :
          0;
    } catch (final IllegalArgumentException e) {
      // a form with no digits below the millisecond to read (the date part alone, a number of milliseconds): the milliseconds decided
      return 0;
    }
  }

  /**
   * Reads a MIN or MAX bound as the wall clock a value held without a zone is stored as when the write path is given the same
   * text (issue #15352): the {@link LocalDateTime} conversion of {@link Type#convert} for a {@code LocalDateTime}, the one that
   * keeps the wall clock of an offset-bearing text for a {@link LocalDate}, which has no zone to convert it to. An all-digits
   * bound stays the instant it has always been read as, epoch milliseconds, as the UTC wall clock a stored value is held in.
   * <p>
   * The bound was accepted by {@link #unreadableBound}, which reads it with the schema's date patterns. A text only those read
   * is taken from that reading, at its wall clock in the database's zone, the zone it was read in, so a bound accepted then never
   * fails a write now.
   */
  private static LocalDateTime boundAsWallClock(final Document document, final Property p, final String bound, final String side,
      final boolean keepWallClock) {
    final Database database = document.getDatabase();
    if (FileUtils.isLong(bound))
      return DateUtils.localDateTimeFromEpochMillis(Long.parseLong(bound));
    try {
      return keepWallClock ? DateUtils.parseDateTimeKeepingWallClock(database, bound) : DateUtils.parseDateTime(database, bound);
    } catch (final RuntimeException e) {
      return LocalDateTime.ofInstant(boundAsDate(document, p, bound, side).toInstant(), database.getSchema().getZoneId());
    }
  }

  /**
   * @param kind the constraint the value violates (issue #11314), which a protocol answers with its own code for it, or
   *             {@code null} when the refusal is the schema's own fault rather than the value's (a REGEXP that does not
   *             compile, a bound that is no date): passed explicitly at every call so no new refusal forgets it
   */
  private static void throwValidationException(final DocumentType type, final Property p, final ValidationException.Kind kind,
      final String message) throws ValidationException {
    throw validationException(type, p, kind, message);
  }

  private static ValidationException validationException(final DocumentType type, final Property p, final ValidationException.Kind kind,
      final String message) {
    return new ValidationException(kind, "The property '" + type.getName() + "." + p.getName() + "' " + message);
  }
}
