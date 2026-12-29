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

import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.LinkedEdge;
import com.arcadedb.graph.LinkedVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONObject;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/**
 * Links from a database to other databases, so a graph edge or a link property can point to a record stored in one of them (issue #15819). A link is a
 * number, kept in the schema of the source database, that travels in the high bits of the bucket id of a RID: see {@link RID#linkOf(int)}.
 * The link stores the physical position of the target record: rebuilding the target database (export and reimport, drop and recreate)
 * invalidates every link that points into it, and this is not detected.
 * <p>
 * A caller with a bound security user reads the target with the grants the same principal holds there, and is refused when it cannot be
 * mapped to it.
 * <p>
 * Known limitations, listed for the users in concepts/database-links.adoc of arcadedb-docs. Keep the two in step:
 * <ul>
 * <li>a pattern starts from the vertices of the database the query runs on, so an edge no vertex of it leads to is not matched, an
 * undirected hop is matched from its local end only, and an edge of a unidirectional type the linked database stores towards this one is not
 * seen from its end; no error is raised for the rows left out;</li>
 * <li>a link of a linked database to a third one is followed only when this database has a link to that one too;</li>
 * <li>graph algorithms refuse a vertex of a linked database;</li>
 * <li>a database with links uses neither its analytical views nor most of the count shortcuts;</li>
 * <li>an edge of a bidirectional type is written in both databases by one commit ({@link LinkedCommit}), which needs a link in each
 * direction, as they are created by default. One of a unidirectional type writes nothing in the target, and the commit does not check that its target is still there;</li>
 * <li>the two databases of a commit are published one after the other, so a reader can see the edge from one side only for a moment.</li>
 * </ul>
 * <p>
 * The target must be already open and placed next to the source database. Its records are read-only, except for the incoming edges of its
 * vertices.
 */
public final class DatabaseLinks {
  private DatabaseLinks() {
  }

  /** A link of a database: the number its RIDs carry, and the database it points to. A database has one link at most to another one. */
  public record DatabaseLink(int id, String database) {
  }

  /**
   * Links the two databases, in both directions. Each one keeps its own link, with a number that is private to it: an edge known from both
   * its ends takes the two of them.
   *
   * @return the link of {@code source}, with the number its RIDs carry
   */
  public static DatabaseLink create(final Database source, final String targetDatabaseName) {
    return create(source, targetDatabaseName, false, false).link();
  }

  /** Adds a link to {@code source} only. Nothing is written in the target, and the references are followed one way. */
  public static DatabaseLink createUnidirectional(final Database source, final String targetDatabaseName) {
    return create(source, targetDatabaseName, true, false).link();
  }

  /** @param created false when all that was asked for was there already */
  public record Creation(DatabaseLink link, boolean created) {
  }

  /**
   * @param unidirectional leaves the target as it is. Otherwise it gets a link to {@code source}, unless it has one: the caller needs the
   *                       permission to change the schema of both
   * @param ifNotExists    creates what is missing, if anything, instead of refusing when {@code source} has the link already
   */
  public static Creation create(final Database source, final String targetDatabaseName, final boolean unidirectional, final boolean ifNotExists) {
    final DatabaseInternal database = (DatabaseInternal) source;
    // ASKED FIRST: WITHOUT IT THE REFUSALS BELOW TELL WHICH DATABASES EXIST
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    if (targetDatabaseName.isBlank() || targetDatabaseName.contains("/") || targetDatabaseName.contains("\\") || targetDatabaseName.contains(".."))
      throw new IllegalArgumentException("Invalid database name '" + targetDatabaseName + "'");
    if (targetDatabaseName.equals(source.getName()))
      throw new IllegalArgumentException("Database '" + targetDatabaseName + "' cannot have a link to itself");

    final DatabaseLink existing = linkToOrNull(source, targetDatabaseName);
    final DatabaseInternal target = openDatabase(source, targetDatabaseName);
    if (target == null) {
      // A LINK TO A DATABASE THAT IS NOT OPEN IS THERE ALL THE SAME, WHEN IT IS ALL THAT WAS ASKED FOR
      if (existing != null && unidirectional && ifNotExists)
        return new Creation(existing, false);
      throw notAvailableToLink(targetDatabaseName);
    }
    if (!canCurrentUserAccess(database, target))
      throw notAvailableToLink(targetDatabaseName);
    if (existing != null && !ifNotExists)
      throw alreadyLinked(database, targetDatabaseName);

    // ALL THAT CAN BE REFUSED IS, IN BOTH DATABASES, BEFORE ANYTHING IS WRITTEN IN ONE
    final boolean linkBack = !unidirectional && linkTo(target, source.getName()) == 0;
    if (linkBack && isChangedByCurrentThread(database) || !unidirectional && existing == null && isChangedByCurrentThread(target))
      // THE SCHEMA OF ONE WOULD STAY LOCKED WHILE THE OTHER IS WAITED FOR: TWO THREADS THAT DO IT FROM THE TWO ENDS WOULD NEVER END
      throw new SchemaException("The link between '" + source.getName() + "' and '" + targetDatabaseName
          + "' cannot be created from inside another schema change, because it changes the schema of both databases. Nothing was created. Create it "
          + "outside, or one direction at a time as UNIDIRECTIONAL");
    if (existing == null)
      checkCanBeLinked(database, targetDatabaseName);
    if (linkBack)
      readAsCaller(database, target, () -> {
        checkCanGetTheLinkBack(target, source.getName());
        return null;
      });

    // THE LINK BACK FIRST: LEFT ALONE BY A CRASH IT CHANGES NOTHING FOR WHO USES THE SOURCE, AND THE SAME COMMAND ADDS THE OTHER ONE. ONE
    // SCHEMA CHANGE AFTER THE OTHER, NEVER INSIDE IT: TWO THAT LINK THE SAME DATABASES FROM THE TWO ENDS WOULD WAIT FOR EACH OTHER
    final boolean linkedBack = linkBack && readAsCaller(database, target, () -> addLink(target, source.getName(), true)).created();
    if (existing != null)
      return new Creation(existing, linkedBack);
    final Creation creation = addLink(database, targetDatabaseName, ifNotExists);
    return new Creation(creation.link(), creation.created() || linkedBack);
  }

  private static boolean isChangedByCurrentThread(final DatabaseInternal database) {
    return database.getSchema().getEmbedded().isChangedByCurrentThread();
  }

  /** Refuses when {@code database} cannot have a link to {@code targetDatabaseName} now. */
  private static void checkCanBeLinked(final DatabaseInternal database, final String targetDatabaseName) {
    final DatabaseInternal served = database.getEmbedded().getWrappedDatabaseInstance();
    if (database.getSchema().getEmbedded().isReplicatedNode() && !served.isReplicated())
      throw new DatabaseLinkException("Database '" + database.getName() + "' is not part of the cluster yet. Please retry");
    served.checkDatabaseLinksCanBeCreated();
    LinkedCommit.checkPendingTypeIsTheEngines(database);
    numberFor(database, targetDatabaseName);
  }

  /** The number a link of {@code source} to {@code targetDatabaseName} gets. */
  private static int numberFor(final Database source, final String targetDatabaseName) {
    final DatabaseLinkTable links = tableOf(source);
    if (links == null)
      return 1;
    // THE NUMBER OF A DROPPED LINK IS THE ONE OF ITS DATABASE FOR EVER: THE EDGES LEFT BEHIND, ON BOTH SIDES, ARE FOUND AGAIN
    final int previous = links.droppedLinkTo(targetDatabaseName);
    final int id = previous > 0 ? previous : links.lastId() + 1;
    if (id > RID.MAX_LINK)
      throw new IllegalStateException("Database '" + source.getName() + "' used all its " + RID.MAX_LINK
          + " link numbers: the number of a dropped link is not given to another database");
    return id;
  }

  private static void checkCanGetTheLinkBack(final DatabaseInternal target, final String sourceName) {
    try {
      target.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    } catch (final SecurityException e) {
      throw new SecurityException("The link back cannot be created in database '" + target.getName() + "': " + e.getMessage()
          + ". Nothing was created. To link it in one direction only, use UNIDIRECTIONAL", e);
    }
    checkCanBeLinked(target, sourceName);
  }

  private static AlreadyExistsException alreadyLinked(final Database source, final String targetDatabaseName) {
    return new AlreadyExistsException(AlreadyExistsException.Kind.DATABASE_LINK,
        "Database '" + source.getName() + "' already has a link to '" + targetDatabaseName + "'");
  }

  /** One answer for a database that is not there and for one the caller may not access. */
  private static SchemaException notAvailableToLink(final String database) {
    return new SchemaException("Database '" + database + "' does not exist, or is not open");
  }

  private static Creation addLink(final DatabaseInternal source, final String targetDatabaseName, final boolean ifNotExists) {
    // ONE SCHEMA CHANGE: ANOTHER ONE OF THIS DATABASE CANNOT COME BETWEEN THE CHECKS AND THE WRITE
    return source.getSchema().getEmbedded().changeDatabaseLinks(() -> {
      final DatabaseLinkTable current = tableOf(source);
      final DatabaseLink existing = current != null ? current.toDatabase(targetDatabaseName) : null;
      if (existing != null) {
        if (ifNotExists)
          return new Creation(existing, false);
        throw alreadyLinked(source, targetDatabaseName);
      }

      final int id = numberFor(source, targetDatabaseName);
      LinkedCommit.checkPendingTypeIsTheEngines(source);
      // THE COMMITS OVER THE TWO DATABASES WRITE IT
      LinkedCommit.createPendingType(source);
      final JSONObject extension = current != null ?
          source.getSchema().getExtension(DatabaseLinkTable.EXTENSION) :
          new JSONObject().put(DatabaseLinkTable.LINKS, new JSONObject()).put(DatabaseLinkTable.DROPPED, new JSONObject());
      extension.put(DatabaseLinkTable.LAST_ID, current != null ? Math.max(current.lastId(), id) : id);
      extension.getJSONObject(DatabaseLinkTable.LINKS).put(targetDatabaseName, id);
      extension.getJSONObject(DatabaseLinkTable.DROPPED).remove(targetDatabaseName);
      source.getSchema().setExtension(DatabaseLinkTable.EXTENSION, extension);
      if (openDatabase(source, targetDatabaseName) instanceof DatabaseInternal target)
        LinkedCommit.linked(source, target);
      return new Creation(new DatabaseLink(id, targetDatabaseName), true);
    });
  }

  /**
   * Removes the link of {@code source} to a database. The one that database may have to {@code source} stays: its own edges can use it. The
   * edges and the link properties that use the link stay too, and fail when they are followed: its number is never given to a link to another
   * database, which would make them point to its records. A new link to the same database gets it back. The edges can be deleted.
   *
   * @return false when there is no such link
   */
  public static boolean drop(final Database source, final String targetDatabaseName) {
    final DatabaseInternal database = (DatabaseInternal) source;
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    if (linkToOrNull(source, targetDatabaseName) == null)
      return false;
    return database.getSchema().getEmbedded().changeDatabaseLinks(() -> {
      final DatabaseLink link = linkToOrNull(source, targetDatabaseName);
      if (link == null)
        return false;
      final JSONObject extension = source.getSchema().getExtension(DatabaseLinkTable.EXTENSION);
      extension.getJSONObject(DatabaseLinkTable.LINKS).remove(targetDatabaseName);
      extension.getJSONObject(DatabaseLinkTable.DROPPED).put(targetDatabaseName, link.id());
      source.getSchema().setExtension(DatabaseLinkTable.EXTENSION, extension);
      return true;
    });
  }

  /** The links of {@code source}, in the order they were created. */
  public static List<DatabaseLink> list(final Database source) {
    final DatabaseLinkTable links = tableOf(source);
    return links != null ? links.links() : List.of();
  }

  /** The links of {@code source} and the dropped ones: the edges that go through those are still there. */
  public static List<DatabaseLink> listEver(final Database source) {
    final DatabaseLinkTable links = tableOf(source);
    return links != null ? links.linksEver() : List.of();
  }

  /**
   * The database of a link, to compare its records with the ones of {@code source}, once the commits over the two that were interrupted are
   * completed. Null when it is not open or the caller may not access it: nothing can be said of its records then.
   */
  public static DatabaseInternal openForCheck(final DatabaseInternal source, final DatabaseLink link) {
    final DatabaseInternal other = openDatabase(source, link.database());
    if (other == null || !canCurrentUserAccess(source, other))
      return null;
    LinkedCommit.settle(source, other);
    return other;
  }

  /** The buckets of {@code target} whose records the current user of {@code source} may read there. */
  public static IntPredicate bucketsReadableByCaller(final DatabaseInternal source, final DatabaseInternal target) {
    final SecurityDatabaseUser user = currentUser(source);
    if (user == null)
      return bucketId -> true;
    final SecurityDatabaseUser there = user.onDatabase(target);
    return bucketId -> there != null && there.requestAccessOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /** Why the edges through the link number {@code link} cannot be compared with the other database. */
  public static String whyNotChecked(final DatabaseInternal source, final int link) {
    for (final DatabaseLink known : listEver(source))
      if (known.id() == link) {
        final DatabaseInternal other = openDatabase(source, known.database());
        if (other == null)
          return "the database '" + known.database() + "' is not open";
        if (!canCurrentUserAccess(source, other))
          return "the user may not access its database";
        return "the database '" + known.database() + "' has no link to this one, or a record there cannot be read, by the user or at all";
      }
    return "the link does not exist";
  }

  private static DatabaseLink linkToOrNull(final Database source, final String targetDatabaseName) {
    final DatabaseLinkTable links = tableOf(source);
    return links != null ? links.toDatabase(targetDatabaseName) : null;
  }

  /** Whether the database a link points to is open, so the link can be followed. */
  public static boolean isAvailable(final Database source, final DatabaseLink link) {
    return targetOrNull(source, link.database()) != null;
  }

  /** Whether the current user may know the database a link points to: one with access to it, whether it is open or not. */
  public static boolean isVisible(final Database source, final DatabaseLink link) {
    final Database target = targetOrNull(source, link.database());
    if (target != null)
      return canCurrentUserAccess((DatabaseInternal) source, target);
    final SecurityDatabaseUser user = currentUser((DatabaseInternal) source);
    return user == null || user.canAccessDatabase(link.database());
  }

  private static boolean canCurrentUserAccess(final DatabaseInternal source, final Database target) {
    final SecurityDatabaseUser user = currentUser(source);
    return user == null || user.onDatabase(target) != null;
  }

  /** The user the thread has on {@code source}, null for the embedded use of it, with none. */
  static SecurityDatabaseUser currentUser(final DatabaseInternal source) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(source.getDatabasePath());
    final SecurityDatabaseUser user = context != null ? context.getCurrentUser() : null;
    // A CLOSE TAKES THE CONTEXTS AWAY AFTER IT MARKED THE DATABASE CLOSED: THE USER WHO WAS THERE IS NOT TOLD FROM NONE ANYMORE
    if (user == null && !source.isOpen())
      throw new DatabaseIsClosedException(source.getName());
    return user;
  }

  private static DatabaseLinkTable tableOf(final Database source) {
    return source.getSchema().getEmbedded().getDatabaseLinks();
  }

  public static boolean hasLinks(final Database database) {
    return hasLinks(database.getSchema());
  }

  /**
   * Whether the database of {@code schema} has links, or had one: dropping a link leaves the edges that use it. A query over it can then reach vertices and edges of types the schema does not have,
   * so the schema alone does not prove that a pattern matches nothing, nor that its edges are found from both ends.
   */
  public static boolean hasLinks(final Schema schema) {
    final LocalSchema embedded = schema.getEmbedded();
    return embedded != null ? embedded.getDatabaseLinks() != null : schema.getExtension(DatabaseLinkTable.EXTENSION) != null;
  }

  /** Whether {@code database} has the link number {@code link}. */
  public static boolean exists(final Database database, final int link) {
    return link > 0 && databaseNameOrNull(database, link) != null;
  }

  /**
   * The type of the record {@code rid} names, read from its bucket without loading it: a type of the linked database for a linked RID. Null
   * when no type has the bucket, or the link does not exist.
   *
   * @throws SecurityException when the current user may not access the linked database
   */
  public static DocumentType typeOf(final Database source, final RID rid) {
    return typeOf(source, rid, null);
  }

  /**
   * {@link #typeOf(Database, RID)} for a caller that compares the type with {@code labels}. The labels that are types of the linked database
   * have to be readable there, subtypes included, whatever the type of the record is: the refusal does not depend on the record, as the one
   * of a label of this database, which its callers ask before they read anything, does not.
   *
   * @param labels the names the type is compared with, null or empty for none
   *
   * @throws SecurityException when the current user may not access the linked database, or read one of the labels there
   */
  public static DocumentType typeOf(final Database source, final RID rid, final List<String> labels) {
    final int link = RID.linkOf(rid.getBucketId());
    if (link == 0)
      return source.getSchema().getTypeByBucketId(rid.getBucketId());
    if (!exists(source, link))
      return null;
    final DatabaseInternal database = (DatabaseInternal) source;
    final DatabaseInternal target = target(database, link);
    final Schema schema = target.getSchema();
    if (currentUser(database) != null)
      readAsCaller(database, target, () -> {
        if (labels != null)
          for (int i = 0; i < labels.size(); i++)
            SecurityHelper.checkReadOnTypeAndSubTypes(target, schema.getTypeOrNull(labels.get(i)));
        return null;
      });
    return schema.getTypeByBucketId(RID.localBucketOf(rid.getBucketId()));
  }

  /**
   * Whether a JSON text holds a RID of a linked database: a whole string of the form {@code #link:bucket:position}. A client that
   * predates database links reads one as {@code #link:bucket}, the RID of another record, without any error.
   */
  public static boolean containsLinkedRID(final String json) {
    // MOST TEXTS HOLD NO CANDIDATE, AND ARE NOT READ STRING BY STRING
    int candidate = nextLinkedRID(json, 0);
    if (candidate < 0)
      return false;
    // A QUOTE CAN BE THE ESCAPED ONE OF A TEXT THAT HOLDS SUCH A STRING: ONLY THE STRINGS ARE TOLD APART FROM THEIR START
    for (int pos = json.indexOf('"'); pos > -1; pos = json.indexOf('"', pos + 1)) {
      if (candidate < pos && (candidate = nextLinkedRID(json, pos)) < 0)
        return false;
      if (candidate == pos)
        return true;
      for (++pos; pos < json.length() && json.charAt(pos) != '"'; ++pos)
        if (json.charAt(pos) == '\\')
          ++pos;
    }
    return false;
  }

  /** The position of the first quote from {@code from} on followed by a linked RID and another quote, or -1. */
  private static int nextLinkedRID(final String json, final int from) {
    for (int start = json.indexOf("\"#", from); start > -1; start = json.indexOf("\"#", start + 2)) {
      final int end = endOfLinkedRID(json, start + 1);
      if (end > -1 && end < json.length() && json.charAt(end) == '"')
        return start;
    }
    return -1;
  }

  /**
   * Whether a value of an answer holds a RID of a linked database: a RID, a record, by its identity, its properties and its endpoints, a
   * row, by the properties it lists, or whatever is in a collection, a map, an array or a path. A text never does, whatever it looks like.
   */
  public static boolean holdsLinkedRID(final Object value) {
    return holdsLinkedRID(value, null);
  }

  /** @param entered the containers {@code value} was reached through, null for none: one can hold itself */
  private static boolean holdsLinkedRID(final Object value, final Set<Object> entered) {
    if (value instanceof Iterable<?> || value instanceof Document || value instanceof Result || value instanceof Map<?, ?>
        || value instanceof Object[] || value instanceof TraversalPath) {
      final Set<Object> inside = entered != null ? entered : Collections.newSetFromMap(new IdentityHashMap<>());
      return inside.add(value) && containerHoldsLinkedRID(value, inside);
    }
    return value instanceof Identifiable identifiable && isLinked(identifiable.getIdentity());
  }

  /**
   * {@link #holdsLinkedRID} for a row of a database with no links: neither the records nor what is lazy in the row are read, only their values.
   * What is left is what the query, or a parameter of it, names.
   */
  public static boolean namesLinkedRID(final Object value) {
    return switch (value) {
      case null -> false;
      case RID rid -> isLinked(rid);
      case Result result -> {
        if (!result.isElement())
          for (final String name : result.getPropertyNames())
            if (namesLinkedRID(result.getProperty(name)))
              yield true;
        yield false;
      }
      case Map<?, ?> map -> namesLinkedRID(map.values());
      case Collection<?> collection -> {
        for (final Object item : collection)
          if (namesLinkedRID(item))
            yield true;
        yield false;
      }
      case Object[] array -> namesLinkedRID(Arrays.asList(array));
      default -> false;
    };
  }

  private static boolean isLinked(final RID rid) {
    return rid != null && RID.linkOf(rid.getBucketId()) > 0;
  }

  private static boolean isLinkedRecord(final Document document) {
    return isLinked(document.getIdentity()) || document instanceof Edge edge && (isLinked(edge.getOut()) || isLinked(edge.getIn()));
  }

  private static boolean containerHoldsLinkedRID(final Object value, final Set<Object> entered) {
    return switch (value) {
      case Document document -> {
        if (isLinkedRecord(document))
          yield true;
        for (final String name : document.getPropertyNames())
          if (holdsLinkedRID(document.get(name), entered))
            yield true;
        yield false;
      }
      case Result result -> {
        // THE RECORD ITSELF GOES OUT WITH ITS IDENTITY ONLY: A PROPERTY THE PROJECTION LEFT OUT IS NOT IN THE ANSWER
        if (result.isElement() && isLinkedRecord(result.toElement()))
          yield true;
        for (final String name : result.getPropertyNames())
          if (holdsLinkedRID(result.getProperty(name), entered))
            yield true;
        yield false;
      }
      case Map<?, ?> map -> {
        for (final Object item : map.values())
          if (holdsLinkedRID(item, entered))
            yield true;
        yield false;
      }
      case Collection<?> collection -> {
        for (final Object item : collection)
          if (holdsLinkedRID(item, entered))
            yield true;
        yield false;
      }
      case TraversalPath path -> holdsLinkedRID(path.getVertices(), entered) || holdsLinkedRID(path.getEdges(), entered);
      case Object[] array -> {
        for (final Object item : array)
          if (holdsLinkedRID(item, entered))
            yield true;
        yield false;
      }
      // THE LAZY EDGES AND VERTICES OF outE() AND THE LIKE, THAT START OVER WHEN THEY ARE WRITTEN
      case Iterable<?> items -> {
        for (final Object item : items)
          if (holdsLinkedRID(item, entered))
            yield true;
        yield false;
      }
      default -> false;
    };
  }

  /** Whether {@code text} is, as a whole, the text of a RID of a linked database. */
  public static boolean isLinkedRID(final String text) {
    return text.startsWith("#") && endOfLinkedRID(text, 0) == text.length();
  }

  /** Where the {@code #link:bucket:position} that starts at {@code start}, on the {@code #}, ends, or -1. */
  private static int endOfLinkedRID(final String text, final int start) {
    int pos = start + 1;
    for (int number = 1; ; ++number) {
      if (number == 3 && text.startsWith("-", pos))
        // A LIGHTWEIGHT EDGE HAS NO POSITION: #link:bucket:-1
        ++pos;
      final int from = pos;
      while (pos < text.length() && text.charAt(pos) >= '0' && text.charAt(pos) <= '9')
        ++pos;
      if (pos == from)
        return -1;
      if (number == 3)
        return pos;
      if (pos == text.length() || text.charAt(pos) != ':')
        return -1;
      ++pos;
    }
  }

  /** The RID, seen from {@code source}, of a record of the linked database {@code targetDatabaseName}. */
  public static RID newRID(final Database source, final String targetDatabaseName, final RID targetRID) {
    final int link = linkTo(source, targetDatabaseName);
    if (link == 0)
      throw new SchemaException("Database '" + source.getName() + "' has no link to '" + targetDatabaseName + "'");
    return new DatabaseRID((DatabaseInternal) source, RID.linkedBucketId(link, targetRID.getBucketId()), targetRID.getPosition());
  }

  /**
   * A RID stored in a record of {@code target}, reached through the link number {@code link}, as seen from {@code source}. A record of the
   * target gets the link number, one the target links back into the source is local again, and one of any other database gets the number of
   * the link the source has to it, so a record has one RID in a database whatever way it is reached. Refused when the source has none.
   */
  static RID fromTarget(final DatabaseInternal source, final DatabaseInternal target, final int link, final int bucketId,
      final long position) {
    final int targetLink = bucketId < 0 ? 0 : RID.linkOf(bucketId);
    final int localBucketId;
    if (bucketId < 0)
      localBucketId = bucketId;
    else if (targetLink == 0)
      localBucketId = RID.linkedBucketId(link, bucketId);
    else {
      final String database = databaseName(target, targetLink);
      if (source.getName().equals(database))
        localBucketId = RID.localBucketOf(bucketId);
      else {
        // A THIRD DATABASE: THE NUMBER IS THE TARGET'S OWN, THE RECORD GETS THE ONE THIS DATABASE GAVE TO THE SAME DATABASE
        final int ownLink = linkTo(source, database);
        if (ownLink == 0)
          throw new DatabaseLinkException(
              "Database '" + target.getName() + "', linked from '" + source.getName() + "', links to the database '" + database
                  + "', which '" + source.getName() + "' has no link to: create one to follow it");
        localBucketId = RID.linkedBucketId(ownLink, RID.localBucketOf(bucketId));
      }
    }
    return new DatabaseRID(source, localBucketId, position);
  }

  /** Refuses the user bound on the source when it has no such grant on the bucket of the linked database. */
  static void checkPermissionsOnBucket(final DatabaseInternal source, final int bucketId, final SecurityDatabaseUser.ACCESS access) {
    final DatabaseInternal target = target(source, RID.linkOf(bucketId));
    readAsCaller(source, target, () -> {
      target.checkPermissionsOnFile(RID.localBucketOf(bucketId), access);
      return null;
    });
  }

  /** Whether the linked database has the edge an adjacency entry names. One of a dropped link fails when it is followed, and is not a ghost. */
  public static boolean existsEdge(final DatabaseInternal source, final RID rid) {
    final int link = RID.linkOf(rid.getBucketId());
    return !exists(source, link) || GhostEdgeReporter.edgeRecordExists(target(source, link),
        new RID(RID.localBucketOf(rid.getBucketId()), rid.getPosition()));
  }

  /** {@link #existsEdge} for a caller that answers with the edge, and so needs the grant to read it. */
  public static boolean existsReadableEdge(final DatabaseInternal source, final RID rid) {
    if (exists(source, RID.linkOf(rid.getBucketId())))
      checkPermissionsOnBucket(source, rid.getBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
    return existsEdge(source, rid);
  }

  /** Loads a record through a link. */
  public static Record lookup(final DatabaseInternal source, final RID rid) {
    final DatabaseInternal target = target(source, RID.linkOf(rid.getBucketId()));
    final Record record;
    try {
      record = readAsCaller(source, target,
          () -> target.lookupByRID(new RID(RID.localBucketOf(rid.getBucketId()), rid.getPosition()), true));
    } catch (final RecordNotFoundException e) {
      throw new RecordNotFoundException("Record " + rid + " not found", rid, e);
    }
    final int link = RID.linkOf(rid.getBucketId());
    if (record instanceof Edge edge)
      return new LinkedEdge(source, target, r -> fromTarget(source, target, link, r.getBucketId(), r.getPosition()), edge);

    final LinkedBinary content = contentOf(source, target, rid, record);
    return record instanceof Vertex vertex ?
        new LinkedVertex(source, target, rid, vertex, content) :
        new LinkedDocument(source, target, rid, content);
  }

  /** The record as it is now, null when it was deleted: to reload one read before, which keeps its content then as a local one does. */
  public static Record lookupOrNull(final DatabaseInternal source, final RID rid) {
    try {
      return lookup(source, rid);
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /** The content of {@code record}, a record of {@code target} seen from {@code source} as {@code rid}, read as the caller. */
  public static LinkedBinary contentOf(final DatabaseInternal source, final DatabaseInternal target, final RID rid, final Record record) {
    final Binary stored = readAsCaller(source, target, () -> {
      // A RECORD THE CALLER CHANGED IN ITS OPEN TRANSACTION ON THE TARGET HAS NO BUFFER, OR THE ONE BEFORE THE CHANGE
      if (record instanceof MutableDocument)
        return target.getSerializer().serializeForRead(target, record);
      if (record instanceof ImmutableDocument document)
        document.checkForLazyLoading();
      return ((BaseRecord) record).getBuffer();
    });
    if (stored == null)
      throw new RecordNotFoundException("Record " + rid + " not found", rid);
    return LinkedBinary.of(stored, source, target, RID.linkOf(rid.getBucketId()));
  }

  /**
   * Whether {@code name} can be a type of a linked database: one the caller may read there and that satisfies {@code kind}. A linked database
   * that is not open cannot be asked, and is not ruled out.
   */
  public static boolean canBeLinkedType(final DatabaseInternal source, final String name, final Predicate<DocumentType> kind) {
    for (final DatabaseLink link : list(source)) {
      if (!(targetOrNull(source, link.database()) instanceof DatabaseInternal target))
        return true;
      if (canCurrentUserAccess(source, target) && readAsCaller(source, target, () -> {
        final DocumentType type = target.getSchema().getTypeOrNull(name);
        return type != null && kind.test(type) && SecurityHelper.isReadable(target, type);
      }))
        return true;
    }
    return false;
  }

  /** The error of a graph algorithm that meets a vertex of a linked database: it numbers the vertices of one database only. */
  public static DatabaseLinkException notInAlgorithms(final RID rid) {
    return new DatabaseLinkException("Graph algorithms work on the vertices of one database, and " + rid
        + " is in a linked one: restrict the relationship types to the ones between vertices of this database");
  }

  /** The error of a write on a record of a linked database. */
  public static UnsupportedOperationException readOnly(final String operation, final RID rid) {
    return new UnsupportedOperationException(operation + " " + rid + " is not supported through a database link");
  }

  private static String databaseName(final DatabaseInternal database, final int link) {
    final String name = databaseNameOrNull(database, link);
    if (name == null)
      throw new DatabaseLinkException("Database link " + link + " does not exist in database '" + database.getName() + "'");
    return name;
  }

  /** The number of the link of {@code database} to the database {@code name}, 0 when there is none. */
  static int linkTo(final Database database, final String name) {
    final DatabaseLink link = linkToOrNull(database, name);
    return link != null ? link.id() : 0;
  }

  /** As {@link #linkTo}, but a dropped link counts too: the pointers and the edges stored through it carry its number. */
  static int linkEverTo(final Database database, final String name) {
    final int link = linkTo(database, name);
    if (link > 0)
      return link;
    final DatabaseLinkTable links = tableOf(database);
    return links != null ? links.droppedLinkTo(name) : 0;
  }

  /**
   * The database that holds the other side of an edge to delete. Through a dropped link too, when that database is open; null when it is not:
   * the link is not coming back, and what is left here has to be deletable.
   */
  static DatabaseInternal targetOfDelete(final DatabaseInternal source, final int link) {
    if (exists(source, link))
      return target(source, link);
    final DatabaseLinkTable links = tableOf(source);
    final String name = links != null ? links.droppedDatabase(link) : null;
    if (name == null || !(targetOrNull(source, name) instanceof DatabaseInternal target))
      return null;
    LinkedCommit.settle(source, target);
    return target;
  }

  /**
   * A linked database that has a link of its own to the database of a linked vertex, so it can hold edges into it.
   *
   * @param database     the database that can hold the edges
   * @param link         its number in the source database
   * @param linkToVertex the number it gave to the database of the vertex
   */
  public record EdgeHolder(DatabaseInternal database, int link, int linkToVertex) {
  }

  /**
   * The linked databases of {@code source}, other than {@code vertexDatabase} itself, that can hold edges into the vertices of
   * {@code vertexDatabase}. One the caller may not access is left out, as a type the caller may not read is; one that is not open is an
   * error, as its edges would be missing from the answer.
   */
  public static List<EdgeHolder> edgeHoldersInto(final DatabaseInternal source, final Database vertexDatabase) {
    final List<EdgeHolder> result = new ArrayList<>();
    for (final DatabaseLink link : list(source)) {
      if (link.database().equals(vertexDatabase.getName()))
        continue;
      final DatabaseInternal database = target(source, link.id());
      if (!canCurrentUserAccess(source, database))
        continue;
      final int linkToVertex = linkTo(database, vertexDatabase.getName());
      if (linkToVertex > 0)
        result.add(new EdgeHolder(database, link.id(), linkToVertex));
    }
    return result;
  }

  /** {@code rid}, of {@code target}, as seen from {@code source}, that gave {@code target} the number {@code link}. */
  public static RID seenFrom(final DatabaseInternal source, final DatabaseInternal target, final int link, final RID rid) {
    return fromTarget(source, target, link, rid.getBucketId(), rid.getPosition());
  }

  private static String databaseNameOrNull(final Database database, final int link) {
    final DatabaseLinkTable links = tableOf(database);
    final DatabaseLink existing = links != null ? links.byId(link) : null;
    return existing != null ? existing.database() : null;
  }

  static DatabaseInternal target(final DatabaseInternal source, final int link) {
    final String name = databaseName(source, link);

    final Database target = targetOrNull(source, name);
    if (target == null)
      throw new DatabaseLinkException("Database '" + name + "' linked from '" + source.getName() + "' is not available");

    LinkedCommit.settle(source, (DatabaseInternal) target);
    return (DatabaseInternal) target;
  }

  /**
   * Completes the commits over {@code database} and the linked databases that are open already, when a crash interrupted them: the queries
   * that read only one side of the edges would not notice. A linked database that is not open yet does the same when it is.
   */
  static void opened(final LocalDatabase database) {
    if (!hasLinks(database) || database.isReplicated() || database.getSchema().getEmbedded().isReplicatedNode()
        || database.getWriteRefusal() != null)
      return;
    // THE DROPPED ONES TOO: THEIR EDGES CAN BE DELETED, BY A COMMIT THAT WRITES BOTH DATABASES
    for (final DatabaseLink link : listEver(database))
      if (targetOrNull(database, link.database()) instanceof DatabaseInternal target)
        LinkedCommit.settle(database, target);
  }

  /** The open instance of the database {@code linked} is in, null when it is not open or the link does not exist: to tell whether it is still the same later. */
  public static DatabaseInternal openTargetOf(final DatabaseInternal source, final RID linked) {
    final String name = databaseNameOrNull(source, RID.linkOf(linked.getBucketId()));
    final DatabaseInternal target = name != null ? openDatabase(source, name) : null;
    return target != null ? target.getEmbedded() : null;
  }

  static DatabaseLinkException noLinkBack(final Database source, final Database target) {
    return new DatabaseLinkException("Database '" + target.getName() + "' has no link to '" + source.getName()
        + "', so its vertices cannot hold the other end of an edge: create it there, or use an edge type that is UNIDIRECTIONAL");
  }

  /**
   * Whether an entry of an incoming edge list, whose edge is in the bucket {@code bucketId} of a linked database, is an edge of one of
   * {@code edgeTypes}, subtypes included, or of any type when it is null. One of a database the caller may not access is not.
   */
  public static boolean matchesLinkedEdge(final DatabaseInternal source, final int bucketId, final String[] edgeTypes) {
    final int link = RID.linkOf(bucketId);
    if (!exists(source, link))
      // FAILS WHEN IT IS FOLLOWED, AS ANY OTHER REFERENCE OF A DROPPED LINK
      return true;
    final DatabaseInternal target = target(source, link);
    if (!canCurrentUserAccess(source, target))
      return false;
    if (edgeTypes == null)
      return true;
    final DocumentType type = target.getSchema().getTypeByBucketId(RID.localBucketOf(bucketId));
    if (type != null)
      for (final String edgeType : edgeTypes)
        if (edgeType != null && type.instanceOf(edgeType))
          return true;
    return false;
  }

  /**
   * Asks for the grant to read the types {@code typeNames}, subtypes included, that only the linked databases have, as a type of this
   * database is asked for: before anything is read, so the refusal does not depend on what is there. A name this database has too is left
   * out, because a query that stays here needs no grant elsewhere: it is refused when a record of the linked one is met. A database that is
   * not open, or the user may not access, is not asked.
   *
   * @throws SecurityException when the current user may not read one of the types
   */
  public static void checkReadableElsewhere(final DatabaseInternal source, final String[] typeNames) {
    if (!hasLinks(source) || currentUser(source) == null)
      return;
    for (final String typeName : typeNames)
      if (source.getSchema().getTypeOrNull(typeName) == null)
        visitTypeInLinkedDatabases(source, typeName, SecurityHelper::checkReadOnTypeAndSubTypes);
  }

  /** Whether the current user may read the types {@code typeNames}, subtypes included, in every linked database it may access. */
  public static boolean areReadableElsewhere(final DatabaseInternal source, final String[] typeNames) {
    if (!hasLinks(source) || currentUser(source) == null)
      return true;
    final boolean[] readable = { true };
    for (final String typeName : typeNames)
      visitTypeInLinkedDatabases(source, typeName, (target, type) -> readable[0] &= SecurityHelper.isReadable(target, type));
    return readable[0];
  }

  private static void visitTypeInLinkedDatabases(final DatabaseInternal source, final String typeName,
      final BiConsumer<DatabaseInternal, DocumentType> visitor) {
    for (final DatabaseLink link : list(source))
      if (targetOrNull(source, link.database()) instanceof DatabaseInternal target && canCurrentUserAccess(source, target))
        readAsCaller(source, target, () -> {
          final DocumentType type = target.getSchema().getTypeOrNull(typeName);
          if (type != null)
            visitor.accept(target, type);
          return null;
        });
  }

  /** Whether the current user of {@code database}, that has links, can meet entries of a database that is hidden from it. */
  public static boolean canHideEdges(final DatabaseInternal database) {
    return hasLinks(database) && currentUser(database) != null;
  }

  /** Absolute: the path of an embedded database can be its bare name. */
  private static String folderOf(final Database database) {
    return new File(database.getDatabasePath()).getAbsoluteFile().getParent();
  }

  /** The open database {@code name} next to {@code source}, or null. */
  private static Database targetOrNull(final Database source, final String name) {
    final Database target = DatabaseFactory.getActiveDatabaseInstance(
        folderOf(source) + File.separator + name);
    return target != null && target.isOpen() ? target : null;
  }

  /** The open database {@code name} next to {@code source}, as its records are accessed, or null. */
  static DatabaseInternal openDatabase(final Database source, final String name) {
    return targetOrNull(source, name) instanceof DatabaseInternal target ? target : null;
  }

  /**
   * Whether {@code database} has a link, or an open database next to it has one to it: closing it would make the queries that follow the link
   * fail, and nothing they do opens it again.
   */
  public static boolean isLinked(final Database database) {
    if (linksOf(database, null))
      return true;
    final String folder = folderOf(database);
    for (final Database other : DatabaseFactory.getActiveDatabaseInstances())
      if (Objects.equals(folder, folderOf(other)) && linksOf(other, database.getName()))
        return true;
    return false;
  }

  /** Whether {@code database} has a link, to {@code target} if not null. One that another thread closes meanwhile keeps nothing open. */
  private static boolean linksOf(final Database database, final String target) {
    try {
      return hasLinks(database) && (target == null || linkTo(database, target) > 0);
    } catch (final DatabaseIsClosedException e) {
      return false;
    } catch (final DatabaseOperationException e) {
      // FENCED: IT CANNOT BE ASKED, NOR FOLLOW A LINK. IT IS KEPT OPEN ITSELF, AND KEEPS NO OTHER OPEN
      return target == null;
    }
  }

  /**
   * Runs {@code read} on the target database with the grants the user bound on the source holds there. The user the thread had on the target is
   * put back when the read ends. With no user bound on the source (embedded use) the target is left as it is.
   */
  public static <T> T readAsCaller(final DatabaseInternal source, final DatabaseInternal target, final Supplier<T> read) {
    // init() ROLLS BACK THE TRANSACTIONS OF AN EXISTING CONTEXT: ONLY CREATE A MISSING ONE
    DatabaseContext.DatabaseContextTL targetContext = DatabaseContext.INSTANCE.getContextIfExists(target.getDatabasePath());
    if (targetContext == null)
      targetContext = DatabaseContext.INSTANCE.init(target);

    final SecurityDatabaseUser user = currentUser(source);
    if (user == null)
      return read.get();

    final SecurityDatabaseUser targetUser = user.onDatabase(target);
    if (targetUser == null)
      throw new SecurityException("User '" + user.getName() + "' is not allowed to access database '" + target.getName() + "'");

    final SecurityDatabaseUser previous = targetContext.getCurrentUser();
    targetContext.setCurrentUser(targetUser);
    try {
      return read.get();
    } finally {
      targetContext.setCurrentUser(previous);
    }
  }
}
