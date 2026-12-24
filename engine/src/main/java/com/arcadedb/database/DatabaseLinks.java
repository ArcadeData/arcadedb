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
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.LinkedEdge;
import com.arcadedb.graph.LinkedVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;

import java.io.File;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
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
 * direction. One of a unidirectional type writes nothing in the target, and the commit does not check that its target is still there;</li>
 * <li>the two databases of a commit are published one after the other, so a reader can see the edge from one side only for a moment.</li>
 * </ul>
 * <p>
 * The target must be already open and placed next to the source database. Its records are read-only, except for the incoming edges of its
 * vertices.
 */
public final class DatabaseLinks {
  private static final String EXTENSION = "databaseLinks";
  private static final String LINKS     = "links";
  private static final String LAST_ID   = "lastId";
  /** The numbers of the dropped links, with the database each one was of. */
  private static final String DROPPED   = "dropped";

  private DatabaseLinks() {
  }

  /** A link of a database: its name, the number its RIDs carry, and the database it points to. */
  public record DatabaseLink(String name, int id, String database) {
  }

  /**
   * Adds a link to {@code source}. Nothing is written in the target: the number is private to the source, and following references the other
   * way takes a link in the target.
   *
   * @return the link, with the number its RIDs carry
   */
  public static synchronized DatabaseLink create(final Database source, final String name, final String targetDatabaseName) {
    final DatabaseInternal database = (DatabaseInternal) source;
    // ASKED FIRST: WITHOUT IT THE REFUSALS BELOW TELL WHICH DATABASES EXIST
    database.checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);

    final DatabaseInternal served = database.getEmbedded().getWrappedDatabaseInstance();
    if (source.getSchema().getEmbedded().isReplicatedNode() && !served.isReplicated())
      throw new DatabaseLinkException("Database '" + source.getName() + "' is not part of the cluster yet. Please retry");
    served.checkDatabaseLinksCanBeCreated();
    if (name.isBlank())
      throw new IllegalArgumentException("The name of a database link cannot be empty");
    if (targetDatabaseName.isBlank() || targetDatabaseName.contains("/") || targetDatabaseName.contains("\\") || targetDatabaseName.contains(".."))
      throw new IllegalArgumentException("Invalid database name '" + targetDatabaseName + "'");
    if (targetDatabaseName.equals(source.getName()))
      throw new IllegalArgumentException("Database '" + targetDatabaseName + "' cannot have a link to itself");

    final JSONObject current = source.getSchema().getExtension(EXTENSION);
    final JSONObject links = current != null ? current.getJSONObject(LINKS) : new JSONObject();
    if (links.has(name))
      throw new AlreadyExistsException(AlreadyExistsException.Kind.DATABASE_LINK, "Database link '" + name + "' already exists");

    // ONE ANSWER FOR A DATABASE THAT IS NOT THERE AND FOR ONE THE CALLER MAY NOT ACCESS
    final Database target = targetOrNull(source, targetDatabaseName);
    if (target == null || !canCurrentUserAccess(database, target))
      throw new SchemaException("Database '" + targetDatabaseName + "' does not exist, or is not open");

    // A SECOND LINK WOULD GIVE EVERY RECORD OF THAT DATABASE A SECOND RID, AND A QUERY WOULD TAKE IT FOR TWO RECORDS
    for (final String existing : links.keySet())
      if (links.getJSONObject(existing).getString("database").equals(targetDatabaseName))
        throw new AlreadyExistsException(AlreadyExistsException.Kind.DATABASE_LINK,
            "Database '" + targetDatabaseName + "' is already linked, by the database link '" + existing + "'");

    // THE NUMBER OF A DROPPED LINK IS THE ONE OF ITS DATABASE FOR EVER: THE EDGES LEFT BEHIND, ON BOTH SIDES, ARE FOUND AGAIN
    final JSONObject dropped = current != null ? current.getJSONObject(DROPPED, new JSONObject()) : new JSONObject();
    final int previous = droppedLinkTo(dropped, targetDatabaseName);
    final int lastId = current != null ? current.getInt(LAST_ID) : 0;
    final int id = previous > 0 ? previous : lastId + 1;
    if (id > RID.MAX_LINK)
      throw new IllegalStateException("Database '" + source.getName() + "' used all its " + RID.MAX_LINK
          + " link numbers: the number of a dropped link is not given to another database");
    dropped.remove(String.valueOf(id));

    links.put(name, new JSONObject().put("id", id).put("database", targetDatabaseName));
    // THE COMMITS OVER THE TWO DATABASES WRITE IT
    LinkedCommit.createPendingType(source);
    source.getSchema().setExtension(EXTENSION, new JSONObject().put(LAST_ID, Math.max(lastId, id)).put(LINKS, links).put(DROPPED, dropped));
    return new DatabaseLink(name, id, targetDatabaseName);
  }

  /**
   * Removes a link. The edges and the link properties that use it stay, and fail when they are followed: its number is never given to a link
   * to another database, which would make them point to its records. A new link to the same database gets it back. The edges can be deleted.
   *
   * @return false when there is no such link
   */
  public static synchronized boolean drop(final Database source, final String name) {
    ((DatabaseInternal) source).checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
    final JSONObject current = source.getSchema().getExtension(EXTENSION);
    if (current == null || !current.getJSONObject(LINKS).has(name))
      return false;
    final JSONObject link = current.getJSONObject(LINKS).getJSONObject(name);
    current.getJSONObject(LINKS).remove(name);
    current.put(DROPPED, current.getJSONObject(DROPPED, new JSONObject()).put(String.valueOf(link.getInt("id")), link.getString("database")));
    source.getSchema().setExtension(EXTENSION, current);
    return true;
  }

  /** The links of {@code source}, in the order they were created. */
  public static List<DatabaseLink> list(final Database source) {
    final JSONObject links = linksOf(source);
    if (links == null)
      return List.of();
    final List<DatabaseLink> result = new ArrayList<>();
    for (final String name : links.keySet()) {
      final JSONObject link = links.getJSONObject(name);
      result.add(new DatabaseLink(name, link.getInt("id"), link.getString("database")));
    }
    result.sort(Comparator.comparingInt(DatabaseLink::id));
    return result;
  }

  /** Whether the database a link points to is open, so the link can be followed. */
  public static boolean isAvailable(final Database source, final DatabaseLink link) {
    return targetOrNull(source, link.database()) != null;
  }

  /** Whether the current user may know the database a link points to. A database that is not open cannot be asked, and is not hidden. */
  public static boolean isVisible(final Database source, final DatabaseLink link) {
    final Database target = targetOrNull(source, link.database());
    return target == null || canCurrentUserAccess((DatabaseInternal) source, target);
  }

  private static boolean canCurrentUserAccess(final DatabaseInternal source, final Database target) {
    final SecurityDatabaseUser user = currentUser(source);
    return user == null || user.onDatabase(target) != null;
  }

  private static SecurityDatabaseUser currentUser(final DatabaseInternal source) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(source.getDatabasePath());
    return context != null ? context.getCurrentUser() : null;
  }

  private static JSONObject linksOf(final Database source) {
    // NOT getExtension(), WHICH COPIES THE JSON: THIS IS ASKED FOR EVERY RECORD READ THROUGH A LINK
    final JSONObject extension = source.getSchema().getEmbedded().getExtensionForRead(EXTENSION);
    return extension != null ? extension.getJSONObject(LINKS) : null;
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
    return (embedded != null ? embedded.getExtensionForRead(EXTENSION) : schema.getExtension(EXTENSION)) != null;
  }

  /** Whether {@code database} has the link number {@code link}. */
  public static boolean exists(final Database database, final int link) {
    return link > 0 && databaseNameOrNull(database, link) != null;
  }

  /**
   * The type of the record {@code rid} names, read from its bucket without loading it: a type of the linked database for a linked RID. Null
   * when no type has the bucket, or the link does not exist.
   */
  public static DocumentType typeOf(final Database source, final RID rid) {
    final int link = RID.linkOf(rid.getBucketId());
    if (link == 0)
      return source.getSchema().getTypeByBucketId(rid.getBucketId());
    return exists(source, link) ? target((DatabaseInternal) source, link).getSchema().getTypeByBucketId(RID.localBucketOf(rid.getBucketId())) : null;
  }

  /**
   * Whether a JSON text holds a RID of a linked database: a whole string of the form {@code #link:bucket:position}. A client that
   * predates database links reads one as {@code #link:bucket}, the RID of another record, without any error.
   */
  public static boolean containsLinkedRID(final String json) {
    for (int start = json.indexOf("\"#"); start > -1; start = json.indexOf("\"#", start + 2)) {
      int pos = start + 2;
      int numbers = 0;
      while (true) {
        if (numbers == 2 && json.startsWith("-", pos))
          // A LIGHTWEIGHT EDGE HAS NO POSITION: #link:bucket:-1
          ++pos;
        final int from = pos;
        while (pos < json.length() && json.charAt(pos) >= '0' && json.charAt(pos) <= '9')
          ++pos;
        if (pos == from || pos == json.length())
          break;
        ++numbers;
        if (json.charAt(pos) != ':') {
          if (numbers == 3 && json.charAt(pos) == '"')
            return true;
          break;
        }
        ++pos;
      }
    }
    return false;
  }

  /** The RID, seen from {@code source}, of a record of the database behind the link. */
  public static RID newRID(final Database source, final String name, final RID targetRID) {
    final JSONObject links = linksOf(source);
    if (links == null || !links.has(name))
      throw new SchemaException("Database link '" + name + "' does not exist");
    return new DatabaseRID((DatabaseInternal) source,
        RID.linkedBucketId(links.getJSONObject(name).getInt("id"), targetRID.getBucketId()), targetRID.getPosition());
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
    final JSONObject links = linksOf(database);
    if (links != null)
      for (final String existing : links.keySet())
        if (links.getJSONObject(existing).getString("database").equals(name))
          return links.getJSONObject(existing).getInt("id");
    return 0;
  }

  /** As {@link #linkTo}, but a dropped link counts too: the pointers and the edges stored through it carry its number. */
  static int linkEverTo(final Database database, final String name) {
    final int link = linkTo(database, name);
    if (link > 0)
      return link;
    final JSONObject extension = database.getSchema().getEmbedded().getExtensionForRead(EXTENSION);
    return extension != null ? droppedLinkTo(extension.getJSONObject(DROPPED, null), name) : 0;
  }

  private static int droppedLinkTo(final JSONObject dropped, final String name) {
    if (dropped != null)
      for (final String id : dropped.keySet())
        if (dropped.getString(id).equals(name))
          return Integer.parseInt(id);
    return 0;
  }

  /**
   * The database that holds the other side of an edge to delete. Through a dropped link too, when that database is open; null when it is not:
   * the link is not coming back, and what is left here has to be deletable.
   */
  static DatabaseInternal targetOfDelete(final DatabaseInternal source, final int link) {
    if (exists(source, link))
      return target(source, link);
    final JSONObject extension = source.getSchema().getEmbedded().getExtensionForRead(EXTENSION);
    final JSONObject dropped = extension != null ? extension.getJSONObject(DROPPED, null) : null;
    final String name = dropped != null ? dropped.getString(String.valueOf(link), null) : null;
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
    final JSONObject links = linksOf(database);
    if (links != null)
      for (final String existing : links.keySet())
        if (links.getJSONObject(existing).getInt("id") == link)
          return links.getJSONObject(existing).getString("database");
    return null;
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
    for (final DatabaseLink link : list(database))
      if (targetOrNull(database, link.database()) instanceof DatabaseInternal target)
        LinkedCommit.settle(database, target);
  }

  static DatabaseLinkException noLinkBack(final Database source, final Database target) {
    return new DatabaseLinkException("Database '" + target.getName() + "' has no link to '" + source.getName()
        + "', so its vertices cannot hold the other end of an edge: create the link, or use an edge type that is UNIDIRECTIONAL");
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

  /** Whether the current user of {@code database}, that has links, can meet entries of a database that is hidden from it. */
  public static boolean canHideEdges(final DatabaseInternal database) {
    return hasLinks(database) && currentUser(database) != null;
  }

  /** The open database {@code name} next to {@code source}, or null. */
  private static Database targetOrNull(final Database source, final String name) {
    final Database target = DatabaseFactory.getActiveDatabaseInstance(
        new File(source.getDatabasePath()).getParent() + File.separator + name);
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
    final String folder = new File(database.getDatabasePath()).getParent();
    for (final Database other : DatabaseFactory.getActiveDatabaseInstances())
      if (Objects.equals(folder, new File(other.getDatabasePath()).getParent()) && linksOf(other, database.getName()))
        return true;
    return false;
  }

  /** Whether {@code database} has a link, to {@code target} if not null. One that another thread closes meanwhile keeps nothing open. */
  private static boolean linksOf(final Database database, final String target) {
    try {
      return hasLinks(database) && (target == null || linkTo(database, target) > 0);
    } catch (final DatabaseIsClosedException e) {
      return false;
    }
  }

  /**
   * Reads from the target database with the grants the user bound on the source holds there. The user the thread had on the target is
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
