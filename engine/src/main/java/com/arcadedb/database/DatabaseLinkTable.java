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

import com.arcadedb.database.DatabaseLinks.DatabaseLink;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The links of a database as its schema holds them (issue #15819), read once and never changed: a change of the links makes another one. It is
 * asked for every record read through a link, and handing out the JSON it is read from would let a caller change the links with no permission.
 */
public final class DatabaseLinkTable {
  /** The schema extension the links are kept in. */
  public static final String EXTENSION = "databaseLinks";

  static final String LINKS    = "links";
  static final String LAST_ID  = "lastId";
  static final String ID       = "id";
  static final String DATABASE = "database";
  /** The numbers of the dropped links, with the database each one was of. */
  static final String DROPPED  = "dropped";

  private final List<DatabaseLink>   links;
  private final DatabaseLink[]       byId;
  private final Map<Integer, String> dropped;
  private final int                  lastId;

  private DatabaseLinkTable(final List<DatabaseLink> links, final Map<Integer, String> dropped, final int lastId) {
    this.links = List.copyOf(links);
    this.dropped = dropped;
    this.lastId = lastId;
    this.byId = new DatabaseLink[links.isEmpty() ? 0 : links.getLast().id() + 1];
    for (final DatabaseLink link : links)
      byId[link.id()] = link;
  }

  public static DatabaseLinkTable of(final JSONObject extension) {
    final JSONObject linksJson = extension.getJSONObject(LINKS);
    final List<DatabaseLink> links = new ArrayList<>(linksJson.length());
    for (final String name : linksJson.keySet()) {
      final JSONObject link = linksJson.getJSONObject(name);
      links.add(new DatabaseLink(name, link.getInt(ID), link.getString(DATABASE)));
    }
    links.sort(Comparator.comparingInt(DatabaseLink::id));

    final Map<Integer, String> dropped = new TreeMap<>();
    final JSONObject droppedJson = extension.getJSONObject(DROPPED, null);
    if (droppedJson != null)
      for (final String id : droppedJson.keySet())
        dropped.put(Integer.parseInt(id), droppedJson.getString(id));
    return new DatabaseLinkTable(links, dropped, extension.getInt(LAST_ID));
  }

  /** The links, in the order they were created. */
  List<DatabaseLink> links() {
    return links;
  }

  /** The links and the dropped ones, which have no name. */
  List<DatabaseLink> linksEver() {
    final List<DatabaseLink> result = new ArrayList<>(links);
    for (final Map.Entry<Integer, String> entry : dropped.entrySet())
      result.add(new DatabaseLink("", entry.getKey(), entry.getValue()));
    return result;
  }

  /** The link number {@code id}, null when there is none. */
  DatabaseLink byId(final int id) {
    return id > 0 && id < byId.length ? byId[id] : null;
  }

  DatabaseLink byName(final String name) {
    for (final DatabaseLink link : links)
      if (link.name().equals(name))
        return link;
    return null;
  }

  DatabaseLink toDatabase(final String database) {
    for (final DatabaseLink link : links)
      if (link.database().equals(database))
        return link;
    return null;
  }

  /** The database the dropped link number {@code id} was to, null when no such link was dropped. */
  String droppedDatabase(final int id) {
    return dropped.get(id);
  }

  /** The number of the dropped link to {@code database}, 0 when there is none. */
  int droppedLinkTo(final String database) {
    for (final Map.Entry<Integer, String> entry : dropped.entrySet())
      if (entry.getValue().equals(database))
        return entry.getKey();
    return 0;
  }

  int lastId() {
    return lastId;
  }
}
