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
package com.arcadedb.schema.trigger;

import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.Record;
import com.arcadedb.function.polyglot.JavascriptFunctionDefinition;
import com.arcadedb.query.polyglot.HostBackedProxy;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.Proxy;
import org.graalvm.polyglot.proxy.ProxyArray;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.arcadedb.schema.Property.RID_PROPERTY;
import static com.arcadedb.schema.Property.TYPE_PROPERTY;

/**
 * The {@code record} and {@code oldRecord} of a JavaScript trigger: the properties of the document as members ({@code record.email},
 * {@code record["email"]}, and {@code record.email = "x"} on a document that can be changed), as the trigger documentation writes them.
 * <p>
 * Any other member is the one the document itself answers to the script, resolved by GraalVM under the host access policy of the
 * context: {@code record.get("email")}, {@code record.getIdentity()} and the other methods of the record API keep working, and the
 * methods the sandbox refuses stay refused. A property wins over a method of the same name, as an own property of a script object
 * hides a method of its prototype: on a type with a property called {@code size}, {@code record.size} is the property, and nothing but
 * the property can be read with the syntax the documentation gives. {@code @rid} and {@code @type} answer the identity and the type
 * name.
 * <p>
 * The members a script enumerates ({@code Object.keys(record)}, {@code for (k in record)}, {@code JSON.stringify(record)}) are the
 * properties alone: the attributes and the methods answer when asked by name and are not listed, like the members of a script object
 * that are not enumerable.
 * <p>
 * An embedded document read from a property is handed out the same way, so {@code record.address.city} reads as {@code record.city}
 * does. A value a script assigns is copied into Java values before it is stored (a script object as a map, an array as a list, a
 * {@code Date} as a date): nothing that belongs to the script context of the trigger ends in the record, which outlives the firing
 * and is serialized by a thread that is not inside that context. Where a script passes the proxy to a Java method, the method
 * receives the record ({@link HostBackedProxy}).
 */
final class TriggerRecordProxy implements HostBackedProxy {
  /**
   * How deep the objects and arrays of an assigned value may nest. A script object can hold itself, and a copy has no end then: the
   * assignment is refused instead of running out of stack.
   */
  static final int MAX_ASSIGNED_VALUE_DEPTH = 64;

  private final Record record;
  /** The record as the script sees a Java object, for the members that are not properties. Resolved on first use. */
  private       Value  host;

  TriggerRecordProxy(final Record record) {
    this.record = record;
  }

  /** The proxy of a document, the record itself for anything else (a record that is not a document has no properties). */
  static Object of(final Record record) {
    return record instanceof Document ? new TriggerRecordProxy(record) : record;
  }

  @Override
  public Object hostObject() {
    return record;
  }

  private Document document() {
    return (Document) record;
  }

  /**
   * The record as a value of the context the script runs in, which is the one the calling thread is inside while a member of the
   * proxy is asked: what the value answers is decided by the host access policy of that context, the one the record itself was
   * bound under before. Not synchronized: a proxy is used by the thread of the firing it was built for, under the run lock of the
   * trigger.
   */
  private Value host() {
    Value value = host;
    if (value == null)
      host = value = Context.getCurrent().asValue(record);
    return value;
  }

  @Override
  public Object getMember(final String key) {
    if (RID_PROPERTY.equals(key))
      return record.getIdentity();
    if (TYPE_PROPERTY.equals(key))
      return document().getTypeName();

    final Document document = document();
    final Object value = document.get(key);
    if (value != null)
      // an embedded document reads like the record it is in
      return value instanceof Document embedded ? new TriggerRecordProxy(embedded) : value;
    if (document.has(key))
      return null;
    return host().getMember(key);
  }

  @Override
  public boolean hasMember(final String key) {
    // a name that is no property is asked to the record as a Java object: one lookup more, paid by a method call or a missing name
    return RID_PROPERTY.equals(key) || TYPE_PROPERTY.equals(key) || document().has(key) || host().hasMember(key);
  }

  @Override
  public Object getMemberKeys() {
    // a proxy array, read by the script whatever the host access policy says of Java arrays
    return ProxyArray.fromArray(document().getPropertyNames().toArray());
  }

  @Override
  public void putMember(final String key, final Value value) {
    mutable("assign", key).set(key, toJava(key, value, 0));
  }

  @Override
  public boolean removeMember(final String key) {
    mutable("delete", key).remove(key);
    return true;
  }

  /**
   * The record to write, or the refusal of the write: an assignment that changes nothing has to say so. Not an
   * {@link UnsupportedOperationException}, which GraalVM reads as "this object takes no writes" and leaves to the language to
   * report or to ignore: the assignment could be dropped in silence, as it was before the properties were members.
   */
  private MutableDocument mutable(final String operation, final String key) {
    if (record instanceof MutableDocument mutable)
      return mutable;
    throw new IllegalStateException(
        "Cannot " + operation + " property '" + key + "': the record " + record.getIdentity() + " is read only here");
  }

  /** The Java value stored for what a script assigned: a copy that holds nothing of the script context. */
  private static Object toJava(final String key, final Value value, final int depth) {
    if (value.isNull())
      return null;
    if (value.isHostObject())
      return value.asHostObject();
    if (value.isProxyObject()) {
      final Proxy proxy = value.asProxyObject();
      // the record itself, or what the engine built for the script out of Java lists and maps
      return proxy instanceof HostBackedProxy backed ? backed.hostObject() : JavascriptFunctionDefinition.jsAnyToJava(proxy);
    }
    if (value.isString())
      return value.asString();
    if (value.isBoolean())
      return value.asBoolean();
    if (value.isNumber()) {
      if (value.fitsInInt())
        return value.asInt();
      if (value.fitsInLong())
        return value.asLong();
      if (value.fitsInDouble())
        return value.asDouble();
      if (value.fitsInBigInteger())
        return value.asBigInteger();
      throw new IllegalArgumentException("Cannot assign property '" + key + "': the number " + value + " cannot be stored");
    }
    // a JavaScript Date
    if (value.isInstant())
      return Date.from(value.asInstant());
    if (value.canExecute() || value.canInstantiate())
      throw new IllegalArgumentException("Cannot assign property '" + key + "': a function cannot be stored");

    final boolean array = value.hasArrayElements();
    if (!array && !value.hasMembers())
      throw new IllegalArgumentException("Cannot assign property '" + key + "': the value " + value + " cannot be stored");
    if (depth >= MAX_ASSIGNED_VALUE_DEPTH)
      throw new IllegalArgumentException("Cannot assign property '" + key + "': the value nests deeper than "
          + MAX_ASSIGNED_VALUE_DEPTH + " levels, or holds itself");

    if (array) {
      // the length of a script array is its highest index plus one, not what it holds: no room is reserved from it
      final long size = value.getArraySize();
      final List<Object> list = new ArrayList<>();
      for (long i = 0; i < size; i++)
        list.add(toJava(key, value.getArrayElement(i), depth + 1));
      return list;
    }

    final Map<String, Object> map = new LinkedHashMap<>();
    for (final String member : value.getMemberKeys())
      map.put(member, toJava(key, value.getMember(member), depth + 1));
    return map;
  }
}
