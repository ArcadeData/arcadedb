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
package com.arcadedb.mongo;

import de.bwaldvogel.mongo.backend.Constants;
import de.bwaldvogel.mongo.backend.Missing;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.backend.aggregation.stage.ReplaceRootStage;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.BadValueException;
import de.bwaldvogel.mongo.exception.ConversionFailureException;
import de.bwaldvogel.mongo.exception.ErrorCode;
import de.bwaldvogel.mongo.exception.FailedToOptimizePipelineError;
import de.bwaldvogel.mongo.exception.MongoServerError;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * The stages of an aggregation that answer what an expression computes, {@code $project}, {@code $addFields} and {@code $replaceRoot},
 * each expression evaluated once (issue #15687). The library's own stages evaluate with {@code Expression.evaluateDocument}, which
 * evaluates the fields of a document it computed a second time, and its {@code $addFields} a third time, against the sub-document it
 * writes into: a string of the data that starts with {@code $} was answered as the value of the path it reads as. See
 * {@link MongoExpression}.
 * <p>
 * The stages are the library's in everything else: it has parsed and validated them, a field is placed where it places it, and the
 * errors are its own, under the same prefix. An {@code $addFields} differs in two more things, which are what mongod does: its
 * expressions read the document the stage is given, not the fields the stage has added so far, and a document it computes replaces
 * the field, where the library merged it into the document that was there; a document written in the stage is still merged. The
 * stage copies the sub-document it writes into: the document it is given is left as it was.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoComputedStage {
  private MongoComputedStage() {
  }

  /**
   * The failure of an expression of a {@code $project}, as the library reports it: under a prefix of its own, which the aggregation
   * does not prefix again. The library's exception cannot be made from here.
   */
  static final class InvalidProjectException extends MongoServerError {
    private static final long serialVersionUID = 1L;

    private InvalidProjectException(final MongoServerError cause) {
      super(cause.getCode(), cause.getCodeName(), "Invalid $project :: caused by :: " + cause.getMessageWithoutErrorCode(), cause);
    }
  }

  /**
   * The stage, or {@code null} when {@code stage} is none of the three, or one whose specification the library refuses.
   *
   * @param stage a stage the library has parsed
   */
  static UnaryOperator<Document> of(final Document stage) {
    if (stage.size() != 1)
      return null;
    final Map.Entry<String, Object> entry = stage.entrySet().iterator().next();
    if (!(entry.getValue() instanceof Document specification))
      return null;
    return switch (entry.getKey()) {
      case "$project" -> specification.isEmpty() ? null : new Project(specification);
      case "$addFields" -> specification.isEmpty() ? null : new AddFields(new Fields(specification));
      case "$replaceRoot" -> Missing.isNullOrMissing(specification.getOrMissing("newRoot")) ? null : new ReplaceRoot(specification);
      default -> null;
    };
  }

  private static final class Project implements UnaryOperator<Document> {
    private static final byte INCLUDED = 0;
    private static final byte EXCLUDED = 1;
    private static final byte NULL     = 2;
    private static final byte LIST     = 3;
    private static final byte COMPUTED = 4;

    private final String[] names;
    private final byte[]   kinds;
    /** A {@link MongoExpression}, or an array of them for a list. */
    private final Object[] expressions;
    private final boolean  hasInclusions;
    private final boolean  copiesId;

    private Project(final Document projection) {
      names = new String[projection.size()];
      kinds = new byte[names.length];
      expressions = new Object[names.length];
      boolean inclusions = false;
      int i = 0;
      for (final Map.Entry<String, Object> entry : projection.entrySet()) {
        final Object value = entry.getValue();
        names[i] = entry.getKey();
        inclusions |= Utils.isTrue(value);
        if (value instanceof Number || value instanceof Boolean)
          kinds[i] = Utils.isTrue(value) ? INCLUDED : EXCLUDED;
        else if (value == null)
          kinds[i] = NULL;
        else if (value instanceof List<?> list) {
          final MongoExpression[] items = new MongoExpression[list.size()];
          for (int item = 0; item < items.length; item++)
            items[item] = MongoExpression.of(list.get(item));
          kinds[i] = LIST;
          expressions[i] = items;
        } else {
          kinds[i] = COMPUTED;
          expressions[i] = MongoExpression.of(value);
        }
        i++;
      }
      hasInclusions = inclusions;
      copiesId = inclusions && !projection.containsKey(Constants.ID_FIELD);
    }

    @Override
    public Document apply(final Document document) {
      try {
        final Document result;
        if (hasInclusions) {
          result = new Document();
          if (copiesId)
            Utils.copySubdocumentValue(document, result, Constants.ID_FIELD);
        } else
          result = document.cloneDeeply();

        for (int i = 0; i < names.length; i++) {
          final String field = names[i];
          switch (kinds[i]) {
          case INCLUDED -> Utils.copySubdocumentValue(document, result, field);
          case EXCLUDED -> Utils.removeSubdocumentValue(result, field);
          case NULL -> result.put(field, null);
          case LIST -> {
            final MongoExpression[] items = (MongoExpression[]) expressions[i];
            final List<Object> values = new ArrayList<>(items.length);
            for (final MongoExpression item : items)
              values.add(item.evaluate(document));
            result.put(field, values);
          }
          default -> {
            final Object value = ((MongoExpression) expressions[i]).evaluate(document);
            if (!(value instanceof Missing))
              result.put(field, value);
          }
          }
        }
        return result;
      } catch (final ConversionFailureException | FailedToOptimizePipelineError | BadValueException e) {
        throw e;
      } catch (final MongoServerError e) {
        if (e.hasCode(ErrorCode._34471, ErrorCode._40390))
          throw e;
        throw new InvalidProjectException(e);
      }
    }
  }

  /** The fields of an {@code $addFields}, or of a document written in it: each one an expression, or the fields of such a document. */
  private static final class Fields {
    private final String[] names;
    /** A {@link MongoExpression} or a {@link Fields}. */
    private final Object[] values;

    private Fields(final Document specification) {
      names = new String[specification.size()];
      values = new Object[names.length];
      int i = 0;
      for (final Map.Entry<String, Object> entry : specification.entrySet()) {
        names[i] = entry.getKey();
        values[i++] = entry.getValue() instanceof Document document && !MongoExpression.isOperator(document) ?
            new Fields(document) :
            MongoExpression.of(entry.getValue());
      }
    }

    /**
     * @param target what the fields are written into, a copy this stage made
     * @param source the document the expressions read
     */
    private void writeInto(final Document target, final Document source) {
      for (int i = 0; i < names.length; i++) {
        final String name = names[i];
        if (values[i] instanceof Fields nested) {
          // merged into the document that is there, which is copied: the one the stage was given may be read by someone else
          final Document written = target.get(name) instanceof Document existing ? existing.clone() : new Document();
          target.put(name, written);
          nested.writeInto(written, source);
        } else {
          final Object value = ((MongoExpression) values[i]).evaluate(source);
          if (value instanceof Missing)
            target.remove(name);
          else
            target.put(name, value);
        }
      }
    }
  }

  private static final class AddFields implements UnaryOperator<Document> {
    private final Fields fields;

    private AddFields(final Fields fields) {
      this.fields = fields;
    }

    @Override
    public Document apply(final Document document) {
      final Document result = document.clone();
      fields.writeInto(result, document);
      return result;
    }
  }

  private static final class ReplaceRoot implements UnaryOperator<Document> {
    private final MongoExpression  newRoot;
    /** The library's stage, which refuses a root that is no document with its own error. */
    private final ReplaceRootStage refusal;

    private ReplaceRoot(final Document specification) {
      newRoot = MongoExpression.of(specification.get("newRoot"));
      refusal = new ReplaceRootStage(specification);
    }

    @Override
    public Document apply(final Document document) {
      if (newRoot.evaluate(document) instanceof Document root)
        return root;
      // no document: the library evaluates the expression to the same value, which it does not evaluate again, and refuses it
      return refusal.apply(Stream.of(document)).findFirst().orElseThrow();
    }
  }
}
