/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.cql.domain;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.immutables.value.Value;

/**
 * Predicate that tests whether the geometry of a feature meets the geometry of at least one member
 * of a named result set of feature identities that is defined by another query of the same query
 * expression:
 *
 * <pre>{@code
 * {
 *   "op": "inResultSetByGeometry",
 *   "args": [ { "property": "position" }, "fs", { "tolerance": 0.02 } ]
 * }
 * }</pre>
 *
 * <p>"In" means "meets the geometry of a member within the tolerance", not "lies within the
 * selection". With a tolerance greater than zero, a feature with an area geometry is selected if it
 * intersects at least one member geometry shrunk by the tolerance, a feature with a point or line
 * geometry if it comes within the tolerance of at least one member geometry. With a tolerance of
 * zero, the geometries have to intersect. The test is made per member, so it cannot be composed
 * from two set predicates.
 *
 * <p>The optional third argument holds the options: {@code tolerance} in the units of the storage
 * CRS (default 0) and {@code geometry}, the geometry property of the producing feature type
 * (default its primary geometry).
 *
 * <p>This predicate has no CQL2-Text encoding; it can only be used in a query expression.
 */
@Value.Immutable
@JsonDeserialize(using = InResultSetByGeometry.Deserializer.class)
@JsonSerialize(using = InResultSetByGeometry.Serializer.class)
public interface InResultSetByGeometry extends BinaryScalarOperation, ResultSetReference {

  String TYPE = "inResultSetByGeometry";
  String OPTION_TOLERANCE = "tolerance";
  String OPTION_GEOMETRY = "geometry";

  @Override
  @Value.Derived
  default String getOp() {
    return TYPE;
  }

  /**
   * Tolerance of the test in the units of the storage CRS. Zero means that the geometries have to
   * intersect.
   */
  @Value.Default
  default double getTolerance() {
    return 0.0;
  }

  /**
   * Geometry property of the producing feature type whose values are tested. If empty, the primary
   * geometry of the producing feature type is used.
   */
  Optional<String> getProducerGeometry();

  /** Feature type of the query that defines the result set. */
  @Override
  @JsonIgnore
  Optional<String> getProducerType();

  /** Effective filter of the query that defines the result set. */
  @Override
  @JsonIgnore
  Optional<Cql2Expression> getProducerFilter();

  /**
   * Ids of the members of the result set, materialized by the service before the filter is encoded;
   * an empty list means the result set has no members.
   */
  @JsonIgnore
  Optional<List<Object>> getMaterializedValues();

  /** Name of a table the service has materialized the ids of the members into. */
  @Override
  @JsonIgnore
  Optional<String> getMaterializedTable();

  /**
   * Extent of the member geometries as minimum and maximum coordinates (minx, miny, maxx, maxy),
   * computed by the service before the filter is encoded. An empty list means that no member has a
   * geometry.
   */
  @JsonIgnore
  Optional<List<Double>> getMaterializedExtent();

  /**
   * Name of a table the service has materialized the prepared member geometries into, for the
   * tolerance of this predicate.
   */
  @JsonIgnore
  Optional<String> getMaterializedGeometryTable();

  @Override
  @JsonIgnore
  @Value.Lazy
  default String getSetName() {
    return String.valueOf(((ScalarLiteral) getArgs().get(1)).getValue());
  }

  /** Geometry property of the consuming feature type. */
  @JsonIgnore
  @Value.Lazy
  default Property getProperty() {
    return (Property) getArgs().get(0);
  }

  @Value.Check
  default void checkArgs() {
    Preconditions.checkState(
        getArgs().size() == 2 && getArgs().get(0) instanceof Property,
        "the first argument of %s must be a geometry property, found: %s",
        TYPE,
        getArgs());
    Preconditions.checkState(
        getArgs().get(1) instanceof ScalarLiteral
            && ((ScalarLiteral) getArgs().get(1)).getType() == String.class,
        "the second argument of %s must be the name of a result set, found: %s",
        TYPE,
        getArgs().get(1));
    Preconditions.checkState(
        Double.isFinite(getTolerance()) && getTolerance() >= 0,
        "the tolerance of %s must be a number of at least 0, found: %s",
        TYPE,
        getTolerance());
  }

  static InResultSetByGeometry of(String property, String setName) {
    return of(Property.of(property), setName, 0.0, Optional.empty());
  }

  static InResultSetByGeometry of(
      Property property, String setName, double tolerance, Optional<String> producerGeometry) {
    return new ImmutableInResultSetByGeometry.Builder()
        .args(ImmutableList.of(property, ScalarLiteral.of(setName)))
        .tolerance(tolerance)
        .producerGeometry(producerGeometry)
        .build();
  }

  abstract class Builder extends BinaryScalarOperation.Builder<InResultSetByGeometry> {}

  class Deserializer extends StdDeserializer<InResultSetByGeometry> {

    private static final long serialVersionUID = 1L;
    private static final Set<String> OPTIONS = Set.of(OPTION_TOLERANCE, OPTION_GEOMETRY);

    protected Deserializer() {
      this(null);
    }

    protected Deserializer(Class<?> vc) {
      super(vc);
    }

    @Override
    @SuppressWarnings("PMD.CyclomaticComplexity")
    public InResultSetByGeometry deserialize(JsonParser parser, DeserializationContext ctxt)
        throws IOException {
      JsonNode node = parser.getCodec().readTree(parser);
      JsonNode args = node.get("args");

      if (args == null || !args.isArray() || args.size() < 2 || args.size() > 3) {
        throw new JsonParseException(
            parser,
            String.format(
                "%s must have two or three arguments: a geometry property, a result set and"
                    + " optionally an object with options.",
                TYPE));
      }
      if (!args.get(0).isObject() || args.get(0).get("property") == null) {
        throw new JsonParseException(
            parser, String.format("The first argument of %s must be a geometry property.", TYPE));
      }
      if (!args.get(1).isTextual()) {
        throw new JsonParseException(
            parser,
            String.format("The second argument of %s must be the name of a result set.", TYPE));
      }

      JsonNode options = args.size() == 3 ? args.get(2) : null;
      if (options != null && !options.isObject()) {
        throw new JsonParseException(
            parser,
            String.format("The third argument of %s must be an object with options.", TYPE));
      }
      if (options != null) {
        checkOptionNames(parser, options);
      }

      Property property = parser.getCodec().treeToValue(args.get(0), Property.class);

      return of(
          property,
          args.get(1).asText(),
          readTolerance(parser, options),
          readProducerGeometry(parser, options));
    }

    private static void checkOptionNames(JsonParser parser, JsonNode options)
        throws JsonParseException {
      Iterator<Map.Entry<String, JsonNode>> fields = options.fields();
      while (fields.hasNext()) {
        String name = fields.next().getKey();
        if (!OPTIONS.contains(name)) {
          throw new JsonParseException(
              parser,
              String.format(
                  "Unknown option '%s' of %s, known options are: %s, %s.",
                  name, TYPE, OPTION_TOLERANCE, OPTION_GEOMETRY));
        }
      }
    }

    private static double readTolerance(JsonParser parser, JsonNode options)
        throws JsonParseException {
      JsonNode tolerance = options == null ? null : options.get(OPTION_TOLERANCE);
      if (tolerance == null) {
        return 0.0;
      }
      if (!tolerance.isNumber()
          || !Double.isFinite(tolerance.asDouble())
          || tolerance.asDouble() < 0) {
        throw new JsonParseException(
            parser,
            String.format(
                "The option '%s' of %s must be a number of at least 0.", OPTION_TOLERANCE, TYPE));
      }
      return tolerance.asDouble();
    }

    private static Optional<String> readProducerGeometry(JsonParser parser, JsonNode options)
        throws JsonParseException {
      JsonNode geometry = options == null ? null : options.get(OPTION_GEOMETRY);
      if (geometry == null) {
        return Optional.empty();
      }
      if (!geometry.isTextual() || geometry.asText().isBlank()) {
        throw new JsonParseException(
            parser,
            String.format(
                "The option '%s' of %s must be the name of a geometry property.",
                OPTION_GEOMETRY, TYPE));
      }
      return Optional.of(geometry.asText());
    }
  }

  class Serializer extends StdSerializer<InResultSetByGeometry> {

    private static final long serialVersionUID = 1L;

    protected Serializer() {
      this(null);
    }

    protected Serializer(Class<InResultSetByGeometry> t) {
      super(t);
    }

    @Override
    public void serialize(
        InResultSetByGeometry value, JsonGenerator gen, SerializerProvider serializers)
        throws IOException {
      gen.writeStartObject();
      gen.writeStringField("op", value.getOp());
      gen.writeFieldName("args");
      gen.writeStartArray();
      gen.writeObject(value.getProperty());
      gen.writeString(value.getSetName());
      if (value.getTolerance() > 0 || value.getProducerGeometry().isPresent()) {
        gen.writeStartObject();
        if (value.getTolerance() > 0) {
          gen.writeNumberField(OPTION_TOLERANCE, value.getTolerance());
        }
        if (value.getProducerGeometry().isPresent()) {
          gen.writeStringField(OPTION_GEOMETRY, value.getProducerGeometry().get());
        }
        gen.writeEndObject();
      }
      gen.writeEndArray();
      gen.writeEndObject();
    }

    // the op is written above; with EXISTING_PROPERTY there is no separate type id to add
    @Override
    public void serializeWithType(
        InResultSetByGeometry value,
        JsonGenerator gen,
        SerializerProvider serializers,
        TypeSerializer typeSerializer)
        throws IOException {
      serialize(value, gen, serializers);
    }
  }
}
