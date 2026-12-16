/*
 * Copyright 2026 LinkedIn Corp.
 * Licensed under the BSD 2-Clause License (the "License").
 * See License in the project root for license information.
 */

package com.linkedin.avro.fastserde;

import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecordBase;


/**
 * Specific record exposing the maps received at the handoff/put boundary without replacing the decoder or map factory.
 */
public class MapHandoffRecord extends SpecificRecordBase {
  public static final Schema SCHEMA$ = AvroCompatibilityHelper.parse(
      "{\"type\":\"record\",\"name\":\"MapHandoffRecord\",\"namespace\":\"com.linkedin.avro.fastserde\","
          + "\"fields\":[{\"name\":\"directMap\",\"type\":{\"type\":\"map\",\"values\":\"string\"}},"
          + "{\"name\":\"filler\",\"type\":\"int\"},"
          + "{\"name\":\"nullableMap\",\"type\":[{\"type\":\"map\",\"values\":\"string\"},\"null\"]},"
          + "{\"name\":\"recordMap\",\"type\":{\"type\":\"map\",\"values\":{\"type\":\"record\","
          + "\"name\":\"DecodedMapValue\",\"namespace\":\"com.linkedin.avro.fastserde.generated.ownavro\","
          + "\"fields\":[{\"name\":\"value\",\"type\":\"long\"}]}}}]}");

  private final Object[] values = new Object[4];
  final Map<?, ?>[] adoptedMaps = new Map<?, ?>[4];
  final Object[] putValues = new Object[4];

  @Override
  public Schema getSchema() {
    return SCHEMA$;
  }

  @Override
  public Object get(int field) {
    return values[field];
  }

  @Override
  public void put(int field, Object value) {
    putValues[field] = value;
    values[field] = value;
  }

  public boolean avroutil$adoptDecodedUtf8Map(int field, Object value) {
    adoptedMaps[field] = (Map<?, ?>) value;
    values[field] = value;
    return true;
  }
}
