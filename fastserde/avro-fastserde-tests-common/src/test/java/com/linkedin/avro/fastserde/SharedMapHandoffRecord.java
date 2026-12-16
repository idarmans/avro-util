/*
 * Copyright 2026 LinkedIn Corp.
 * Licensed under the BSD 2-Clause License (the "License").
 * See License in the project root for license information.
 */

package com.linkedin.avro.fastserde;

import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.avroutil1.compatibility.collectiontransformer.MapTransformer;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.util.Utf8;


public class SharedMapHandoffRecord extends MapHandoffRecord {
  public static final Map<Utf8, Utf8> SHARED_MAP = new HashMap<>();
  public static final Schema SCHEMA$ = AvroCompatibilityHelper.newSchema(MapHandoffRecord.SCHEMA$)
      .setName("SharedMapHandoffRecord").build();

  @Override
  public Schema getSchema() {
    return SCHEMA$;
  }

  @Override
  public Object get(int field) {
    Object value = super.get(field);
    return field == 0 && value == null ? SHARED_MAP : value;
  }

  @Override
  public void put(int field, Object value) {
    super.put(field, field == 0 ? MapTransformer.convertToUtf8(value) : value);
  }

  @Override
  public boolean avroutil$adoptDecodedUtf8Map(int field, Object value) {
    return super.avroutil$adoptDecodedUtf8Map(field, value);
  }
}
