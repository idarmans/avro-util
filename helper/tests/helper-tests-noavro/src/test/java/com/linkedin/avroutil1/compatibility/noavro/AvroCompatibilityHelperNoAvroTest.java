/*
 * Copyright 2020 LinkedIn Corp.
 * Licensed under the BSD 2-Clause License (the "License").
 * See License in the project root for license information.
 */

package com.linkedin.avroutil1.compatibility.noavro;

import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.avroutil1.compatibility.AvroVersion;
import com.linkedin.avroutil1.compatibility.collectiontransformer.MapTransformer;
import java.util.Collections;
import java.util.Map;
import org.testng.Assert;
import org.testng.annotations.Test;


public class AvroCompatibilityHelperNoAvroTest {

  @Test
  public void testStringMapWithoutAvro() {
    Map<String, String> map = Collections.singletonMap("key", "value");
    Assert.assertEquals(MapTransformer.getStringMap(map), map);
  }

  @Test
  public void testAvroVersionDetection() {
    AvroVersion expected = null;
    AvroVersion detected = AvroCompatibilityHelper.getRuntimeAvroVersion();
    Assert.assertEquals(detected, expected, "expected " + expected + ", got " + detected);
  }
}
