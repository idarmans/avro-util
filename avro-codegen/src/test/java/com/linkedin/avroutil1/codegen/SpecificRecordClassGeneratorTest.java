/*
 * Copyright 2022 LinkedIn Corp.
 * Licensed under the BSD 2-Clause License (the "License").
 * See License in the project root for license information.
 */

package com.linkedin.avroutil1.codegen;

import com.linkedin.avroutil1.compatibility.AvroVersion;
import com.linkedin.avroutil1.compatibility.HelperConsts;
import com.linkedin.avroutil1.compatibility.StringUtils;
import com.linkedin.avroutil1.model.AvroJavaStringRepresentation;
import com.linkedin.avroutil1.model.AvroNamedSchema;
import com.linkedin.avroutil1.model.AvroRecordSchema;
import com.linkedin.avroutil1.parser.avsc.AvscParseResult;
import com.linkedin.avroutil1.parser.avsc.AvscParser;
import com.linkedin.avroutil1.testcommon.TestUtil;
import com.linkedin.avroutil1.testutil.CompilerHelper;
import com.squareup.javapoet.JavaFile;
import java.io.IOException;
import javax.tools.JavaFileObject;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class SpecificRecordClassGeneratorTest {
  @DataProvider
  Object[][] schemaPaths() {
    return new Object[][]{
        {"schemas/ArrayOfRecords.avsc", false},
        {"schemas/ArrayOfStringRecord.avsc", true},
        {"schemas/BuilderTester.avsc", false},
        {"schemas/DollarSignInDoc.avsc", true},
        {"schemas/MoneyRange.avsc", false},
        {"schemas/RecordDefault.avsc", false},
        {"schemas/RecordWithRecordOfEnum.avsc", false},
        {"schemas/RecordWithRecordOfRecord.avsc", false},
        {"schemas/SimpleEnum.avsc", true},
        {"schemas/SimpleEnumWithHugeDoc.avsc", true},
        {"schemas/SimpleFixed.avsc", true},
        {"schemas/SimpleFixedWithHugeDoc.avsc", true},
        {"schemas/TestCollections.avsc", true},
        {"schemas/TestProblematicRecord.avsc", true},
        {"schemas/TestRecord.avsc", false}
    };
  }

  @Test(dataProvider = "schemaPaths")
  public void testSchema(String path, boolean checkCompiles) throws Exception {
    String avsc = TestUtil.load(path);
    AvscParser parser = new AvscParser();
    AvscParseResult result = parser.parse(avsc);
    Assert.assertNull(result.getParseError());
    AvroNamedSchema schema = (AvroNamedSchema) result.getTopLevelSchema();
    Assert.assertNotNull(schema);

    SpecificRecordClassGenerator generator = new SpecificRecordClassGenerator();
    JavaFileObject javaFileObject =
        generator.generateSpecificClass(schema, SpecificRecordGenerationConfig.BROAD_COMPATIBILITY).toJavaFileObject();

    if (checkCompiles) {
      CompilerHelper.assertCompiles(javaFileObject);
    }
  }

  @Test
  public void testHasDeprecatedFieldsComment() throws IOException, ClassNotFoundException {
    String avsc = TestUtil.load("schemas/BuilderTester.avsc");
    SpecificRecordClassGenerator generator = new SpecificRecordClassGenerator();
    AvscParser parser = new AvscParser();
    AvscParseResult result = parser.parse(avsc);
    Assert.assertNull(result.getParseError());
    AvroRecordSchema schema  = (AvroRecordSchema) result.getTopLevelSchema();

    JavaFileObject javaFileObject =
        generator.generateSpecificClass(schema, SpecificRecordGenerationConfig.BROAD_COMPATIBILITY).toJavaFileObject();
    Assert.assertEquals(StringUtils.countMatches(javaFileObject.getCharContent(false).toString(),
            "/**\n" + "   * @deprecated public fields are deprecated. Please use setters/getters.\n" + "   */"),
        schema.getFields().size());
  }

  @DataProvider
  public Object[][] decodedMapHandoffConfigurations() {
    return new Object[][]{
        {true, true, true},
        {false, true, false},
        {true, false, false}
    };
  }

  @Test(dataProvider = "decodedMapHandoffConfigurations")
  public void testDecodedMapHandoffRequiresUtf8Storage(boolean utf8Encoding, boolean utf8Put, boolean hasHandoff)
      throws Exception {
    String avsc = "{\"type\":\"record\",\"name\":\"ConfiguredMapRecord\",\"fields\":["
        + "{\"name\":\"directMap\",\"type\":{\"type\":\"map\",\"values\":\"string\"}},"
        + "{\"name\":\"nullableMap\",\"type\":[\"null\",{\"type\":\"map\",\"values\":\"string\"}]}]}";
    AvscParseResult result = new AvscParser().parse(avsc);
    Assert.assertNull(result.getParseError());
    SpecificRecordGenerationConfig config =
        SpecificRecordGenerationConfig.getBroadCompatibilitySpecificRecordGenerationConfig(
            AvroJavaStringRepresentation.CHAR_SEQUENCE, AvroJavaStringRepresentation.CHAR_SEQUENCE,
            AvroVersion.AVRO_1_4, utf8Put, utf8Encoding);

    JavaFile generated = new SpecificRecordClassGenerator()
        .generateSpecificClass((AvroRecordSchema) result.getTopLevelSchema(), config);

    Assert.assertEquals(generated.typeSpec.methodSpecs.stream()
        .anyMatch(method -> HelperConsts.FAST_SERDE_DECODED_UTF8_MAP_METHOD.equals(method.name)), hasHandoff);
    CompilerHelper.assertCompiles(generated.toJavaFileObject());
  }
}
