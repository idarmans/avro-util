
package com.linkedin.avro.fastserde;

import com.linkedin.avro.fastserde.customized.DatumReaderCustomization;
import com.linkedin.avro.fastserde.generated.avro.FullRecord;
import com.linkedin.avro.fastserde.generated.avro.InnerRecordNotNull;
import com.linkedin.avro.fastserde.generated.avro.IntRecord;
import com.linkedin.avro.fastserde.generated.avro.MyEnumV2;
import com.linkedin.avro.fastserde.generated.avro.MyRecordV2;
import com.linkedin.avro.fastserde.generated.avro.OuterRecordWithNestedNotNullComplexFields;
import com.linkedin.avro.fastserde.generated.avro.OuterRecordWithNestedNullableComplexFields;
import com.linkedin.avro.fastserde.generated.avro.RecordWithLargeUnionField;
import com.linkedin.avro.fastserde.generated.avro.RecordWithOneNullableText;
import com.linkedin.avro.fastserde.generated.avro.RecordWithOneNullableTextAndDeeplyNestedRecord;
import com.linkedin.avro.fastserde.generated.avro.RemovedTypesTestRecord;
import com.linkedin.avro.fastserde.generated.avro.SplitRecordTest1;
import com.linkedin.avro.fastserde.generated.avro.SplitRecordTest2;
import com.linkedin.avro.fastserde.generated.avro.StringRecord;
import com.linkedin.avro.fastserde.generated.avro.SubRecord;
import com.linkedin.avro.fastserde.generated.avro.TestEnum;
import com.linkedin.avro.fastserde.generated.avro.TestFixed;
import com.linkedin.avro.fastserde.generated.avro.TestLegacyDecodedStringMap;
import com.linkedin.avro.fastserde.generated.avro.TestRecord;
import com.linkedin.avro.fastserde.generated.avro.UnionOfRecordsWithSameNameEnumField;
import com.linkedin.avro.fastserde.generated.ownavro.DecodedMapValue;
import com.linkedin.avro.fastserde.generated.ownavro.MapIsNormalized1;
import com.linkedin.avro.fastserde.generated.ownavro.TestDecodedRecordMap;
import com.linkedin.avro.fastserde.generated.ownavro.TestDecodedStringMaps;
import com.linkedin.avroutil1.compatibility.AvroCodecUtil;
import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.avroutil1.compatibility.AvroRecordUtil;
import com.linkedin.avroutil1.compatibility.StringConverterUtil;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.avro.AvroTypeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.Decoder;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.util.Utf8;
import org.testng.Assert;
import org.testng.annotations.AfterTest;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import org.testng.collections.Lists;
import org.testng.internal.collections.Pair;

import static com.linkedin.avro.fastserde.FastSerdeTestsSupport.*;


public class FastSpecificDeserializerGeneratorTest {

  private File tempDir;
  private ClassLoader classLoader;
  private File mapTestDir;
  private URLClassLoader mapTestLoader;

  private static final List<TestFixed> EMPTY_TEST_FIXED_LIST = new ArrayList<>();

  @DataProvider(name = "SlowFastDeserializer")
  public static Object[][] deserializers() {
    return new Object[][]{{true}, {false}};
  }

  public static TestRecord emptyTestRecord() {
    TestRecord record = new TestRecord();

    TestFixed testFixed1 = new TestFixed();
    testFixed1.bytes(new byte[]{0x01});
    setField(record, "testFixed", testFixed1);
    setField(record, "testFixedArray", EMPTY_TEST_FIXED_LIST);
    TestFixed testFixed2 = new TestFixed();
    testFixed2.bytes(new byte[]{0x01});
    setField(record, "testFixedUnionArray", Arrays.asList(testFixed2));

    setField(record, "testEnum", TestEnum.A);
    setField(record, "testEnumArray", Collections.emptyList());
    setField(record, "testEnumUnionArray", Arrays.asList(TestEnum.A));
    setField(record, "booleanArray", Collections.emptyList());
    setField(record, "doubleArray", Collections.emptyList());
    setField(record, "floatArray", Collections.emptyList());
    setField(record, "intArray", Collections.emptyList());
    setField(record, "longArray", Collections.emptyList());
    setField(record, "stringArray", Collections.emptyList());
    setField(record, "subRecord", new SubRecord());

    setField(record, "recordsArray", Collections.emptyList());
    setField(record, "recordsArrayMap", Collections.emptyList());
    setField(record, "recordsMap", Collections.emptyMap());
    setField(record, "recordsMapArray", Collections.emptyMap());

    setField(record, "testInt", 1);
    setField(record, "testLong", 1l);
    setField(record, "testDouble", 1.0);
    setField(record, "testFloat", 1.0f);
    setField(record, "testBoolean", true);
    setField(record, "testString", "aaa");
    setField(record, "testBytes", ByteBuffer.wrap(new byte[]{0x01, 0x02}));

    return record;
  }

  @BeforeTest(groups = {"deserializationTest"})
  public void prepare() throws Exception {
    tempDir = getCodeGenDirectory();

    classLoader = URLClassLoader.newInstance(new URL[]{tempDir.toURI().toURL()},
        FastSpecificDeserializerGeneratorTest.class.getClassLoader());

    // Keep MapHandoffRecord as the codegen snapshot; compile the other permutations separately.
    mapTestDir = Files.createDirectories(Paths.get("build", "map-tests")).toFile();
    mapTestLoader = URLClassLoader.newInstance(new URL[]{mapTestDir.toURI().toURL()}, getClass().getClassLoader());

    // In order to test the functionality of the record split we set an unusually low number
    FastGenericDeserializerGenerator.setFieldsPerPopulationMethod(2);
  }

  @AfterTest(groups = {"deserializationTest"})
  public void closeMapTestLoader() throws IOException {
    mapTestLoader.close();
  }

  @DataProvider
  public Object[][] mapRoundTrips() {
    Map<Utf8, Utf8> map = new HashMap<>();
    map.put(new Utf8("ascii"), new Utf8("value"));
    map.put(new Utf8("\u00e9\u20ac"), new Utf8("\ud83d\ude00"));
    TestDecodedStringMaps strings = new TestDecodedStringMaps();
    strings.put(0, map);
    strings.put(1, map);
    TestDecodedStringMaps empty = new TestDecodedStringMaps();
    empty.put(0, Collections.emptyMap());
    TestLegacyDecodedStringMap legacy = new TestLegacyDecodedStringMap();
    legacy.put(0, map);
    TestDecodedRecordMap records = new TestDecodedRecordMap();
    records.put(0, decodedRecordMap(map));
    // The eleventh map local must not collide with the generated record variable mapIsNormalized10.
    MapIsNormalized1 many = new MapIsNormalized1();
    for (Schema.Field field : many.getSchema().getFields()) {
      many.put(field.pos(), Collections.singletonMap(new Utf8("key"), new Utf8(field.name())));
    }
    return new Object[][]{{strings, false}, {empty, false}, {records, false}, {many, false},
        {legacy, false}, {legacy, true}, {strings, true}};
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "mapRoundTrips")
  public void shouldRoundTripMapFields(SpecificRecord input, boolean hideHelper) throws IOException {
    Schema schema = input.getSchema();
    // Both variants generate the same class name but different source.
    File output = hideHelper
        ? Files.createDirectories(mapTestDir.toPath().resolve("without-handoff")).toFile() : mapTestDir;
    try (URLClassLoader loader = hideHelper ? generatedClassLoaderWithoutHandoff(output) : null) {
      FastDeserializer<SpecificRecord> deserializer = new FastSpecificDeserializerGenerator<SpecificRecord>(
          schema, schema, output, hideHelper ? loader : mapTestLoader, null, null).generateDeserializer();
      SpecificRecord decoded = deserializer.deserialize(specificDataAsDecoder(input));
      for (Schema.Field field : schema.getFields()) {
        Assert.assertEquals(getField(decoded, field.name()), getField(input, field.name()), field.name());
      }
    }
  }

  @DataProvider
  public Object[][] decodedMapSizes() {
    return new Object[][]{{0, true}, {2, true}, {2, false}};
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "decodedMapSizes")
  public void shouldAdoptDecodedMapsWithoutCallingPut(int size, boolean nullableMapPresent) throws IOException {
    Map<Utf8, Utf8> map = new HashMap<>();
    for (int i = 0; i < size; i++) {
      map.put(new Utf8("key" + i), new Utf8("\u00e9\u20ac\ud83d\ude00" + i));
    }

    byte[] payload = mapHandoffRecordBytes(map, nullableMapPresent);
    BinaryDecoder decoder = byteArrayDecoder(payload);
    FastDeserializer<MapHandoffRecord> deserializer = mapHandoffRecordDeserializer();

    MapHandoffRecord decoded = deserializer.deserialize(decoder);
    Arrays.fill(payload, (byte) 0);
    byte[] replacement = mapHandoffRecordBytes(
        Collections.singletonMap(new Utf8("later"), new Utf8("changed")), false);
    BinaryDecoder reused = AvroCompatibilityHelper.newBinaryDecoder(replacement, 0, replacement.length, decoder);
    Assert.assertSame(reused, decoder);
    deserializer.deserialize(reused);
    Arrays.fill(replacement, (byte) 0);

    for (int field : new int[]{0, 2, 3}) {
      if (field == 2 && !nullableMapPresent) {
        Assert.assertNull(decoded.adoptedMaps[field]);
        Assert.assertNull(decoded.get(field));
        continue;
      }
      Assert.assertNotNull(decoded.adoptedMaps[field]);
      Assert.assertSame(decoded.get(field), decoded.adoptedMaps[field]);
      Assert.assertNull(decoded.putValues[field]);
      Assert.assertEquals(decoded.get(field), field == 3 ? decodedRecordMap(map) : map);
    }
    Assert.assertEquals(decoded.get(1), 42);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldUsePutWhenReusingARecord() throws IOException {
    MapHandoffRecord reuse = new MapHandoffRecord();
    Map<Utf8, Utf8> map = Collections.singletonMap(new Utf8("key"), new Utf8("value"));
    MapHandoffRecord decoded =
        mapHandoffRecordDeserializer().deserialize(reuse, byteArrayDecoder(mapHandoffRecordBytes(map, true)));

    Assert.assertSame(decoded, reuse);
    assertMapsStoredThroughPut(decoded, map);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldReplaceMapsWhenReusingAPopulatedGeneratedRecord() throws IOException {
    FastDeserializer<TestDecodedStringMaps> deserializer = decodedStringMapDeserializer();
    Map<String, String> original = Collections.singletonMap("old", "value");
    TestDecodedStringMaps reuse =
        deserializer.deserialize(specificDataAsDecoder(new TestDecodedStringMaps(original, original)));
    TestDecodedStringMaps replacement = new TestDecodedStringMaps(Collections.singletonMap("new", "value"), null);

    TestDecodedStringMaps decoded = deserializer.deserialize(reuse, specificDataAsDecoder(replacement));

    Assert.assertSame(decoded, reuse);
    Assert.assertEquals(getField(decoded, "directMap"), Collections.singletonMap(new Utf8("new"), new Utf8("value")));
    Assert.assertNull(getField(decoded, "nullableMap"));
  }

  @Test(groups = {"deserializationTest"})
  public void shouldNotAdoptMapsExposedByFreshRecords() throws IOException {
    Map<Utf8, Utf8> map = Collections.singletonMap(new Utf8("key"), new Utf8("value"));
    Schema schema = SharedMapHandoffRecord.SCHEMA$;
    try {
      FastDeserializer<SharedMapHandoffRecord> deserializer = mapDeserializer(schema, schema);
      SharedMapHandoffRecord decoded = deserializer.deserialize(byteArrayDecoder(mapHandoffRecordBytes(map, true)));

      Assert.assertNull(decoded.adoptedMaps[0]);
      Assert.assertNotSame(decoded.get(0), SharedMapHandoffRecord.SHARED_MAP);
      Assert.assertEquals(SharedMapHandoffRecord.SHARED_MAP, map);
      SharedMapHandoffRecord.SHARED_MAP.get(new Utf8("key")).getBytes()[0] = 'X';
      SharedMapHandoffRecord.SHARED_MAP.clear();
      Assert.assertEquals(decoded.get(0), map);
      Assert.assertNotNull(decoded.adoptedMaps[2]);
      Assert.assertNotNull(decoded.adoptedMaps[3]);
    } finally {
      SharedMapHandoffRecord.SHARED_MAP.clear();
    }
  }

  @Test(groups = {"deserializationTest"})
  public void shouldUsePutForNonBinaryDecoders() throws IOException {
    Decoder decoder = AvroCompatibilityHelper.newCompatibleJsonDecoder(MapHandoffRecord.SCHEMA$,
        "{\"directMap\":{\"key\":\"value\"},\"filler\":42,"
            + "\"nullableMap\":{\"map\":{\"key\":\"value\"}},\"recordMap\":{\"key\":{\"value\":42}}}");
    Map<Utf8, Utf8> map = Collections.singletonMap(new Utf8("key"), new Utf8("value"));

    MapHandoffRecord decoded = mapHandoffRecordDeserializer().deserialize(decoder);

    assertMapsStoredThroughPut(decoded, map);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldNotRetainStorageExposedToBufferedStreams() throws IOException {
    char[] text = new char[64 * 1024];
    Arrays.fill(text, 'a');
    Map<Utf8, Utf8> map = Collections.singletonMap(new Utf8("key"), new Utf8(new String(text)));
    TestDecodedStringMaps input = new TestDecodedStringMaps();
    input.put(0, map);
    byte[] payload = AvroCodecUtil.serializeBinary(input);
    List<byte[]> destinations = new ArrayList<>();
    ByteArrayInputStream stream = new ByteArrayInputStream(payload) {
      @Override
      public synchronized int read(byte[] target, int offset, int length) {
        int read = super.read(target, offset, length);
        if (read > 0) {
          destinations.add(target);
        }
        return read;
      }
    };
    BinaryDecoder array = byteArrayDecoder(new byte[0]);
    Assert.assertTrue(DecodedMapHandoff.isByteArrayDecoder(array));
    BinaryDecoder decoder = AvroCompatibilityHelper.newBinaryDecoder(stream, true, array);
    Assert.assertSame(decoder, array);
    Assert.assertEquals(decoder.getClass(), BinaryDecoder.class);
    Assert.assertFalse(DecodedMapHandoff.isByteArrayDecoder(decoder));

    TestDecodedStringMaps decoded = decodedStringMapDeserializer().deserialize(decoder);

    Assert.assertTrue(destinations.stream().anyMatch(target -> target.length >= text.length));
    for (byte[] target : destinations) {
      Arrays.fill(target, (byte) 'X');
    }
    Assert.assertEquals(getField(decoded, "directMap"), map);
    Assert.assertSame(AvroCompatibilityHelper.newBinaryDecoder(payload, 0, payload.length, decoder), decoder);
    Assert.assertTrue(DecodedMapHandoff.isByteArrayDecoder(decoder));
  }

  @Test(groups = {"deserializationTest"})
  public void shouldUsePutForReaderOnlyMapDefaults() throws IOException {
    Schema reader = MapIsNormalized1.SCHEMA$;
    Schema writer = Schema.createRecord(reader.getName(), null, reader.getNamespace(), false);
    writer.setFields(Collections.emptyList());
    FastDeserializer<MapIsNormalized1> deserializer = mapDeserializer(writer, reader);
    MapIsNormalized1 decoded = deserializer.deserialize(AvroCompatibilityHelper.newBinaryDecoder(new byte[0]));
    for (Schema.Field field : reader.getFields()) {
      Assert.assertEquals(getField(decoded, field.name()), Collections.emptyMap());
    }
  }

  @Test(groups = {"deserializationTest"})
  public void shouldUsePutForMapDefaultWhileAdoptingWriterMap() throws IOException {
    Schema writer = AvroCompatibilityHelper.newSchema(MapHandoffRecord.SCHEMA$).removeField("directMap").build();
    Schema.Field directMap = AvroCompatibilityHelper.newField(MapHandoffRecord.SCHEMA$.getField("directMap"))
        .setDefault(Collections.singletonMap("source", "default")).build();
    Schema reader = AvroCompatibilityHelper.newSchema(writer).addField(0, directMap).build();
    Map<Utf8, Utf8> supplied = Collections.singletonMap(new Utf8("source"), new Utf8("writer"));
    GenericData.Record input = new GenericData.Record(writer);
    input.put("filler", 42);
    input.put("nullableMap", supplied);
    input.put("recordMap", Collections.emptyMap());

    FastDeserializer<MapHandoffRecord> deserializer = mapDeserializer(writer, reader);
    MapHandoffRecord decoded = deserializer.deserialize(genericDataAsDecoder(input, writer));

    Assert.assertNull(decoded.adoptedMaps[0]);
    Assert.assertEquals(decoded.putValues[0], Collections.singletonMap(new Utf8("source"), new Utf8("default")));
    Assert.assertSame(decoded.get(0), decoded.putValues[0]);
    Assert.assertNull(decoded.putValues[2]);
    Assert.assertEquals(decoded.adoptedMaps[2], supplied);
    Assert.assertSame(decoded.get(2), decoded.adoptedMaps[2]);
  }

  private static void assertMapsStoredThroughPut(MapHandoffRecord record, Map<Utf8, Utf8> expected) {
    for (int field : new int[]{0, 2, 3}) {
      Assert.assertNull(record.adoptedMaps[field]);
      Assert.assertNotNull(record.putValues[field]);
      Assert.assertEquals(record.get(field), field == 3 ? decodedRecordMap(expected) : expected);
    }
    Assert.assertEquals(record.get(1), 42);
  }

  @DataProvider
  public Object[][] duplicateMapKeys() {
    return new Object[][]{{false}, {true}};
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "duplicateMapKeys")
  public void shouldKeepMapValidationStateAcrossBlocksAndFields(boolean duplicateKey) throws IOException {
    String secondKey = duplicateKey ? "key" : "other";
    Utf8[] values = {new Utf8(new byte[]{(byte) 0xff}), new Utf8("value")};
    Map<Utf8, Utf8> valid = Collections.singletonMap(new Utf8("key"), new Utf8("value"));
    MapHandoffRecord decoded = decodeMapBlocks(valid, encoder -> {
      for (int i = 0; i < values.length; i++) {
        encoder.setItemCount(1);
        encoder.startItem();
        encoder.writeString(new Utf8(i == 0 ? "key" : secondKey));
        encoder.writeString(values[i]);
      }
    });

    Assert.assertNull(decoded.adoptedMaps[0]);
    Assert.assertNotNull(decoded.putValues[0]);
    Assert.assertEquals(((Map<?, ?>) decoded.get(0)).size(), duplicateKey ? 1 : 2);
    Assert.assertEquals(((Map<?, ?>) decoded.get(0)).get(new Utf8(secondKey)), new Utf8("value"));
    Assert.assertEquals(decoded.get(1), 42);
    Assert.assertNotNull(decoded.adoptedMaps[2]);
    Assert.assertSame(decoded.get(2), decoded.adoptedMaps[2]);
    Assert.assertEquals(decoded.get(2), valid);
    Assert.assertNotNull(decoded.adoptedMaps[3]);
    Assert.assertSame(decoded.get(3), decoded.adoptedMaps[3]);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldUsePutWhenDuplicateKeysOverstateCapacityHint() throws IOException {
    MapHandoffRecord decoded = decodeMapBlocks(null, encoder -> {
      encoder.setItemCount(1024);
      for (int i = 0; i < 1024; i++) {
        encoder.startItem();
        encoder.writeString(new Utf8("key"));
        encoder.writeString(new Utf8("value" + i));
      }
    });

    Assert.assertNull(decoded.adoptedMaps[0]);
    Assert.assertNotNull(decoded.putValues[0]);
    Assert.assertEquals(decoded.get(0), Collections.singletonMap(new Utf8("key"), new Utf8("value1023")));
    Assert.assertEquals(decoded.get(1), 42);
    Assert.assertNotNull(decoded.adoptedMaps[3]);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldNormalizeMalformedUtf8BeforeStoringDecodedMap() throws IOException {
    Map<Utf8, Utf8> malformed = new HashMap<>();
    malformed.put(new Utf8(new byte[]{(byte) 0xff}), new Utf8("first"));
    malformed.put(new Utf8(new byte[]{(byte) 0xfe}), new Utf8("second"));
    malformed.put(new Utf8("badValue"), new Utf8(new byte[]{(byte) 0xed, (byte) 0xa0, (byte) 0x80}));
    DatumReaderCustomization legacy = new DatumReaderCustomization.Builder()
        .setNewMapOverrideFunc(DatumReaderCustomization.DEFAULT_DATUM_READER_CUSTOMIZATION.getNewMapOverrideFunc())
        .build();
    FastDeserializer<TestDecodedStringMaps> deserializer = decodedStringMapDeserializer();
    byte[] payload = encode(encoder -> {
      writeUtf8Map(encoder, malformed);
      writeNullableUtf8Map(encoder, malformed);
    });
    TestDecodedStringMaps decoded = deserializer.deserialize(byteArrayDecoder(payload));
    TestDecodedStringMaps expected = deserializer.deserialize(null, byteArrayDecoder(payload), legacy);

    Assert.assertEquals(((Map<?, ?>) getField(decoded, "directMap")).size(), 2);
    Assert.assertEquals(getField(decoded, "directMap"), getField(expected, "directMap"));
    Assert.assertEquals(getField(decoded, "nullableMap"), getField(expected, "nullableMap"));
  }

  @Test(groups = {"deserializationTest"})
  public void shouldNotAdoptMapsOwnedByCustomFactory() throws IOException {
    Utf8 key = new Utf8("key");
    Utf8 value = new Utf8("value");
    Map<Utf8, Utf8> entry = Collections.singletonMap(key, value);
    Map<Utf8, Utf8> factoryMap = new HashMap<>();
    DatumReaderCustomization customization = new DatumReaderCustomization.Builder()
        .setNewMapOverrideFunc((old, size) -> factoryMap)
        .build();

    TestDecodedStringMaps input = new TestDecodedStringMaps();
    input.put(0, entry);
    TestDecodedStringMaps decoded =
        decodedStringMapDeserializer().deserialize(null, specificDataAsDecoder(input), customization);

    factoryMap.get(key).getBytes()[0] = 'X';
    factoryMap.clear();
    Assert.assertEquals(getField(decoded, "directMap"), entry);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldNotOfferMapHandoffForSubclasses() {
    DecodedStringMapsSubclass record = new DecodedStringMapsSubclass();
    Map<Utf8, Utf8> map = new HashMap<>();
    map.put(new Utf8("key"), new Utf8("value"));

    Assert.assertFalse(DecodedMapHandoff.isSupported(record.getClass()));
    Assert.assertFalse(record.avroutil$adoptDecodedUtf8Map(0, map));
    Assert.assertNull(getField(record, "directMap"));
  }

  public static class DecodedStringMapsSubclass extends TestDecodedStringMaps {
  }

  @Test(groups = {"deserializationTest"})
  public void shouldKeepPublicPutCopyingAndAcceptAnOwnedMapViaHandoff() {
    TestDecodedStringMaps record = new TestDecodedStringMaps();
    int field = record.getSchema().getField("directMap").pos();
    Utf8 value = new Utf8("value");
    Map<Utf8, Utf8> map = new HashMap<>();
    map.put(new Utf8("key"), value);

    record.put(field, map);
    Assert.assertNotSame(getField(record, "directMap"), map);
    Assert.assertNotSame(((Map<?, ?>) getField(record, "directMap")).get(new Utf8("key")), value);

    Assert.assertTrue(DecodedMapHandoff.tryAdoptValidated(record, field, map));
    Assert.assertSame(getField(record, "directMap"), map);
  }

  @DataProvider
  public Object[][] utf8NormalizationBoundaries() {
    return new Object[][]{
        {new byte[]{(byte) 0xe0, (byte) 0x9f, (byte) 0xbf}, false},
        {new byte[]{(byte) 0xe0, (byte) 0xa0, (byte) 0x80}, true},
        {new byte[]{(byte) 0xed, (byte) 0x9f, (byte) 0xbf}, true},
        {new byte[]{(byte) 0xed, (byte) 0xa0, (byte) 0x80}, false},
        {new byte[]{(byte) 0xe2, (byte) 0x82, (byte) 0xc0}, false},
        {new byte[]{(byte) 0xf0, (byte) 0x8f, (byte) 0xbf, (byte) 0xbf}, false},
        {new byte[]{(byte) 0xf0, (byte) 0x90, (byte) 0x80, (byte) 0x80}, true},
        {new byte[]{(byte) 0xf0, (byte) 0x90, 0x7f, (byte) 0x80}, false},
        {new byte[]{(byte) 0xf0, (byte) 0x90, (byte) 0x80, (byte) 0xc0}, false},
        {new byte[]{(byte) 0xf1, (byte) 0x80, (byte) 0x80, (byte) 0x80}, true},
        {new byte[]{(byte) 0xf4, (byte) 0x8f, (byte) 0xbf, (byte) 0xbf}, true},
        {new byte[]{(byte) 0xf4, (byte) 0x90, (byte) 0x80, (byte) 0x80}, false},
        {new byte[]{(byte) 0xf5, (byte) 0x80, (byte) 0x80, (byte) 0x80}, false}
    };
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "utf8NormalizationBoundaries")
  public void shouldRecognizeCanonicalUtf8KeysAndValues(byte[] bytes, boolean normalized) {
    Assert.assertEquals(DecodedMapHandoff.isNormalizedEntry(new Utf8(bytes), new Utf8("value")), normalized);
    Assert.assertEquals(DecodedMapHandoff.isNormalizedEntry(new Utf8("key"), new Utf8(bytes)), normalized);
  }

  @Test(groups = {"deserializationTest"})
  public void shouldMatchPutNormalizationForUtf8ByteSequences() {
    for (int first = 0; first < 256; first++) {
      assertUtf8NormalizationMatchesPut(new Utf8(new byte[]{(byte) first}));
      for (int second = 0; second < 256; second++) {
        assertUtf8NormalizationMatchesPut(new Utf8(new byte[]{(byte) first, (byte) second}));
      }
    }
    byte[] boundaries = {0, 0x41, 0x7f, (byte) 0x80, (byte) 0x8f, (byte) 0x90, (byte) 0x9f,
        (byte) 0xa0, (byte) 0xbf, (byte) 0xc0, (byte) 0xc1, (byte) 0xc2, (byte) 0xdf, (byte) 0xe0,
        (byte) 0xed, (byte) 0xef, (byte) 0xf0, (byte) 0xf4, (byte) 0xf5, (byte) 0xff};
    Random random = new Random(0x5eed);
    for (int sample = 0; sample < 10000; sample++) {
      byte[] bytes = new byte[sample % 18];
      for (int i = 0; i < bytes.length; i++) {
        bytes[i] = boundaries[random.nextInt(boundaries.length)];
      }
      assertUtf8NormalizationMatchesPut(new Utf8(bytes));
    }
    Utf8 padded = new Utf8(new byte[]{0x41, (byte) 0xff});
    padded.setByteLength(1);
    assertUtf8NormalizationMatchesPut(padded);
    Utf8 truncated = new Utf8(new byte[]{(byte) 0xf0, (byte) 0x90, (byte) 0x80, (byte) 0x80});
    truncated.setByteLength(3);
    assertUtf8NormalizationMatchesPut(truncated);
  }

  private static void assertUtf8NormalizationMatchesPut(Utf8 value) {
    boolean expected = value.equals(StringConverterUtil.getUtf8(value));
    if (DecodedMapHandoff.isNormalizedEntry(new Utf8("key"), value) != expected
        || DecodedMapHandoff.isNormalizedEntry(value, new Utf8("value")) != expected) {
      Assert.fail("Unexpected UTF-8 normalization for " + Arrays.toString(value.getBytes())
          + " with byte length " + value.getByteLength());
    }
  }

  @Test(groups = {"deserializationTest"})
  public void shouldAdoptOwnedRecordMapWithoutCopying() {
    TestDecodedRecordMap record = new TestDecodedRecordMap();
    DecodedMapValue value = new DecodedMapValue();
    Map<CharSequence, DecodedMapValue> map = new HashMap<>();
    map.put(new Utf8("key"), value);

    Assert.assertTrue(DecodedMapHandoff.tryAdoptValidated(record, 0, map));
    Assert.assertSame(getField(record, "recordMap"), map);
  }

  @DataProvider
  public Object[][] mapValuesRequiringNormalization() {
    return new Object[][]{{"value"}, {Collections.singletonList(new Utf8("value"))},
        {Collections.singletonMap("key", new Utf8("value"))}};
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "mapValuesRequiringNormalization")
  public void shouldRequireNormalizationForNonCanonicalMapValues(Object value) {
    Assert.assertFalse(DecodedMapHandoff.isNormalizedEntry(new Utf8("key"), value));
  }

  private URLClassLoader generatedClassLoaderWithoutHandoff(File output) throws IOException {
    return new URLClassLoader(new URL[]{output.toURI().toURL()}, getClass().getClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (DecodedMapHandoff.class.getName().equals(name)) {
          throw new ClassNotFoundException(name);
        }
        return super.loadClass(name, resolve);
      }
    };
  }

  private FastDeserializer<TestDecodedStringMaps> decodedStringMapDeserializer() {
    return mapDeserializer(TestDecodedStringMaps.SCHEMA$, TestDecodedStringMaps.SCHEMA$);
  }

  private FastDeserializer<MapHandoffRecord> mapHandoffRecordDeserializer() {
    return new FastSpecificDeserializerGenerator<MapHandoffRecord>(MapHandoffRecord.SCHEMA$, MapHandoffRecord.SCHEMA$,
        tempDir, classLoader, null, null).generateDeserializer();
  }

  private <T> FastDeserializer<T> mapDeserializer(Schema writer, Schema reader) {
    return new FastSpecificDeserializerGenerator<T>(writer, reader, mapTestDir, mapTestLoader, null, null)
        .generateDeserializer();
  }

  private static Map<Utf8, DecodedMapValue> decodedRecordMap(Map<Utf8, Utf8> strings) {
    Map<Utf8, DecodedMapValue> records = new HashMap<>();
    for (Utf8 key : strings.keySet()) {
      DecodedMapValue value = new DecodedMapValue();
      value.put(0, 42L);
      records.put(key, value);
    }
    return records;
  }

  private static byte[] mapHandoffRecordBytes(Map<Utf8, Utf8> map, boolean nullableMapPresent)
      throws IOException {
    MapHandoffRecord input = new MapHandoffRecord();
    input.put(0, map);
    input.put(1, 42);
    input.put(2, nullableMapPresent ? map : null);
    input.put(3, decodedRecordMap(map));
    return AvroCodecUtil.serializeBinary(input);
  }

  private static BinaryDecoder byteArrayDecoder(byte[] payload) {
    return AvroCompatibilityHelper.newBinaryDecoder(payload, 0, payload.length, null);
  }

  private MapHandoffRecord decodeMapBlocks(Map<Utf8, Utf8> nullableMap, EncoderAction blocks) throws IOException {
    byte[] payload = encode(encoder -> {
      encoder.writeMapStart();
      blocks.write(encoder);
      encoder.writeMapEnd();
      encoder.writeInt(42);
      writeNullableUtf8Map(encoder, nullableMap);
      writeUtf8Map(encoder, Collections.emptyMap());
    });
    return mapHandoffRecordDeserializer().deserialize(byteArrayDecoder(payload));
  }

  private interface EncoderAction {
    void write(BinaryEncoder encoder) throws IOException;
  }

  private static byte[] encode(EncoderAction action) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    BinaryEncoder encoder = AvroCompatibilityHelper.newBinaryEncoder(bytes, true, null);
    action.write(encoder);
    encoder.flush();
    return bytes.toByteArray();
  }

  private static void writeNullableUtf8Map(BinaryEncoder encoder, Map<Utf8, Utf8> map) throws IOException {
    encoder.writeIndex(map == null ? 1 : 0);
    if (map == null) {
      encoder.writeNull();
    } else {
      writeUtf8Map(encoder, map);
    }
  }

  private static void writeUtf8Map(BinaryEncoder encoder, Map<Utf8, Utf8> entries) throws IOException {
    encoder.writeMapStart();
    encoder.setItemCount(entries.size());
    for (Map.Entry<Utf8, Utf8> entry : entries.entrySet()) {
      encoder.startItem();
      encoder.writeString(entry.getKey());
      encoder.writeString(entry.getValue());
    }
    encoder.writeMapEnd();
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadPrimitives(Boolean whetherUseFastDeserializer) {
    TestRecord record = emptyTestRecord();
    setField(record, "testInt", 1);
    setField(record, "testIntUnion", 1);
    setField(record, "testString", "aaa");
    setField(record, "testStringUnion", "aaa");
    setField(record, "testLong", 1l);
    setField(record, "testLongUnion", 1l);
    setField(record, "testDouble", 1.0);
    setField(record, "testDoubleUnion", 1.0);
    setField(record, "testFloat", 1.0f);
    setField(record, "testFloatUnion", 1.0f);
    setField(record, "testBoolean", true);
    setField(record, "testBooleanUnion", true);
    setField(record, "testBytes", ByteBuffer.wrap(new byte[]{0x01, 0x02}));
    setField(record, "testBytesUnion", ByteBuffer.wrap(new byte[]{0x01, 0x02}));

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(1, getField(record, "testInt"));
    Assert.assertEquals(1, getField(record, "testIntUnion"));
    Assert.assertEquals(new Utf8("aaa"), getField(record, "testString"));
    Assert.assertEquals(new Utf8("aaa"), getField(record, "testStringUnion"));
    Assert.assertEquals(1L, getField(record, "testLong"));
    Assert.assertEquals(1L, getField(record, "testLongUnion"));
    Assert.assertEquals(1.0, (Double) getField(record, "testDouble"), 0);
    Assert.assertEquals(1.0, getField(record, "testDoubleUnion"));
    Assert.assertEquals(1.0f, (Float) getField(record, "testFloat"), 0);
    Assert.assertEquals(1.0f, getField(record, "testFloatUnion"));
    Assert.assertEquals(true, getField(record, "testBoolean"));
    Assert.assertEquals(true, getField(record, "testBooleanUnion"));
    Assert.assertEquals(ByteBuffer.wrap(new byte[]{0x01, 0x02}), getField(record, "testBytes"));
    Assert.assertEquals(ByteBuffer.wrap(new byte[]{0x01, 0x02}), getField(record, "testBytesUnion"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadFixed(Boolean whetherUseFastDeserializer) {
    // given
    TestRecord record = emptyTestRecord();

    TestFixed testFixed1 = new TestFixed();
    testFixed1.bytes(new byte[]{0x01});
    setField(record, "testFixed", testFixed1);
    TestFixed testFixed2 = new TestFixed();
    testFixed2.bytes(new byte[]{0x02});
    setField(record, "testFixedUnion", testFixed2);
    TestFixed testFixed3 = new TestFixed();
    testFixed3.bytes(new byte[]{0x03});
    TestFixed testFixed4 = new TestFixed();
    testFixed4.bytes(new byte[]{0x04});
    setField(record, "testFixedArray", Arrays.asList(testFixed3));
    setField(record, "testFixedUnionArray", Arrays.asList(testFixed4));

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(new byte[]{0x01}, ((TestFixed) getField(record, "testFixed")).bytes());
    Assert.assertEquals(new byte[]{0x02}, ((TestFixed) getField(record, "testFixedUnion")).bytes());
    Assert.assertEquals(new byte[]{0x03}, ((List<TestFixed>) getField(record, "testFixedArray")).get(0).bytes());
    Assert.assertEquals(new byte[]{0x04}, ((List<TestFixed>) getField(record, "testFixedUnionArray")).get(0).bytes());
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadEnum(Boolean whetherUseFastDeserializer) {
    // given
    TestRecord record = emptyTestRecord();

    setField(record, "testEnum", TestEnum.A);
    setField(record, "testEnumUnion", TestEnum.A);
    setField(record, "testEnumArray", Arrays.asList(TestEnum.A));
    setField(record, "testEnumUnionArray", Arrays.asList(TestEnum.A));

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(TestEnum.A, getField(record, "testEnum"));
    Assert.assertEquals(TestEnum.A, getField(record, "testEnumUnion"));
    Assert.assertEquals(TestEnum.A, ((List<TestEnum>) getField(record, "testEnumArray")).get(0));
    Assert.assertEquals(TestEnum.A, ((List<TestEnum>) getField(record, "testEnumUnionArray")).get(0));
  }

  public GenericData.Fixed newFixed(Schema fixedSchema, byte[] bytes) {
    GenericData.Fixed fixed = new GenericData.Fixed(fixedSchema);
    fixed.bytes(bytes);
    return fixed;
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadPermutatedEnum(Boolean whetherUseFastDeserializer) throws IOException {
    // given
    Schema oldRecordSchema = Schema.parse(this.getClass().getResourceAsStream("/schema/fastserdetestold.avsc"));
    GenericData.Fixed testFixed = newFixed(oldRecordSchema.getField("testFixed").schema(), new byte[]{0x01});
    GenericData.Record subRecord =
        new GenericData.Record(oldRecordSchema.getField("subRecordUnion").schema().getTypes().get(1));
    GenericData.Record oldRecord = new GenericData.Record(oldRecordSchema);
    oldRecord.put("testInt", 1);
    oldRecord.put("testLong", 1l);
    oldRecord.put("testDouble", 1.0);
    oldRecord.put("testFloat", 1.0f);
    oldRecord.put("testBoolean", true);
    oldRecord.put("testBytes", ByteBuffer.wrap(new byte[]{0x01, 0x02}));
    oldRecord.put("testString", "aaa");
    oldRecord.put("testFixed", testFixed);
    oldRecord.put("testFixedUnion", testFixed);
    oldRecord.put("testFixedArray", Arrays.asList(testFixed));
    oldRecord.put("testFixedUnionArray", Arrays.asList(testFixed));
    oldRecord.put("testEnum",
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "A")); //new GenericData.EnumSymbol("A"));
    oldRecord.put("testEnumUnion",
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "B")); //new GenericData.EnumSymbol("B"));
    oldRecord.put("testEnumArray", Arrays.asList(
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "C"))); //new GenericData.EnumSymbol("C")));
    oldRecord.put("testEnumUnionArray", Arrays.asList(
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "D"))); //new GenericData.EnumSymbol("D")));

    oldRecord.put("subRecordUnion", subRecord);
    oldRecord.put("subRecord", subRecord);

    oldRecord.put("recordsArray", Collections.emptyList());
    oldRecord.put("recordsArrayMap", Collections.emptyList());
    oldRecord.put("recordsMap", Collections.emptyMap());
    oldRecord.put("recordsMapArray", Collections.emptyMap());

    // when
    TestRecord record = null;
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    }

    // then
    Assert.assertEquals(TestEnum.A, getField(record, "testEnum"));
    Assert.assertEquals(TestEnum.B, getField(record, "testEnumUnion"));
    Assert.assertEquals(TestEnum.C, ((List<TestEnum>) getField(record, "testEnumArray")).get(0));
    Assert.assertEquals(TestEnum.D, ((List<TestEnum>) getField(record, "testEnumUnionArray")).get(0));
  }

  @Test(expectedExceptions = AvroTypeException.class, groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldDecodeRecordAndOnlyFailWhenReadingStrippedEnum(Boolean whetherUseFastDeserializer)
      throws IOException {
    // given
    Schema oldRecordSchema =
        Schema.parse(this.getClass().getResourceAsStream("/schema/fastserdetestoldextendedenum.avsc"));
    GenericData.Fixed testFixed = newFixed(oldRecordSchema.getField("testFixed").schema(), new byte[]{0x01});
    GenericData.Record subRecord =
        new GenericData.Record(oldRecordSchema.getField("subRecordUnion").schema().getTypes().get(1));
    GenericData.Record oldRecord = new GenericData.Record(oldRecordSchema);
    oldRecord.put("testInt", 1);
    oldRecord.put("testLong", 1l);
    oldRecord.put("testDouble", 1.0);
    oldRecord.put("testFloat", 1.0f);
    oldRecord.put("testBoolean", true);
    oldRecord.put("testBytes", ByteBuffer.wrap(new byte[]{0x01, 0x02}));
    oldRecord.put("testString", "aaa");
    oldRecord.put("testFixed", testFixed);
    oldRecord.put("testFixedUnion", testFixed);
    oldRecord.put("testFixedArray", Arrays.asList(testFixed));
    oldRecord.put("testFixedUnionArray", Arrays.asList(testFixed));
    oldRecord.put("testEnum",
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "F", false));//new GenericData.EnumSymbol("F"));
    oldRecord.put("testEnumArray", Arrays.asList(
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "F", false))); //new GenericData.EnumSymbol("F")));
    oldRecord.put("testEnumUnionArray", Collections.emptyList());

    oldRecord.put("subRecordUnion", subRecord);
    oldRecord.put("subRecord", subRecord);

    oldRecord.put("recordsArray", Collections.emptyList());
    oldRecord.put("recordsArrayMap", Collections.emptyList());
    oldRecord.put("recordsMap", Collections.emptyMap());
    oldRecord.put("recordsMapArray", Collections.emptyMap());

    // when
    if (whetherUseFastDeserializer) {
      decodeRecordFast(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    } else {
      decodeRecordSlow(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    }
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadSubRecordField(Boolean whetherUseFastDeserializer) {
    // given
    TestRecord record = emptyTestRecord();
    SubRecord subRecord = new SubRecord();
    setField(subRecord, "subField", "abc");

    setField(record, "subRecordUnion", subRecord);
    setField(record, "subRecord", subRecord);

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(new Utf8("abc"), getField((SubRecord) getField(record, "subRecordUnion"), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField((SubRecord) getField(record, "subRecord"), "subField"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadSubRecordCollectionsField(Boolean whetherUseFastDeserializer) {

    // given
    TestRecord record = emptyTestRecord();
    SubRecord subRecord = new SubRecord();
    setField(subRecord, "subField", "abc");

    List<SubRecord> recordsArray = new ArrayList<>();
    recordsArray.add(subRecord);
    setField(record, "recordsArray", recordsArray);
    setField(record, "recordsArrayUnion", recordsArray);
    Map<CharSequence, SubRecord> recordsMap = new HashMap<>();
    recordsMap.put("1", subRecord);
    setField(record, "recordsMap", recordsMap);
    setField(record, "recordsMapUnion", recordsMap);

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(new Utf8("abc"), getField(((List<SubRecord>) getField(record, "recordsArray")).get(0), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField(((List<SubRecord>) getField(record, "recordsArrayUnion")).get(0), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField(((Map<CharSequence, SubRecord>) getField(record, "recordsMap")).get(new Utf8("1")), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField(((Map<CharSequence, SubRecord>) getField(record, "recordsMapUnion")).get(new Utf8("1")), "subField"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadSubRecordComplexCollectionsField(Boolean whetherUseFastDeserializer) {
    // given
    TestRecord record = emptyTestRecord();
    SubRecord subRecord = new SubRecord();
    setField(subRecord, "subField", "abc");

    List<Map<CharSequence, SubRecord>> recordsArrayMap = new ArrayList<>();
    Map<CharSequence, SubRecord> recordMap = new HashMap<>();
    recordMap.put("1", subRecord);
    recordsArrayMap.add(recordMap);

    setField(record, "recordsArrayMap", recordsArrayMap);
    setField(record, "recordsArrayMapUnion", recordsArrayMap);

    Map<CharSequence, List<SubRecord>> recordsMapArray = new HashMap<>();
    List<SubRecord> recordList = new ArrayList<>();
    recordList.add(subRecord);
    recordsMapArray.put("1", recordList);

    setField(record, "recordsMapArray", recordsMapArray);
    setField(record, "recordsMapArrayUnion", recordsMapArray);

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(new Utf8("abc"), getField(((List<Map<CharSequence, SubRecord>>) getField(record, "recordsArrayMap")).get(0).get(new Utf8("1")), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField(((Map<CharSequence, List<SubRecord>>) getField(record, "recordsMapArray")).get(new Utf8("1")).get(0), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField(((List<Map<CharSequence, SubRecord>>) getField(record, "recordsArrayMapUnion")).get(0).get(new Utf8("1")), "subField"));
    Assert.assertEquals(new Utf8("abc"), getField(((Map<CharSequence, List<SubRecord>>) getField(record, "recordsMapArrayUnion")).get(new Utf8("1")).get(0), "subField"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadAliasedField(Boolean whetherUseFastDeserializer) throws IOException {
    // given
    Schema oldRecordSchema = Schema.parse(this.getClass().getResourceAsStream("/schema/fastserdetestold.avsc"));
    GenericData.Record subRecord =
        new GenericData.Record(oldRecordSchema.getField("subRecordUnion").schema().getTypes().get(1));
    GenericData.EnumSymbol testEnum =
        AvroCompatibilityHelper.newEnumSymbol(SCHEMA_FOR_TEST_ENUM, "A");//new GenericData.EnumSymbol("A");
    GenericData.Fixed testFixed = newFixed(oldRecordSchema.getField("testFixed").schema(), new byte[]{0x01});
    GenericData.Record oldRecord = new GenericData.Record(oldRecordSchema);
    oldRecord.put("testInt", 1);
    oldRecord.put("testLong", 1l);
    oldRecord.put("testDouble", 1.0);
    oldRecord.put("testFloat", 1.0f);
    oldRecord.put("testBoolean", true);
    oldRecord.put("testBytes", ByteBuffer.wrap(new byte[]{0x01, 0x02}));
    oldRecord.put("testString", "aaa");
    oldRecord.put("testFixed", testFixed);
    oldRecord.put("testFixedUnion", testFixed);
    oldRecord.put("testFixedArray", Arrays.asList(testFixed));
    oldRecord.put("testFixedUnionArray", Arrays.asList(testFixed));
    oldRecord.put("testEnum", testEnum);
    oldRecord.put("testEnumUnion", testEnum);
    oldRecord.put("testEnumArray", Arrays.asList(testEnum));
    oldRecord.put("testEnumUnionArray", Arrays.asList(testEnum));

    oldRecord.put("subRecordUnion", subRecord);
    oldRecord.put("subRecord", subRecord);

    oldRecord.put("recordsArray", Collections.emptyList());
    oldRecord.put("recordsArrayMap", Collections.emptyList());
    oldRecord.put("recordsMap", Collections.emptyMap());
    oldRecord.put("recordsMapArray", Collections.emptyMap());

    oldRecord.put("testStringAlias", "abc");

    // when
    TestRecord record = null;

    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    }

    // then
    // alias is not well supported in avro-1.4
    if (!Utils.isAvro14()) {
      Assert.assertEquals(new Utf8("abc"), getField(record, "testStringUnion"));
    }
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldSkipRemovedField(Boolean whetherUseFastDeserializer) throws IOException {
    // given
    Schema oldRecordSchema = Schema.parse(this.getClass().getResourceAsStream("/schema/fastserdetestold.avsc"));

    GenericData.Record subRecord =
        new GenericData.Record(oldRecordSchema.getField("subRecordUnion").schema().getTypes().get(1));
    GenericData.EnumSymbol testEnum = AvroCompatibilityHelper.newEnumSymbol(
            oldRecordSchema.getField("testEnum").schema(),
            "A"
    ); //new GenericData.EnumSymbol("A");
    GenericData.Fixed testFixed = newFixed(oldRecordSchema.getField("testFixed").schema(), new byte[]{0x01});
    GenericData.Record oldRecord = new GenericData.Record(oldRecordSchema);
    oldRecord.put("testInt", 1);
    oldRecord.put("testLong", 1l);
    oldRecord.put("testDouble", 1.0);
    oldRecord.put("testFloat", 1.0f);
    oldRecord.put("testBoolean", true);
    oldRecord.put("testBytes", ByteBuffer.wrap(new byte[]{0x01, 0x02}));
    oldRecord.put("testString", "aaa");
    oldRecord.put("testStringAlias", "abc");
    oldRecord.put("removedField", "def");
    oldRecord.put("testFixed", testFixed);
    oldRecord.put("testEnum", testEnum);

    subRecord.put("subField", "abc");
    subRecord.put("removedField", "def");
    subRecord.put("anotherField", "ghi");

    oldRecord.put("subRecordUnion", subRecord);
    oldRecord.put("subRecord", subRecord);
    oldRecord.put("recordsArray", Arrays.asList(subRecord));
    Map<String, GenericData.Record> recordsMap = new HashMap<>();
    recordsMap.put("1", subRecord);
    oldRecord.put("recordsMap", recordsMap);

    oldRecord.put("testFixedArray", Collections.emptyList());
    oldRecord.put("testFixedUnionArray", Collections.emptyList());
    oldRecord.put("testEnumArray", Collections.emptyList());
    oldRecord.put("testEnumUnionArray", Collections.emptyList());
    oldRecord.put("recordsArrayMap", Collections.emptyList());
    oldRecord.put("recordsMapArray", Collections.emptyMap());

    // when
    TestRecord record = null;
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, oldRecordSchema, genericDataAsDecoder(oldRecord));
    }

    // then
    // alias is not well supported in avro-1.4
    if (!Utils.isAvro14()) {
      Assert.assertEquals(new Utf8("abc"), getField(record, "testStringUnion"));
    }
    Assert.assertEquals(TestEnum.A, getField(record, "testEnum"));
    Assert.assertEquals(new Utf8("ghi"), getField((SubRecord) getField(record, "subRecordUnion"), "anotherField"));
    Assert.assertEquals(new Utf8("ghi"), getField(((List<SubRecord>) getField(record, "recordsArray")).get(0), "anotherField"));
    Assert.assertEquals(new Utf8("ghi"), getField(((Map<CharSequence, SubRecord>) getField(record, "recordsMap")).get(new Utf8("1")), "anotherField"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadMultipleChoiceUnion(Boolean whetherUseFastDeserializer) {
    // given
    TestRecord record = emptyTestRecord();
    SubRecord subRecord = new SubRecord();
    setField(subRecord, "subField", "abc");
    setField(record, "union", subRecord);

    // when
    record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));

    // then
    Assert.assertEquals(new Utf8("abc"), getField((SubRecord) getField(record, "union"), "subField"));

    // given
    setField(record, "union", "abc");

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }

    // then
    Assert.assertEquals(new Utf8("abc"), getField(record, "union"));

    // given
    setField(record, "union", 1);

    // when
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    } else {
      record = decodeRecordSlow(TestRecord.SCHEMA$, TestRecord.SCHEMA$, specificDataAsDecoder(record));
    }
    // then
    Assert.assertEquals(1, getField(record, "union"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadArrayOfRecords(Boolean whetherUseFastDeserializer) {
    // given
    Schema arrayRecordSchema = Schema.createArray(TestRecord.SCHEMA$);

    TestRecord testRecord = emptyTestRecord();
    setField(testRecord, "testStringUnion", "abc");

    List<TestRecord> recordsArray = new ArrayList<>();
    recordsArray.add(testRecord);
    recordsArray.add(testRecord);

    // when
    List<TestRecord> array = null;
    if (whetherUseFastDeserializer) {
      array = decodeRecordFast(arrayRecordSchema, arrayRecordSchema,
          specificDataAsDecoder(recordsArray, arrayRecordSchema));
    } else {
      array = decodeRecordSlow(arrayRecordSchema, arrayRecordSchema,
          specificDataAsDecoder(recordsArray, arrayRecordSchema));
    }

    // then
    Assert.assertEquals(2, array.size());
    Assert.assertEquals(new Utf8("abc"), getField(array.get(0), "testStringUnion"));
    Assert.assertEquals(new Utf8("abc"), getField(array.get(1), "testStringUnion"));

    // given
    testRecord = emptyTestRecord();
    setField(testRecord, "testStringUnion", "abc");

    arrayRecordSchema = Schema.createArray(createUnionSchema(TestRecord.SCHEMA$));

    recordsArray = new ArrayList<>();
    recordsArray.add(testRecord);
    recordsArray.add(testRecord);

    // when
    if (whetherUseFastDeserializer) {
      array = decodeRecordFast(arrayRecordSchema, arrayRecordSchema,
          specificDataAsDecoder(recordsArray, arrayRecordSchema));
    } else {
      array = decodeRecordSlow(arrayRecordSchema, arrayRecordSchema,
          specificDataAsDecoder(recordsArray, arrayRecordSchema));
    }
    // then
    Assert.assertEquals(2, array.size());
    Assert.assertEquals(new Utf8("abc"), getField(array.get(0), "testStringUnion"));
    Assert.assertEquals(new Utf8("abc"), getField(array.get(1), "testStringUnion"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadMapOfRecords(Boolean whetherUseFastDeserializer) {
    // given
    Schema mapRecordSchema = Schema.createMap(TestRecord.SCHEMA$);

    TestRecord testRecord = emptyTestRecord();
    setField(testRecord, "testStringUnion", "abc");

    Map<String, TestRecord> recordsMap = new HashMap<>();
    recordsMap.put("1", testRecord);
    recordsMap.put("2", testRecord);

    // when
    Map<String, TestRecord> map = null;
    if (whetherUseFastDeserializer) {
      map = decodeRecordFast(mapRecordSchema, mapRecordSchema, specificDataAsDecoder(recordsMap, mapRecordSchema));
    } else {
      map = decodeRecordSlow(mapRecordSchema, mapRecordSchema, specificDataAsDecoder(recordsMap, mapRecordSchema));
    }

    // then
    Assert.assertEquals(2, map.size());
    Assert.assertEquals(new Utf8("abc"), getField(map.get(new Utf8("1")), "testStringUnion"));
    Assert.assertEquals(new Utf8("abc"), getField(map.get(new Utf8("2")), "testStringUnion"));

    // given
    mapRecordSchema = Schema.createMap(FastSerdeTestsSupport.createUnionSchema(TestRecord.SCHEMA$));

    testRecord = emptyTestRecord();
    setField(testRecord, "testStringUnion", "abc");

    recordsMap = new HashMap<>();
    recordsMap.put("1", testRecord);
    recordsMap.put("2", testRecord);

    // when
    if (whetherUseFastDeserializer) {
      map = decodeRecordFast(mapRecordSchema, mapRecordSchema, specificDataAsDecoder(recordsMap, mapRecordSchema));
    } else {
      map = decodeRecordSlow(mapRecordSchema, mapRecordSchema, specificDataAsDecoder(recordsMap, mapRecordSchema));
    }
    // then
    Assert.assertEquals(2, map.size());
    Assert.assertEquals(new Utf8("abc"), getField(map.get(new Utf8("1")), "testStringUnion"));
    Assert.assertEquals(new Utf8("abc"), getField(map.get(new Utf8("2")), "testStringUnion"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadWithTypesDeletedFromReaderSchema(Boolean whetherUseFastDeserializer) throws IOException {
    // given
    Schema removedTypesOldRecordSchema = Schema.parse(this.getClass().getResourceAsStream("/schema/removedTypesOldTest.avsc"));
    Schema removedFixedSchema = removedTypesOldRecordSchema.getField("removedFixed").schema();
    Schema removedEnumSchema = removedTypesOldRecordSchema.getField("removedEnum").schema();
    Schema removedSubRecordSchema = removedTypesOldRecordSchema.getField("removedSubRecord").schema();
    GenericData.Record removedOldRecord = new GenericData.Record(removedTypesOldRecordSchema);
    removedOldRecord.put("field", "abc");

    ByteBuffer removedBytes = ByteBuffer.wrap(new byte[]{0x01});
    Map<String, ByteBuffer> removedBytesMap = new HashMap<>();
    removedOldRecord.put("removedBytes", removedBytes);
    removedOldRecord.put("removedBytesUnion", removedBytes);
    removedOldRecord.put("removedBytesArray", Arrays.asList(removedBytes));
    removedOldRecord.put("removedBytesMap", removedBytesMap);
    removedOldRecord.put("removedBytesUnionArray", Arrays.asList(removedBytes));
    removedOldRecord.put("removedBytesUnionMap", removedBytesMap);

    GenericData.Fixed removedFixed = newFixed(removedFixedSchema, new byte[]{0x01});
    Map<String, GenericData.Fixed> removedFixedMap = new HashMap<>();
    removedFixedMap.put("key", removedFixed);
    removedOldRecord.put("removedFixed", removedFixed);
    removedOldRecord.put("removedFixedUnion", removedFixed);
    removedOldRecord.put("removedFixedArray", Arrays.asList(removedFixed));
    removedOldRecord.put("removedFixedUnionArray", Arrays.asList(removedFixed));
    removedOldRecord.put("removedFixedMap", removedFixedMap);
    removedOldRecord.put("removedFixedUnionMap", removedFixedMap);

    GenericData.EnumSymbol removedEnum = AvroCompatibilityHelper.newEnumSymbol(removedEnumSchema, "A");
    Map<String, GenericData.EnumSymbol> removedEnumMap = new HashMap<>();
    removedEnumMap.put("key", removedEnum);
    removedOldRecord.put("removedEnum", removedEnum);
    removedOldRecord.put("removedEnumUnion", removedEnum);
    removedOldRecord.put("removedEnumArray", Arrays.asList(removedEnum));
    removedOldRecord.put("removedEnumUnionArray", Arrays.asList(removedEnum));
    removedOldRecord.put("removedEnumMap", removedEnumMap);
    removedOldRecord.put("removedEnumUnionMap", removedEnumMap);

    GenericData.Record removedSubRecord = new GenericData.Record(removedSubRecordSchema);
    Map<String, GenericData.Record> removedSubRecordMap = new HashMap<>();
    removedSubRecordMap.put("key", removedSubRecord);
    removedSubRecord.put("subField", "abc");
    removedOldRecord.put("removedSubRecord", removedSubRecord);
    removedOldRecord.put("removedSubRecordUnion", removedSubRecord);
    removedOldRecord.put("removedSubRecordArray", Arrays.asList(removedSubRecord));
    removedOldRecord.put("removedSubRecordUnionArray", Arrays.asList(removedSubRecord));
    removedOldRecord.put("removedSubRecordMap", removedSubRecordMap);
    removedOldRecord.put("removedSubRecordUnionMap", removedSubRecordMap);

    // when
    RemovedTypesTestRecord record = null;
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(RemovedTypesTestRecord.SCHEMA$, removedTypesOldRecordSchema, genericDataAsDecoder(removedOldRecord));
    } else {
      record = decodeRecordSlow(RemovedTypesTestRecord.SCHEMA$, removedTypesOldRecordSchema, genericDataAsDecoder(removedOldRecord));
    }

    // then
    Assert.assertEquals(new Utf8("abc"), getField(record, "field"));
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void testDeserializerWithDifferentNamespace(Boolean whetherUseFastDeserializer) throws IOException {
    Schema writerSchema = Schema.parse(this.getClass().getResourceAsStream(
        "/schema/removedTypesTestWithADifferentNamespace.avsc"));

    Assert.assertNotEquals(writerSchema.getNamespace(), RemovedTypesTestRecord.SCHEMA$.getNamespace(),
        "Namespace should be different between writer schema and reader schema");
    GenericRecord object = new GenericData.Record(writerSchema);
    object.put("field", "abc");

    RemovedTypesTestRecord record = null;
    if (whetherUseFastDeserializer) {
      record = decodeRecordFast(RemovedTypesTestRecord.SCHEMA$, writerSchema, genericDataAsDecoder(object));
    } else {
      record = decodeRecordSlow(RemovedTypesTestRecord.SCHEMA$, writerSchema, genericDataAsDecoder(object));
    }
    Assert.assertEquals(getField(record, "field").toString(), "abc");
  }


  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadSplitRecords(Boolean whetherUseFastDeserializer) {
    // alias is not well supported in avro-1.4
    if (!Utils.isAvro14()) {
      // given
      Schema writerSchema = SplitRecordTest1.SCHEMA$;
      Schema readerSchema = SplitRecordTest2.SCHEMA$;

      SplitRecordTest1 splitRecordTest1 = new SplitRecordTest1();

      FullRecord fullRecord1 = new FullRecord();
      setField(fullRecord1, "field1", "test1");
      setField(fullRecord1, "field2", 1);

      FullRecord fullRecord2 = new FullRecord();
      setField(fullRecord2, "field1", "test2");
      setField(fullRecord2, "field2", 2);

      FullRecord fullRecord3 = new FullRecord();
      setField(fullRecord3, "field1", "test3");
      setField(fullRecord3, "field2", 3);

      setField(splitRecordTest1, "record1", fullRecord1);
      setField(splitRecordTest1, "record2", fullRecord2);
      setField(splitRecordTest1, "record3", Collections.singletonList(fullRecord3));

      // when
      SplitRecordTest2 splitRecordTest2;

      if (whetherUseFastDeserializer) {
        splitRecordTest2 = decodeRecordFast(readerSchema, writerSchema, specificDataAsDecoder(splitRecordTest1));
      } else {
        splitRecordTest2 = decodeRecordSlow(readerSchema, writerSchema, specificDataAsDecoder(splitRecordTest1));
      }

      // then
      Assert.assertEquals(getField((StringRecord) getField(splitRecordTest2, "record1"), "field1"), new Utf8("test1"));
      Assert.assertEquals(getField((IntRecord) getField(splitRecordTest2, "record2"), "field2"), 2);
      Assert.assertEquals(getField(((List<FullRecord>) getField(splitRecordTest2, "record3")).get(0), "field1"), new Utf8("test3"));
      Assert.assertEquals(getField(((List<FullRecord>) getField(splitRecordTest2, "record3")).get(0), "field2"), 3);
    }
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadMergedRecords(Boolean whetherUseFastDeserializer) {
    // alias is not well supported in avro-1.4
    if (!Utils.isAvro14()) {
      // given
      Schema writerSchema = SplitRecordTest2.SCHEMA$;
      Schema readerSchema = SplitRecordTest1.SCHEMA$;
      SplitRecordTest2 splitRecordTest2 = new SplitRecordTest2();

      StringRecord stringRecord = new StringRecord();
      setField(stringRecord, "field1", "test1");

      IntRecord intRecord = new IntRecord();
      setField(intRecord, "field2", 2);

      FullRecord fullRecord = new FullRecord();
      setField(fullRecord, "field1", "test3");
      setField(fullRecord, "field2", 3);

      setField(splitRecordTest2, "record1", stringRecord);
      setField(splitRecordTest2, "record2", intRecord);
      setField(splitRecordTest2, "record3", Collections.singletonList(fullRecord));

      // when
      SplitRecordTest1 splitRecordTest1;
      if (whetherUseFastDeserializer) {
        splitRecordTest1 = decodeRecordFast(readerSchema, writerSchema, specificDataAsDecoder(splitRecordTest2));
      } else {
        splitRecordTest1 = decodeRecordSlow(readerSchema, writerSchema, specificDataAsDecoder(splitRecordTest2));
      }

      // then
      Assert.assertEquals(getField((FullRecord) getField(splitRecordTest1, "record1"), "field1"), new Utf8("test1"));
      Assert.assertEquals(getField((FullRecord) getField(splitRecordTest1, "record2"), "field2"), 2);
      Assert.assertEquals(getField(((List<FullRecord>) getField(splitRecordTest1, "record3")).get(0), "field1"), new Utf8("test3"));
      Assert.assertEquals(getField(((List<FullRecord>) getField(splitRecordTest1, "record3")).get(0), "field2"), 3);
    }
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  public void shouldReadUnionOfRecordFieldsWithSameEnumFieldName(Boolean whetherUseFastDeserializer) {
    Schema writerSchema = UnionOfRecordsWithSameNameEnumField.SCHEMA$;

    UnionOfRecordsWithSameNameEnumField testRecord = new UnionOfRecordsWithSameNameEnumField();
    MyRecordV2 myRecord = new MyRecordV2();
    setField(myRecord, "enumField", MyEnumV2.VAL3);
    setField(testRecord, "unionField", myRecord);

    UnionOfRecordsWithSameNameEnumField deserRecord = null;
    if (whetherUseFastDeserializer) {
      deserRecord = decodeRecordFast(writerSchema, writerSchema, specificDataAsDecoder(testRecord));
    } else {
      deserRecord = decodeRecordSlow(writerSchema, writerSchema, specificDataAsDecoder(testRecord));
    }

    Assert.assertEquals(getField((MyRecordV2) getField(deserRecord, "unionField"), "enumField"), MyEnumV2.VAL3);
  }

  @Test(groups = {"deserializationTest"})
  public void largeSchemasWithUnionCanBeHandled() {
    // doesn't contain "bytes" type in the union field
    Schema readerSchema = AvroCompatibilityHelper.parse("{\"type\":\"record\",\"name\":\"RecordWithLargeUnionField\",\"namespace\":\"com.linkedin.avro.fastserde.generated.avro\",\"fields\":[{\"name\":\"unionField\",\"type\":[\"string\",\"int\"],\"default\":\"more than 50 letters aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}]}");
    Schema writerSchema = RecordWithLargeUnionField.SCHEMA$;

    FastDeserializerGenerator.MAX_LENGTH_OF_STRING_LITERAL = 5;

    Assert.assertTrue(writerSchema.toString().length() > FastDeserializerGenerator.MAX_LENGTH_OF_STRING_LITERAL);

    // generateDeserializer should not throw an exception
    try {
      new FastSpecificDeserializerGenerator<>(writerSchema, readerSchema, tempDir, classLoader, null, null).generateDeserializer();
    } catch (Exception e) {
      Assert.fail("Exception was thrown: ", e);
    }
  }

  @Test(groups = {"deserializationTest"}, dataProvider = "SlowFastDeserializer")
  void deserializeNullableFieldsPreviouslySerializedAsNotNull(boolean useFastSerializer) throws IOException {
    // given: outerRecord1 serialized using schema with not-null complex fields
    Pair<OuterRecordWithNestedNotNullComplexFields, byte[]> pair = createAndSerializeOuterRecordWithNotNullComplexFields();
    OuterRecordWithNestedNotNullComplexFields outerRecord1 = pair.first();
    byte[] serializedOuterRecord1 = pair.second();
    BinaryDecoder binaryDecoder = AvroCompatibilityHelper.newBinaryDecoder(serializedOuterRecord1);

    Schema writerSchema = OuterRecordWithNestedNotNullComplexFields.SCHEMA$; // without nullable fields
    Schema readerSchema = OuterRecordWithNestedNullableComplexFields.SCHEMA$; // contains nullable fields

    // when: serialized outerRecord1 is deserialized using readerSchema with nullable complex fields
    OuterRecordWithNestedNullableComplexFields outerRecord2;
    if (useFastSerializer) {
      outerRecord2 = decodeRecordFast(readerSchema, writerSchema, binaryDecoder);
    } else {
      outerRecord2 = decodeRecordSlow(readerSchema, writerSchema, binaryDecoder);
    }

    // then: deserialized outerRecord2 is the same as outerRecord1 (initial one)
    Assert.assertNotNull(outerRecord2);
    Assert.assertEquals(outerRecord2.toString(), outerRecord1.toString());
  }

  @Test(groups = {"deserializationTest"})
  void deserializeWithSchemaMissingDeeplyNestedRecord() throws IOException {
    // duplicates prepare() just in case - .avsc files used here assume FIELDS_PER_POPULATION_METHOD is 2
    FastDeserializerGenerator.setFieldsPerPopulationMethod(2);

    // given (serialized record with more fields than we want to read)
    RecordWithOneNullableTextAndDeeplyNestedRecord reachRecord = new RecordWithOneNullableTextAndDeeplyNestedRecord();
    setField(reachRecord, "text", "I am from reach record");

    Schema writerSchema = RecordWithOneNullableTextAndDeeplyNestedRecord.SCHEMA$;
    Schema readerSchema = RecordWithOneNullableText.SCHEMA$;

    SpecificDatumWriter<RecordWithOneNullableTextAndDeeplyNestedRecord> datumWriter = new SpecificDatumWriter<>(writerSchema);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    BinaryEncoder binaryEncoder = AvroCompatibilityHelper.newBinaryEncoder(baos);
    datumWriter.write(reachRecord, binaryEncoder);
    binaryEncoder.flush();

    byte[] serializedReachRecord = baos.toByteArray();

    // when (serialized reach record is read with schema without 'nestedField')
    BinaryDecoder decoder = AvroCompatibilityHelper.newBinaryDecoder(serializedReachRecord);
    RecordWithOneNullableText liteRecord = decodeRecordFast(readerSchema, writerSchema, decoder);

    // then (fast-serde compilation and deserialization succeeds)
    Assert.assertNotNull(liteRecord);
    Assert.assertEquals(getField(liteRecord, "text").toString(), "I am from reach record");
  }

  /**
   * @return serialized {@link OuterRecordWithNestedNotNullComplexFields}
   */
  static Pair<OuterRecordWithNestedNotNullComplexFields, byte[]> createAndSerializeOuterRecordWithNotNullComplexFields() throws IOException {
    InnerRecordNotNull innerRecord = AvroRecordUtil.setField(new InnerRecordNotNull(), "comment", "awesome comment");

    Map<String, Integer> innerMap = new HashMap<>();
    innerMap.put("one", 1);
    innerMap.put("twotwo", 22);
    innerMap.put("three x 3", 333);

    List<Integer> innerArray = Lists.newArrayList(234, 2342, 948563);

    OuterRecordWithNestedNotNullComplexFields outerRecord1 = new OuterRecordWithNestedNotNullComplexFields();
    AvroRecordUtil.setField(outerRecord1, "innerRecord", innerRecord);
    AvroRecordUtil.setField(outerRecord1, "innerMap", innerMap);
    AvroRecordUtil.setField(outerRecord1, "innerArray", innerArray);

    Schema writerSchema = OuterRecordWithNestedNotNullComplexFields.SCHEMA$;
    SpecificDatumWriter<OuterRecordWithNestedNotNullComplexFields> datumWriter = new SpecificDatumWriter<>(writerSchema);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    BinaryEncoder binaryEncoder = AvroCompatibilityHelper.newBinaryEncoder(baos);

    datumWriter.write(outerRecord1, binaryEncoder);
    binaryEncoder.flush();

    byte[] serializedOuterRecord1 = baos.toByteArray();

    return Pair.of(outerRecord1, serializedOuterRecord1);
  }

  private <T> T decodeRecordFast(Schema readerSchema, Schema writerSchema, Decoder decoder) {
    FastDeserializer<T> deserializer =
        new FastSpecificDeserializerGenerator<T>(writerSchema, readerSchema, tempDir, classLoader,
            null, null).generateDeserializer();

    try {
      return deserializer.deserialize(null, decoder);
    } catch (AvroTypeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private <T> T decodeRecordSlow(Schema readerSchema, Schema writerSchema, Decoder decoder) {
    org.apache.avro.io.DatumReader<T> datumReader = new SpecificDatumReader<>(writerSchema, readerSchema);
    try {
      return datumReader.read(null, decoder);
    } catch (IOException e) {
      e.printStackTrace();
      return null;
    }
  }
}
