/*
 * Copyright 2026 LinkedIn Corp.
 * Licensed under the BSD 2-Clause License (the "License").
 * See License in the project root for license information.
 */

package com.linkedin.avro.fastserde;

import com.linkedin.avro.fastserde.customized.DatumReaderCustomization;
import com.linkedin.avro.fastserde.generated.avro.TestLegacyDecodedStringMap;
import com.linkedin.avro.fastserde.generated.ownavro.DecodedMapValue;
import com.linkedin.avro.fastserde.generated.ownavro.TestDecodedRecordMap;
import com.linkedin.avro.fastserde.generated.ownavro.TestDecodedStringMaps;
import com.linkedin.avroutil1.compatibility.AvroCodecUtil;
import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.util.Utf8;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;


/**
 * Compares adoption and copying within each Avro-Util record type.
 * LEGACY_STRING is a separate vanilla-codegen reference; its getter does not normalize maps.
 * Use {@code -prof gc} to measure allocation per decode.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class DecodedMapBenchmark {
  private static final DatumReaderCustomization ADOPT = DatumReaderCustomization.DEFAULT_DATUM_READER_CUSTOMIZATION;
  // Keep the same map factory, but use a distinct customization to force the legacy put path.
  private static final DatumReaderCustomization COPY = new DatumReaderCustomization.Builder()
      .setNewMapOverrideFunc(ADOPT.getNewMapOverrideFunc())
      .build();

  public enum Scenario {
    STRING_ADOPT, STRING_COPY, RECORD_ADOPT, RECORD_COPY, LEGACY_STRING
  }

  public enum TextType {
    ASCII, MULTIBYTE
  }

  @Param
  public Scenario scenario;

  @Param({"1", "16", "64"})
  public int entries;

  @Param({"16", "256"})
  public int textBytes;

  @Param
  public TextType textType;

  private Path generatedDirectory;
  private URLClassLoader generatedLoader;
  private FastDeserializer<SpecificRecord> deserializer;
  private DatumReaderCustomization customization;
  private byte[] payload;
  private BinaryDecoder decoder;

  @Setup
  public void prepare() throws Exception {
    customization = scenario == Scenario.STRING_COPY || scenario == Scenario.RECORD_COPY ? COPY : ADOPT;
    SpecificRecord input = createInput();
    payload = AvroCodecUtil.serializeBinary(input);

    generatedDirectory = Files.createTempDirectory("fastserde-map-benchmark");
    try {
      prepareDeserializer(input);
    } catch (Exception | Error failure) {
      try {
        cleanUp();
      } catch (Exception cleanupFailure) {
        failure.addSuppressed(cleanupFailure);
      }
      throw failure;
    }
  }

  private void prepareDeserializer(SpecificRecord input) throws Exception {
    Schema schema = input.getSchema();
    generatedLoader = new URLClassLoader(new URL[]{generatedDirectory.toUri().toURL()}, getClass().getClassLoader());
    deserializer = new FastSpecificDeserializerGenerator<SpecificRecord>(schema, schema, generatedDirectory.toFile(),
        generatedLoader, null, null).generateDeserializer();
    if (!input.get(0).equals(decode().get(0))) {
      throw new IllegalStateException("Decoded map does not match the input");
    }
    if (scenario == Scenario.STRING_ADOPT || scenario == Scenario.RECORD_ADOPT) {
      Path source = generatedDirectory.resolve(deserializer.getClass().getName().replace('.', '/') + ".java");
      try (Stream<String> lines = Files.lines(source)) {
        if (!DecodedMapHandoff.isByteArrayDecoder(decoder) || !DecodedMapHandoff.isSupported(input.getClass())
            || lines.noneMatch(line -> line.contains("DecodedMapHandoff.tryAdoptValidated("))) {
          throw new IllegalStateException("Map adoption unavailable for " + scenario);
        }
      }
    }
  }

  @TearDown
  public void cleanUp() throws IOException {
    try {
      if (generatedLoader != null) {
        generatedLoader.close();
      }
    } finally {
      try (Stream<Path> paths = Files.walk(generatedDirectory)) {
        for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
          Files.delete(path);
        }
      }
    }
  }

  @Benchmark
  public SpecificRecord decode() throws Exception {
    decoder = AvroCompatibilityHelper.newBinaryDecoder(payload, 0, payload.length, decoder);
    return deserializer.deserialize(null, decoder, customization);
  }

  @Benchmark
  public Object decodeAndRead() throws Exception {
    return decode().get(0);
  }

  private SpecificRecord createInput() {
    if (scenario != Scenario.RECORD_ADOPT && scenario != Scenario.RECORD_COPY) {
      Map<Utf8, Utf8> map = new HashMap<>();
      for (int i = 0; i < entries; i++) {
        map.put(new Utf8(text('k', i)), new Utf8(text('v', i)));
      }
      SpecificRecord input = scenario == Scenario.LEGACY_STRING
          ? new TestLegacyDecodedStringMap() : new TestDecodedStringMaps();
      input.put(0, map);
      return input;
    }
    Map<String, DecodedMapValue> map = new HashMap<>();
    for (int i = 0; i < entries; i++) {
      map.put(text('k', i), new DecodedMapValue(1_000_000L + i));
    }
    return new TestDecodedRecordMap(map);
  }

  private String text(char fill, int index) {
    String suffix = Integer.toString(index);
    StringBuilder text = new StringBuilder(textBytes);
    int remaining = textBytes - suffix.length();
    if (textType == TextType.MULTIBYTE) {
      while (remaining >= 9) {
        text.append("\u00e9\u20ac\ud83d\ude00");
        remaining -= 9;
      }
    }
    while (remaining-- > 0) {
      text.append(fill);
    }
    return text.append(suffix).toString();
  }
}
