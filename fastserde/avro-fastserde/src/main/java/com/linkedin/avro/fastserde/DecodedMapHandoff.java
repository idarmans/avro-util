/*
 * Copyright 2026 LinkedIn Corp.
 * Licensed under the BSD 2-Clause License (the "License").
 * See License in the project root for license information.
 */

package com.linkedin.avro.fastserde;

import com.linkedin.avroutil1.compatibility.HelperConsts;
import java.io.InputStream;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.Decoder;
import org.apache.avro.util.Utf8;


/**
 * Internal handoff used by generated deserializers, without linking them to a generated record's optional method.
 */
public final class DecodedMapHandoff {
  private static final MethodType RECORD_METHOD_TYPE = MethodType.methodType(boolean.class, int.class, Object.class);
  private static final MethodType HANDOFF_TYPE = RECORD_METHOD_TYPE.insertParameterTypes(0, Object.class);
  private static final Class<?> BYTE_ARRAY_SOURCE_CLASS = findByteArraySourceClass();

  private static final ClassValue<MethodHandle> HANDOFFS = new ClassValue<MethodHandle>() {
    @Override
    protected MethodHandle computeValue(Class<?> recordClass) {
      try {
        MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        MethodHandle method = lookup.findVirtual(recordClass, HelperConsts.FAST_SERDE_DECODED_UTF8_MAP_METHOD,
            RECORD_METHOD_TYPE);
        if (lookup.revealDirect(method).getDeclaringClass() != recordClass) {
          return null;
        }
        return method.asType(HANDOFF_TYPE);
      } catch (NoSuchMethodException | IllegalAccessException | IllegalArgumentException | SecurityException e) {
        return null;
      }
    }
  };

  private DecodedMapHandoff() {
  }

  static boolean isSupported(Class<?> recordClass) {
    return HANDOFFS.get(recordClass) != null;
  }

  private static Class<?> findByteArraySourceClass() {
    try {
      return Class.forName("org.apache.avro.io.BinaryDecoder$ByteArrayByteSource", false,
          BinaryDecoder.class.getClassLoader());
    } catch (ClassNotFoundException | LinkageError | SecurityException e) {
      return null;
    }
  }

  /**
   * Stream-backed decoders can expose Utf8 storage to a caller's InputStream.
   */
  public static boolean isByteArrayDecoder(Decoder decoder) {
    if (decoder == null || decoder.getClass() != BinaryDecoder.class || BYTE_ARRAY_SOURCE_CLASS == null) {
      return false;
    }
    InputStream source = ((BinaryDecoder) decoder).inputStream();
    return source != null && source.getClass() == BYTE_ARRAY_SOURCE_CLASS;
  }

  /**
   * Internal generated-code handoff. The caller must exclusively own the map and have validated every entry.
   */
  public static boolean tryAdoptValidated(Object record, int field, Object value) {
    if (value == null || value.getClass() != HashMap.class) {
      return false;
    }
    MethodHandle handoff = HANDOFFS.get(record.getClass());
    if (handoff == null) {
      return false;
    }
    try {
      return (boolean) handoff.invokeExact(record, field, value);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Generated map handoff failed", e);
    }
  }

  /**
   * Matches MapTransformer's normalization rules, including for custom record classes.
   */
  public static boolean isNormalizedEntry(Object key, Object value) {
    return isValidUtf8(key) && (value instanceof Utf8
        ? isValidUtf8(value)
        : !(value instanceof Map || value instanceof List || value instanceof CharSequence));
  }

  private static boolean isValidUtf8(Object value) {
    if (value == null || value.getClass() != Utf8.class) {
      return false;
    }
    Utf8 utf8 = (Utf8) value;
    byte[] bytes = utf8.getBytes();
    int length = utf8.getByteLength();
    int i = 0;
    while (true) {
      while (i < length && bytes[i] >= 0) {
        i++;
      }
      if (i == length) {
        return true;
      }
      // Signed continuation bytes (0x80..0xbf) need only an upper-bound check.
      int first = bytes[i++];
      if (first < (byte) 0xe0) {
        if (first < (byte) 0xc2 || i >= length || bytes[i++] > (byte) 0xbf) {
          return false;
        }
      } else if (first < (byte) 0xf0) {
        if (length - i < 2) {
          return false;
        }
        int second = bytes[i++];
        if (second > (byte) 0xbf || (first == (byte) 0xe0 && second < (byte) 0xa0)
            || (first == (byte) 0xed && second >= (byte) 0xa0) || bytes[i++] > (byte) 0xbf) {
          return false;
        }
      } else {
        if (first > (byte) 0xf4 || length - i < 3) {
          return false;
        }
        int second = bytes[i++];
        if (second > (byte) 0xbf || (first == (byte) 0xf0 && second < (byte) 0x90)
            || (first == (byte) 0xf4 && second >= (byte) 0x90)
            || bytes[i++] > (byte) 0xbf || bytes[i++] > (byte) 0xbf) {
          return false;
        }
      }
    }
  }
}
