
package com.linkedin.avro.fastserde.generated.deserialization.AVRO_1_11;

import java.io.IOException;
import java.util.Map;
import com.linkedin.avro.fastserde.DecodedMapHandoff;
import com.linkedin.avro.fastserde.FastDeserializer;
import com.linkedin.avro.fastserde.MapHandoffRecord;
import com.linkedin.avro.fastserde.customized.DatumReaderCustomization;
import com.linkedin.avro.fastserde.generated.ownavro.DecodedMapValue;
import org.apache.avro.Schema;
import org.apache.avro.io.Decoder;
import org.apache.avro.util.Utf8;

public class MapHandoffRecord_SpecificDeserializer_539864231_539864231
    implements FastDeserializer<MapHandoffRecord>
{

    private final Schema readerSchema;

    public MapHandoffRecord_SpecificDeserializer_539864231_539864231(Schema readerSchema) {
        this.readerSchema = readerSchema;
    }

    public MapHandoffRecord deserialize(MapHandoffRecord reuse, Decoder decoder, DatumReaderCustomization customization)
        throws IOException
    {
        return deserializeMapHandoffRecord0((reuse), (decoder), (customization));
    }

    public MapHandoffRecord deserializeMapHandoffRecord0(Object reuse, Decoder decoder, DatumReaderCustomization customization)
        throws IOException
    {
        MapHandoffRecord mapHandoffRecord0;
        if ((reuse)!= null) {
            mapHandoffRecord0 = ((MapHandoffRecord)(reuse));
        } else {
            mapHandoffRecord0 = new MapHandoffRecord();
        }
        boolean $canAdoptMap = ((((reuse) == null)&&((customization) == DatumReaderCustomization.DEFAULT_DATUM_READER_CUSTOMIZATION))&&DecodedMapHandoff.isByteArrayDecoder((decoder)));
        Map<Utf8, Utf8> directMap0 = null;
        long chunkLen0 = (decoder.readMapStart());
        long $mapSizeHint0 = chunkLen0;
        Object $oldMap0 = mapHandoffRecord0 .get(0);
        boolean $mapIsNormalized0 = (($canAdoptMap)&&(!($oldMap0 instanceof Map)));
        if (chunkLen0 > 0) {
            directMap0 = ((Map)(customization).getNewMapOverrideFunc().apply($oldMap0, ((int) chunkLen0)));
            do {
                for (int counter0 = 0; (counter0 <chunkLen0); counter0 ++) {
                    Utf8 key0 = (decoder.readString(null));
                    Utf8 charSequence0 = (decoder).readString(null);
                    $mapIsNormalized0 = ($mapIsNormalized0 &&DecodedMapHandoff.isNormalizedEntry(key0, charSequence0));
                    directMap0 .put(key0, charSequence0);
                }
                chunkLen0 = (decoder.mapNext());
            } while (chunkLen0 > 0);
        } else {
            directMap0 = ((Map)(customization).getNewMapOverrideFunc().apply($oldMap0, 0));
        }
        if (((!$mapIsNormalized0)||($mapSizeHint0 >directMap0 .size()))||(!DecodedMapHandoff.tryAdoptValidated(mapHandoffRecord0, 0, directMap0))) {
            mapHandoffRecord0 .put(0, directMap0);
        }
        populate_MapHandoffRecord0((mapHandoffRecord0), (customization), (decoder), $canAdoptMap);
        populate_MapHandoffRecord1((mapHandoffRecord0), (customization), (decoder), $canAdoptMap);
        return mapHandoffRecord0;
    }

    private void populate_MapHandoffRecord0(MapHandoffRecord mapHandoffRecord0, DatumReaderCustomization customization, Decoder decoder, boolean $canAdoptMap)
        throws IOException
    {
        mapHandoffRecord0 .put(1, (decoder.readInt()));
        int unionIndex0 = (decoder.readIndex());
        if (unionIndex0 == 0) {
            Map<Utf8, Utf8> nullableMapOption0 = null;
            long chunkLen1 = (decoder.readMapStart());
            long $mapSizeHint1 = chunkLen1;
            Object $oldMap1 = mapHandoffRecord0 .get(2);
            boolean $mapIsNormalized1 = (($canAdoptMap)&&(!($oldMap1 instanceof Map)));
            if (chunkLen1 > 0) {
                nullableMapOption0 = ((Map)(customization).getNewMapOverrideFunc().apply($oldMap1, ((int) chunkLen1)));
                do {
                    for (int counter1 = 0; (counter1 <chunkLen1); counter1 ++) {
                        Utf8 key1 = (decoder.readString(null));
                        Utf8 charSequence1 = (decoder).readString(null);
                        $mapIsNormalized1 = ($mapIsNormalized1 &&DecodedMapHandoff.isNormalizedEntry(key1, charSequence1));
                        nullableMapOption0 .put(key1, charSequence1);
                    }
                    chunkLen1 = (decoder.mapNext());
                } while (chunkLen1 > 0);
            } else {
                nullableMapOption0 = ((Map)(customization).getNewMapOverrideFunc().apply($oldMap1, 0));
            }
            if (((!$mapIsNormalized1)||($mapSizeHint1 >nullableMapOption0 .size()))||(!DecodedMapHandoff.tryAdoptValidated(mapHandoffRecord0, 2, nullableMapOption0))) {
                mapHandoffRecord0 .put(2, nullableMapOption0);
            }
        } else {
            if (unionIndex0 == 1) {
                decoder.readNull();
                mapHandoffRecord0 .put(2, null);
            } else {
                throw new RuntimeException(("Illegal union index for 'nullableMap': "+ unionIndex0));
            }
        }
    }

    private void populate_MapHandoffRecord1(MapHandoffRecord mapHandoffRecord0, DatumReaderCustomization customization, Decoder decoder, boolean $canAdoptMap)
        throws IOException
    {
        Map<Utf8, DecodedMapValue> recordMap0 = null;
        long chunkLen2 = (decoder.readMapStart());
        long $mapSizeHint2 = chunkLen2;
        Object $oldMap2 = mapHandoffRecord0 .get(3);
        boolean $mapIsNormalized2 = (($canAdoptMap)&&(!($oldMap2 instanceof Map)));
        if (chunkLen2 > 0) {
            recordMap0 = ((Map)(customization).getNewMapOverrideFunc().apply($oldMap2, ((int) chunkLen2)));
            do {
                for (int counter2 = 0; (counter2 <chunkLen2); counter2 ++) {
                    Utf8 key2 = (decoder.readString(null));
                    DecodedMapValue $mapValue0 = deserializeDecodedMapValue0(null, (decoder), (customization));
                    $mapIsNormalized2 = ($mapIsNormalized2 &&DecodedMapHandoff.isNormalizedEntry(key2, $mapValue0));
                    recordMap0 .put(key2, $mapValue0);
                }
                chunkLen2 = (decoder.mapNext());
            } while (chunkLen2 > 0);
        } else {
            recordMap0 = ((Map)(customization).getNewMapOverrideFunc().apply($oldMap2, 0));
        }
        if (((!$mapIsNormalized2)||($mapSizeHint2 >recordMap0 .size()))||(!DecodedMapHandoff.tryAdoptValidated(mapHandoffRecord0, 3, recordMap0))) {
            mapHandoffRecord0 .put(3, recordMap0);
        }
    }

    public DecodedMapValue deserializeDecodedMapValue0(Object reuse, Decoder decoder, DatumReaderCustomization customization)
        throws IOException
    {
        DecodedMapValue decodedMapValue0;
        if ((reuse)!= null) {
            decodedMapValue0 = ((DecodedMapValue)(reuse));
        } else {
            decodedMapValue0 = new DecodedMapValue();
        }
        decodedMapValue0 .put(0, (decoder.readLong()));
        return decodedMapValue0;
    }

}
