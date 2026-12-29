package org.jetlinks.supports.official;

import org.jetlinks.core.metadata.DataType;
import org.jetlinks.core.metadata.types.SignalType;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.*;

public class JetLinksSignalCodecTest {

    @Test
    public void shouldRoundTripSignalProperty() {
        Map<String, Object> config = Map.of("type", "signal", "unit", "m/s²", "description", "X",
                                            "expands", Map.of("visible", true));
        DataType type = JetLinksDataTypeCodecs.decodeNow(config);
        assertTrue(type instanceof SignalType);
        assertEquals("m/s²", ((SignalType) type).getUnit());
        JetLinksPropertyMetadata property = new JetLinksPropertyMetadata("accX", "X", type);
        DataType restored = new JetLinksPropertyMetadata(property.toJson()).getValueType();
        assertEquals(config, JetLinksDataTypeCodecs.encode(restored).orElseThrow());
    }
}
