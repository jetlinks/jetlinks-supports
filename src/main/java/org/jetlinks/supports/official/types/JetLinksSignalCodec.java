package org.jetlinks.supports.official.types;

import org.jetlinks.core.metadata.types.SignalType;

import java.util.Map;
import java.util.Objects;

/** 信号属性只声明业务单位，实际采样布局由每帧携带。 */
public class JetLinksSignalCodec extends AbstractDataTypeCodec<SignalType> {

    @Override
    public String getTypeId() {
        return SignalType.ID;
    }

    @Override
    public SignalType decode(SignalType type, Map<String, Object> config) {
        super.decode(type, config);
        type.setUnit(Objects.toString(config.get("unit"), null));
        return type;
    }

    @Override
    protected void doEncode(Map<String, Object> encoded, SignalType type) {
        encoded.put("unit", type.getUnit());
    }
}
