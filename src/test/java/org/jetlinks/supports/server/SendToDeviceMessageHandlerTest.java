package org.jetlinks.supports.server;

import org.jetlinks.core.device.StandaloneDeviceMessageBroker;
import org.jetlinks.core.device.session.DeviceSessionManager;
import org.jetlinks.core.enums.ErrorCode;
import org.jetlinks.core.exception.DeviceOperationException;
import org.jetlinks.core.message.ChildDeviceMessage;
import org.jetlinks.core.message.CommonDeviceMessage;
import org.jetlinks.core.message.DeviceMessage;
import org.jetlinks.core.message.Message;
import org.junit.Test;
import reactor.core.publisher.Mono;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

public class SendToDeviceMessageHandlerTest {

    private static class Uplink extends CommonDeviceMessage<Uplink> implements Message.UplinkOnly {
    }

    @Test
    public void rejectsUplinkBeforeSessionLookup() {
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        new ClusterSendToDeviceMessageHandler(mock(DeviceSessionManager.class), broker, null, null);
        DefaultSendToDeviceMessageHandler local = new DefaultSendToDeviceMessageHandler("node", null, broker, null, null);
        Uplink message = new Uplink().deviceId("child");
        for (DeviceMessage outbound : List.of(message, ChildDeviceMessage.create("parent", message))) {
            assertEquals(ErrorCode.UNSUPPORTED_MESSAGE,
                         assertThrows(DeviceOperationException.class, () -> local.handleDeviceMessage(outbound)).getCode());
            assertEquals(ErrorCode.UNSUPPORTED_MESSAGE,
                         assertThrows(DeviceOperationException.class, () -> broker.send("node", Mono.just(outbound)).block()).getCode());
        }
    }
}
