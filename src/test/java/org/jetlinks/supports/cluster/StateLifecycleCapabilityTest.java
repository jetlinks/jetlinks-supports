package org.jetlinks.supports.cluster;

import org.jetlinks.core.defaults.DefaultDeviceOperator;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.core.device.StandaloneDeviceMessageBroker;
import org.jetlinks.core.message.interceptor.DeviceMessageSenderInterceptor;
import org.jetlinks.supports.config.InMemoryConfigStorage;
import org.jetlinks.supports.test.MockProtocolSupport;
import org.junit.Test;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Collection;

import static org.junit.Assert.*;

public class StateLifecycleCapabilityTest {
    @Test
    public void casOnlyStorageDoesNotRequireConditionalCleanupForBasicUnregister() {
        InMemoryConfigStorage storage = new InMemoryConfigStorage() {
            @Override public boolean supportsAtomicUpdates() { return false; }
            @Override public Mono<Boolean> clearExcept(String key, Object expected, Collection<String> retained) {
                return Mono.error(new AssertionError("cleanup capability was not declared"));
            }
        };
        MockProtocolSupport protocols = new MockProtocolSupport();
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        Registry registry = new Registry(storage, protocols, broker);
        try {
            DeviceOperator device = new DefaultDeviceOperator("device", protocols, ignored -> Mono.just(storage),
                broker, registry, DeviceMessageSenderInterceptor.DO_NOTING, ignored -> Mono.just(DeviceState.online));
            storage.setConfig("protocol", "test").block();
            device.online("node", "session").block();
            assertNull(device.getStateSnapshot().block().getValueSince());
            registry.unregisterOperator(device).block();
            assertNull(storage.getConfig("state").block());
            assertNull(storage.getConfig(DefaultDeviceOperator.STATE_SNAPSHOT).block());
        } finally { registry.dispose(); }
    }

    @Test
    public void atomicUnregisterRetainsNoActiveMirrorAndOldCleanupCannotEraseARebuiltOwner() {
        InMemoryConfigStorage storage = new InMemoryConfigStorage();
        MockProtocolSupport protocols = new MockProtocolSupport();
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        Registry registry = new Registry(storage, protocols, broker);
        try {
            DeviceOperator device = new DefaultDeviceOperator("device", protocols, ignored -> Mono.just(storage),
                broker, registry, DeviceMessageSenderInterceptor.DO_NOTING, ignored -> Mono.just(DeviceState.online));
            storage.setConfig("protocol", "test").block();
            device.online("node", "session").block();
            registry.unregisterOperator(device).block();
            assertEquals(DeviceState.noActive, storage.getConfig("state").block().as(Byte.class).byteValue());
            assertEquals(Byte.valueOf(DeviceState.noActive), device.getState().block());
            var disabled = device.getStateSnapshot().block();
            device.putState(DeviceState.offline).block();
            var rebuilt = device.claimSession("new-node", "new-session", null, -1, 1000,
                device.getStateSnapshot().block()).block();
            assertFalse(storage.clearExcept(DefaultDeviceOperator.STATE_SNAPSHOT,
                com.alibaba.fastjson.JSON.toJSONString(disabled),
                java.util.List.of(DefaultDeviceOperator.STATE_SNAPSHOT, "state")).block());
            assertEquals(Byte.valueOf(DeviceState.online), device.getState().block());
            assertEquals(rebuilt.getRevision(), device.getStateSnapshot().block().getRevision());
        } finally { registry.dispose(); }
    }

    private static class Registry extends ClusterDeviceRegistry {
        Registry(InMemoryConfigStorage storage, MockProtocolSupport protocols, StandaloneDeviceMessageBroker broker) {
            super(protocols, ignored -> Mono.just(storage), null, broker, Duration.ofMinutes(1));
        }
        Mono<Void> unregisterOperator(DeviceOperator device) { return doUnregister(device); }
    }
}
