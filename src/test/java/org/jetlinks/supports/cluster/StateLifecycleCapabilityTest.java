package org.jetlinks.supports.cluster;

import org.jetlinks.core.Value;
import org.jetlinks.core.utils.json.ObjectMappers;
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
        LegacyStorage storage = new LegacyStorage();
        MockProtocolSupport protocols = new MockProtocolSupport();
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        Registry registry = new Registry(storage, protocols, broker);
        try {
            DeviceOperator device = new DefaultDeviceOperator("device", protocols, ignored -> Mono.just(storage),
                broker, registry, DeviceMessageSenderInterceptor.DO_NOTING, ignored -> Mono.just(DeviceState.online));
            storage.setConfig("protocol", "test").block();
            device.online("node", "session").block();
            assertNull(device.getStateSnapshot().block().getValueSince());
            storage.trackStateAccess = true;
            registry.unregisterOperator(device).block();
            assertEquals(1, storage.clearCalls);
            assertEquals(0, storage.stateReads);
            assertEquals(0, storage.stateWrites);
            storage.trackStateAccess = false;
            assertNull(storage.getConfig("state").block());
            assertNull(storage.getConfig(DefaultDeviceOperator.STATE_SNAPSHOT).block());
        } finally { registry.dispose(); }
    }

    @Test
    public void legacyUnregisterPropagatesClearFailureWithoutTouchingState() {
        LegacyStorage storage = new LegacyStorage();
        MockProtocolSupport protocols = new MockProtocolSupport();
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        Registry registry = new Registry(storage, protocols, broker);
        try {
            DeviceOperator device = new DefaultDeviceOperator("device", protocols, ignored -> Mono.just(storage),
                broker, registry, DeviceMessageSenderInterceptor.DO_NOTING, ignored -> Mono.just(DeviceState.online));
            storage.setConfig("protocol", "test").block();
            device.online("node", "session").block();
            IllegalStateException failure = new IllegalStateException("clear failed");
            storage.clearFailure = failure;
            storage.trackStateAccess = true;
            try {
                registry.unregisterOperator(device).block();
                fail("clear failure must remain visible");
            } catch (IllegalStateException expected) {
                assertSame(failure, expected);
            }
            assertEquals(1, storage.clearCalls);
            assertEquals(0, storage.stateReads);
            assertEquals(0, storage.stateWrites);
            storage.trackStateAccess = false;
            assertEquals(Byte.valueOf(DeviceState.online), device.getState().block());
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
            storage.setConfig(DefaultDeviceOperator.STATE_SNAPSHOT,
                "{\"revision\":30,\"state\":1,\"timestamp\":20,\"valueSince\":10}").block();
            registry.unregisterOperator(device).block();
            assertEquals(DeviceState.noActive, storage.getConfig("state").block().as(Byte.class).byteValue());
            assertEquals(Byte.valueOf(DeviceState.noActive), device.getState().block());
            var disabled = device.getStateSnapshot().block();
            assertEquals(31, disabled.getRevision());
            device.putState(DeviceState.offline).block();
            device.online("new-node", "new-session").block();
            var rebuilt = device.getStateSnapshot().block();
            assertFalse(storage.clearExcept(DefaultDeviceOperator.STATE_SNAPSHOT,
                ObjectMappers.toJsonString(disabled),
                java.util.List.of(DefaultDeviceOperator.STATE_SNAPSHOT, "state")).block());
            assertEquals(Byte.valueOf(DeviceState.online), device.getState().block());
            assertEquals(rebuilt.getRevision(), device.getStateSnapshot().block().getRevision());
        } finally { registry.dispose(); }
    }

    private static class LegacyStorage extends InMemoryConfigStorage {
        boolean trackStateAccess;
        int stateReads;
        int stateWrites;
        int clearCalls;
        RuntimeException clearFailure;

        @Override public boolean supportsAtomicUpdates() { return false; }
        @Override public Mono<Boolean> clearExcept(String key, Object expected, Collection<String> retained) {
            return Mono.error(new AssertionError("cleanup capability was not declared"));
        }
        @Override public Mono<Value> getConfig(String key) {
            if (trackStateAccess && ("state".equals(key) || DefaultDeviceOperator.STATE_SNAPSHOT.equals(key))) stateReads++;
            return super.getConfig(key);
        }
        @Override public void doSetConfig(String key, Object value) {
            if (trackStateAccess && ("state".equals(key) || DefaultDeviceOperator.STATE_SNAPSHOT.equals(key))) stateWrites++;
            super.doSetConfig(key, value);
        }
        @Override public Mono<Boolean> clear() {
            return Mono.defer(() -> {
                clearCalls++;
                return clearFailure == null ? super.clear() : Mono.error(clearFailure);
            });
        }
    }

    private static class Registry extends ClusterDeviceRegistry {
        Registry(InMemoryConfigStorage storage, MockProtocolSupport protocols, StandaloneDeviceMessageBroker broker) {
            super(protocols, ignored -> Mono.just(storage), null, broker, Duration.ofMinutes(1));
        }
        Mono<Void> unregisterOperator(DeviceOperator device) { return doUnregister(device); }
    }
}
