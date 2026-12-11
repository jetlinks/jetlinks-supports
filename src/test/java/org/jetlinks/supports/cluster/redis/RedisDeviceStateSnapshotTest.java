package org.jetlinks.supports.cluster.redis;

import org.jetlinks.core.defaults.DefaultDeviceOperator;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.core.device.DeviceStateSnapshot;
import org.jetlinks.core.utils.json.ObjectMappers;
import org.jetlinks.core.device.StandaloneDeviceMessageBroker;
import org.jetlinks.core.message.interceptor.DeviceMessageSenderInterceptor;
import org.jetlinks.supports.config.ClusterConfigStorage;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.jetlinks.supports.test.MockProtocolSupport;
import org.junit.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Arrays;
import java.util.UUID;

import static org.junit.Assert.*;
import static org.junit.Assume.assumeTrue;

public class RedisDeviceStateSnapshotTest {
    @Test
    public void independentWritersAtomicallyReplaceFactsAndPreserveRevisionAcrossUnregister() {
        assumeTrue(Boolean.getBoolean("device.state.redis.integration"));
        LettuceConnectionFactory factory = new LettuceConnectionFactory("127.0.0.1", Integer.getInteger("device.state.redis.port", 6379));
        factory.afterPropertiesSet();
        factory.start();
        ReactiveRedisTemplate<Object, Object> redis = new ReactiveRedisTemplate<>(factory, RedisSerializationContext.java());
        String key = "device-state-test:" + UUID.randomUUID();
        RedisClusterCache<String, Object> firstCache = new RedisClusterCache<>(key, redis);
        RedisClusterCache<String, Object> secondCache = new RedisClusterCache<>(key, redis);
        ClusterConfigStorage first = new ClusterConfigStorage(firstCache);
        ClusterConfigStorage second = new ClusterConfigStorage(secondCache);
        try {
            DeviceOperator a = operator(first);
            DeviceOperator b = operator(second);
            first.setConfig("state", DeviceState.offline).block();
            first.setConfig(DefaultDeviceOperator.STATE_SNAPSHOT,
                "{\"revision\":0,\"state\":-1,\"timestamp\":10,\"valueSince\":5}").block();
            a.offline().block();
            Long start = a.getStateSnapshot().block().getValueSince();
            assertEquals(Long.valueOf(5), start);
            Flux.range(0, 64).flatMap(i -> (i % 2 == 0 ? a : b).offline().subscribeOn(Schedulers.parallel()), 8).blockLast();
            DeviceStateSnapshot result = b.getStateSnapshot().block();
            assertEquals(start, result.getValueSince());
            assertEquals(65, result.getRevision());
            assertEquals(DeviceState.offline, second.getConfig("state").block().as(Byte.class).byteValue());
            a.online("node", "same-id").block();
            DeviceStateSnapshot before=a.getStateSnapshot().block();
            b.online("other", "same-id").block();
            assertNull(a.compareAndSetState(before.getRevision(),DeviceState.offline,100L).block());
            assertEquals("other",b.getConnectionServerId().block());
            assertEquals(Byte.valueOf(DeviceState.online),a.getAndRemoveConfig("state").block().as(Byte.class));
            assertNull(second.getConfig("state").block());
            assertEquals(DeviceState.unknown,b.getStateSnapshot().block().getState());
            assertNull(b.getAndRemoveConfig("state").block());
            a.putState(DeviceState.noActive).block();
            DeviceStateSnapshot disabled = a.getStateSnapshot().block();
            first.setConfig("productId", "product").block();
            b.online("new-node", "new-session").block();
            assertFalse(first.clearExcept(DefaultDeviceOperator.STATE_SNAPSHOT,
                ObjectMappers.toJsonString(disabled), Arrays.asList(DefaultDeviceOperator.STATE_SNAPSHOT, "state")).block());
            assertEquals("product", second.getConfig("productId").block().asString());
            assertEquals("new-node", b.getConnectionServerId().block());
            a.putState(DeviceState.noActive).block();
            disabled = a.getStateSnapshot().block();
            long disabledRevision = disabled.getRevision();
            assertTrue(first.clearExcept(DefaultDeviceOperator.STATE_SNAPSHOT,
                ObjectMappers.toJsonString(disabled), Arrays.asList(DefaultDeviceOperator.STATE_SNAPSHOT, "state")).block());
            assertNull(second.getConfig("productId").block());
            assertEquals(DeviceState.noActive, b.getState().block().byteValue());
            b.online("server", "session").block();
            assertEquals(disabledRevision + 1, b.getStateSnapshot().block().getRevision());
            assertEquals(DeviceState.online, b.getState().block().byteValue());
            assertEquals("server", second.getConfig("connectionServerId").block().asString());
        } finally {
            firstCache.clear().block();
            factory.destroy();
        }
    }

    private DeviceOperator operator(ClusterConfigStorage storage) {
        MockProtocolSupport protocols = new MockProtocolSupport();
        StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
        return new DefaultDeviceOperator("state-test", protocols, ignored -> Mono.just(storage), broker,
            new InMemoryDeviceRegistry(protocols, broker), DeviceMessageSenderInterceptor.DO_NOTING, ignored -> Mono.just(DeviceState.online));
    }
}
