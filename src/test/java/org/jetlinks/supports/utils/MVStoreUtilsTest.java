package org.jetlinks.supports.utils;

import org.h2.mvstore.DataUtils;
import org.h2.mvstore.MVStore;
import org.h2.mvstore.MVStoreException;
import org.h2.mvstore.type.ObjectDataType;
import org.jetlinks.core.cache.FileQueue;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.Assert.*;

public class MVStoreUtilsTest {

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void lockedFileDoesNotEnterRecovery() {
        File file = new File(folder.getRoot(), "test.db");
        AtomicReference<MVStoreUtils.MVStoreOpening.Action> action = new AtomicReference<>();
        MVStoreUtils.addHook((act, opening) -> {
            if (file.equals(opening.getFile())) {
                action.set(act);
            }
        });
        try (MVStore owner = MVStoreUtils.open(file, "owner", Function.identity())) {
            assertEquals(MVStoreUtils.MVStoreOpening.Action.success, action.getAndSet(null));
            owner.openMap("data").put(1, "before");
            owner.commit();
            MVStoreException failure = assertThrows(MVStoreException.class,
                () -> MVStoreUtils.open(file, "second", Function.identity()));
            assertEquals(DataUtils.ERROR_FILE_LOCKED, failure.getErrorCode());
            assertNull(action.get());
            assertArrayEquals(new File[]{file}, folder.getRoot().listFiles());
            owner.openMap("data").put(2, "after");
        }
        try (MVStore reopened = MVStoreUtils.open(file, "reopen", Function.identity())) {
            assertEquals("before", reopened.openMap("data").get(1));
            assertEquals("after", reopened.openMap("data").get(2));
        }
    }

    @Test
    public void lockConflictDuringRecoveryDoesNotReplaceTheFile() throws IOException {
        File file = new File(folder.getRoot(), "retry.db");
        File damaged = folder.newFile();
        Files.write(damaged.toPath(), new byte[8192]);
        try (MVStore seed = MVStore.open(file.getAbsolutePath())) {
            seed.openMap("data").put(1, "original");
        }
        AtomicBoolean first = new AtomicBoolean(true);
        AtomicReference<MVStore> owner = new AtomicReference<>();
        try {
            MVStoreException failure = assertThrows(MVStoreException.class, () ->
                MVStoreUtils.open(file, "retry", builder -> {
                    if (first.getAndSet(false)) {
                        return builder.fileName(damaged.getAbsolutePath());
                    }
                    owner.set(MVStore.open(file.getAbsolutePath()));
                    return builder;
                }));
            assertEquals(DataUtils.ERROR_FILE_LOCKED, failure.getErrorCode());
            assertEquals(2, folder.getRoot().listFiles().length);
        } finally {
            if (owner.get() != null) {
                owner.get().close();
            }
        }
        try (MVStore reopened = MVStore.open(file.getAbsolutePath())) {
            assertEquals("original", reopened.openMap("data").get(1));
        }
    }

    @Test
    public void failedInitializerReleasesStoreAndPreservesOriginalError() {
        File file = new File(folder.getRoot(), "init.db");
        try (MVStore seed = MVStore.open(file.getAbsolutePath())) {
            seed.openMap("data").put(1, "original");
        }
        var failure = new IllegalStateException("initialization failed");
        List<MVStore> attempts = new ArrayList<>();
        assertSame(failure, assertThrows(IllegalStateException.class, () ->
            MVStoreUtils.open(file, "init", Function.identity(), store -> {
                attempts.add(store);
                throw failure;
            })));
        assertEquals(1, attempts.size());
        assertTrue(attempts.get(0).isClosed());
        assertArrayEquals(new File[]{file}, folder.getRoot().listFiles());
        try (MVStore reopened = MVStore.open(file.getAbsolutePath())) {
            assertEquals("original", reopened.openMap("data").get(1));
        }
    }

    @Test
    public void failedValueDecodePreservesQueueForTheNextOpen() {
        for (int shards : new int[]{1, 3}) {
            var builder = FileQueue.<Integer>builder()
                .path(folder.getRoot().toPath())
                .name("decode-" + shards)
                .option("concurrency", shards);
            FileQueue<Integer> queue = builder.build();
            try {
                queue.addAll(List.of(1, 2, 3));
            } finally {
                queue.close();
            }

            var failure = new IllegalStateException("decoder unavailable");
            AtomicBoolean first = new AtomicBoolean(true);
            builder.option("valueType", new ObjectDataType() {
                @Override
                public Object read(ByteBuffer buffer) {
                    if (first.getAndSet(false)) {
                        throw failure;
                    }
                    return super.read(buffer);
                }
            });
            MVStoreException error = assertThrows(MVStoreException.class, () -> builder.build().close());
            assertSame(failure, error.getCause());

            FileQueue<Integer> reopened = builder.build();
            try {
                List<Integer> values = new ArrayList<>();
                reopened.poll(4, values);
                assertEquals(List.of(1, 2, 3), values);
            } finally {
                reopened.close();
            }
        }
    }

    @Test
    public void configurationFailureDoesNotRecoverOrReplaceAHealthyFile() throws IOException {
        File file = new File(folder.getRoot(), "config.db");
        try (MVStore seed = MVStore.open(file.getAbsolutePath())) {
            seed.openMap("data").put(1, "original");
        }
        byte[] before = Files.readAllBytes(file.toPath());
        var failure = new IllegalArgumentException("bad configuration");
        AtomicBoolean first = new AtomicBoolean(true);
        assertSame(failure, assertThrows(IllegalArgumentException.class, () ->
            MVStoreUtils.open(file, "config", builder -> {
                assertTrue(first.getAndSet(false));
                throw failure;
            })));
        assertArrayEquals(before, Files.readAllBytes(file.toPath()));
        assertArrayEquals(new File[]{file}, folder.getRoot().listFiles());
    }

    @Test
    public void failedBackupDoesNotDeleteOrRecreateTheSource() throws IOException {
        File blocked = folder.newFile();
        File file = new File(folder.getRoot(), "damaged.db") {
            @Override
            public File getParentFile() {
                // Keep the source readable but make the backup destination invalid.
                return blocked;
            }
        };
        byte[] damaged = new byte[8192];
        Files.write(file.toPath(), damaged);
        List<MVStoreUtils.MVStoreOpening.Action> events = new ArrayList<>();
        MVStoreUtils.addHook((action, opening) -> {
            if (file.equals(opening.getFile())) {
                events.add(action);
            }
        });
        assertThrows(MVStoreException.class, () -> MVStoreUtils.open(file, "backup", Function.identity()));
        assertEquals(List.of(MVStoreUtils.MVStoreOpening.Action.recoverFail,
                             MVStoreUtils.MVStoreOpening.Action.backupFail), events);
        assertArrayEquals(damaged, Files.readAllBytes(file.toPath()));
    }

    @Test
    public void unrecoverableStoreIsBackedUpBeforeRebuilding() throws IOException {
        File file = folder.newFile();
        byte[] damaged = new byte[8192];
        Files.write(file.toPath(), damaged);
        AtomicReference<File> backup = new AtomicReference<>();
        MVStoreUtils.addHook((action, opening) -> {
            if (file.equals(opening.getFile()) && action == MVStoreUtils.MVStoreOpening.Action.backup) {
                backup.set(opening.getBackup());
            }
        });
        try (MVStore store = MVStoreUtils.open(file, "backup", Function.identity())) {
            assertNotNull(backup.get());
            assertArrayEquals(damaged, Files.readAllBytes(backup.get().toPath()));
            store.openMap("data").put(1, "new");
        }
        try (MVStore reopened = MVStore.open(file.getAbsolutePath())) {
            assertEquals("new", reopened.openMap("data").get(1));
        }
    }

    @Test
    public void queueCanReopenOnlyAfterOwnerCloses() {
        for (int shards : new int[]{1, 3}) {
            var builder = FileQueue.<Integer>builder()
                .path(folder.getRoot().toPath())
                .name("queue-" + shards)
                .option("concurrency", shards);
            FileQueue<Integer> owner = builder.build();
            try {
                owner.add(1);
                MVStoreException failure = assertThrows(MVStoreException.class, builder::build);
                assertEquals(DataUtils.ERROR_FILE_LOCKED, failure.getErrorCode());
                owner.add(2);
            } finally {
                owner.close();
            }

            FileQueue<Integer> reopened = builder.build();
            try {
                assertEquals(Integer.valueOf(1), reopened.poll());
                assertEquals(Integer.valueOf(2), reopened.poll());
                assertTrue(reopened.isEmpty());
            } finally {
                reopened.close();
            }
        }
    }
}
