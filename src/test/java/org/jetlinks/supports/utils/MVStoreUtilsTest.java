package org.jetlinks.supports.utils;

import org.h2.mvstore.DataUtils;
import org.h2.mvstore.MVStore;
import org.h2.mvstore.MVStoreException;
import org.jetlinks.core.cache.FileQueue;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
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
    public void lockConflictDuringRecoveryDoesNotReplaceTheFile() {
        File file = new File(folder.getRoot(), "retry.db");
        try (MVStore seed = MVStore.open(file.getAbsolutePath())) {
            seed.openMap("data").put(1, "original");
        }
        AtomicBoolean first = new AtomicBoolean(true);
        AtomicReference<MVStore> owner = new AtomicReference<>();
        try {
            MVStoreException failure = assertThrows(MVStoreException.class, () ->
                MVStoreUtils.open(file, "retry", builder -> {
                    if (first.getAndSet(false)) {
                        throw new IllegalStateException("trigger recovery");
                    }
                    owner.set(MVStore.open(file.getAbsolutePath()));
                    return builder;
                }));
            assertEquals(DataUtils.ERROR_FILE_LOCKED, failure.getErrorCode());
            assertArrayEquals(new File[]{file}, folder.getRoot().listFiles());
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
