package org.jetlinks.supports.utils;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.h2.mvstore.*;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

@Slf4j
public class MVStoreUtils {

    private static final List<MVStoreOpening.Hook> hooks = new CopyOnWriteArrayList<>();

    public static void addHook(MVStoreOpening.Hook hook) {
        hooks.add(hook);
    }

    /**
     * 仅对明确的文件损坏尝试恢复。文件被占用或备份失败时保留原文件并向调用方抛出异常。
     */
    public static MVStore open(File file,
                               String operationName,
                               Function<MVStore.Builder, MVStore.Builder> customizer) {
        return new MVStoreOpeningImpl(file, operationName, customizer).open();
    }

    /**
     * 初始化成功后由调用方管理存储。初始化失败时释放本次打开的实例并传播原异常，不重放回调。
     */
    public static <T> T open(File file,
                             String operationName,
                             Function<MVStore.Builder, MVStore.Builder> customizer,
                             Function<MVStore, T> handler) {
        return new MVStoreOpeningImpl(file, operationName, customizer).open(handler);
    }


    public static <K, V> MVMap<K, V> openMap(MVStore store,
                                             String name,
                                             MVMap.MapBuilder<MVMap<K, V>, K, V> builder) {
        try {
            return store.openMap(name, builder);
        } catch (Throwable error) {
            store.removeMap(name);
            log.warn("Open MVStore Map[{}] error,Maybe the file [{}] is broken?",
                     name,
                     store.getFileStore().getFileName(),
                     error);
            return store.openMap(name, builder);
        }
    }

    public interface MVStoreOpening {
        File getFile();

        String getOperation();

        File getBackup();

        Throwable getError();

        interface Hook {

            void on(Action action, MVStoreOpening opening);

        }

        enum Action {
            success,
            recoverFail,
            backup,
            backupFail
        }
    }

    @Getter
    @RequiredArgsConstructor
    private static class MVStoreOpeningImpl implements MVStoreOpening {
        private final File file;
        private final String operation;
        private final Function<MVStore.Builder, MVStore.Builder> customizer;
        private File backup;
        private Throwable error;

        private void fireEvent(Action action) {
            if (!hooks.isEmpty()) {
                for (Hook hook : hooks) {
                    hook.on(action, this);
                }
            }
        }

        public MVStore open() {
            return open(Function.identity());
        }

        public <T> T open(Function<MVStore, T> handler) {
            if (!file.getParentFile().exists()) {
                boolean ignore = file.getParentFile().mkdirs();
            }
            MVStore store = openStore();
            try {
                T res = handler.apply(store);
                fireEvent(Action.success);
                return res;
            } catch (Throwable failure) {
                // The caller has not taken ownership. Do not commit a partially initialized store.
                try {
                    store.closeImmediately();
                } catch (Throwable closeError) {
                    failure.addSuppressed(closeError);
                }
                throw failure;
            }
        }

        private MVStore openStore() {
            MVStore.Builder builder = builder();
            try {
                return builder.open();
            } catch (MVStoreException failure) {
                if (!isCorrupt(failure) || !file.exists()) {
                    throw failure;
                }
                return tryRecovery(failure);
            }
        }

        private static boolean isCorrupt(MVStoreException failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof MVStoreException ex && ex.getErrorCode() == DataUtils.ERROR_FILE_LOCKED) {
                    return false;
                }
            }
            return switch (failure.getErrorCode()) {
                case DataUtils.ERROR_FILE_CORRUPT, DataUtils.ERROR_CHUNK_NOT_FOUND, DataUtils.ERROR_BLOCK_NOT_FOUND -> true;
                default -> false;
            };
        }

        private MVStore tryRecovery(MVStoreException reason) {
            try {
                log.warn("try recovery mvstore:{}", file);
                MVStoreTool.compactCleanUp(file.getAbsolutePath());
                MVStoreTool.compact(file.getAbsolutePath(), false);
                return builder().open();
            } catch (MVStoreException err) {
                err.addSuppressed(reason);
                if (!isCorrupt(err)) {
                    throw err;
                }
                this.error = err;
                fireEvent(Action.recoverFail);
                File destination = new File(file.getParentFile(), file.getName() + ".backup." + LocalDateTime
                    .now()
                    .format(DateTimeFormatter.ofPattern("yyyy-MM-dd-HH-mm-ss")));
                try {
                    Files.move(file.toPath(), destination.toPath());
                } catch (IOException | RuntimeException moveError) {
                    err.addSuppressed(moveError);
                    this.error = moveError;
                    fireEvent(Action.backupFail);
                    throw err;
                }
                backup = destination;
                error = null;
                fireEvent(Action.backup);
                return builder().open();
            }
        }

        private MVStore.Builder builder() {
            MVStore.Builder builder = new MVStore.Builder()
                .fileName(file.getAbsolutePath())
                //64MB
                .autoCommitBufferSize(64 * 1024)
                .keysPerPage(1024)
                .cacheSize(64);
            return customizer.apply(builder);
        }
    }

}
