#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#if !defined(__APPLE__) || !defined(__aarch64__)
#error "The benchmark's syscall interposer requires arm64 Darwin."
#endif
_Static_assert(F_FULLFSYNC == 51, "Update the AArch64 trampoline.");

enum { FSYNC, FULLSYNC, DIRECTORY_FSYNC, DIRECTORY_FULLSYNC, MATCHED_FSYNC, MATCHED_FULLSYNC,
       WAL_OPENAT, WAL_CLOSE, WAL_WRITE, WAL_LSEEK,
       COUNT };
static _Atomic uint64_t *counters;
static const char *path_filter;
static const char *path_suffix;
static int wal_io;
static _Atomic unsigned char wal_fd[16384];

__attribute__((constructor)) static void start_counter(void) {
    const char *directory = getenv("BENCH_SYNC_DIR");
    if (directory == NULL) return;
    path_filter = getenv("BENCH_SYNC_PATH");
    path_suffix = getenv("BENCH_SYNC_SUFFIX");
    wal_io = getenv("BENCH_WAL_IO") != NULL;
    char name[2048];
    int n = snprintf(name, sizeof name, "%s/%ld.bin", directory, (long)getpid());
    if (n <= 0 || (size_t)n >= sizeof name) _exit(70);
    int file = open(name, O_RDWR | O_CREAT | O_EXCL, 0600);
    if (file < 0 || ftruncate(file, COUNT * sizeof(uint64_t)) < 0) _exit(70);
    void *memory = mmap(NULL, COUNT * sizeof(uint64_t), PROT_READ | PROT_WRITE, MAP_SHARED, file, 0);
    if (memory == MAP_FAILED) _exit(70);
    close(file);
    counters = memory;
}

static void counted_call(int fd, int operation) {
    if (counters == NULL) return;
    atomic_fetch_add_explicit(&counters[operation], 1, memory_order_relaxed);
    struct stat status;
    if (fstat(fd, &status) == 0 && S_ISDIR(status.st_mode)) {
        atomic_fetch_add_explicit(&counters[DIRECTORY_FSYNC + operation], 1, memory_order_relaxed);
    }
    char path[PATH_MAX];
    if (path_filter != NULL && fcntl(fd, F_GETPATH, path) == 0 &&
        strstr(path, path_filter) != NULL) {
        if (path_suffix != NULL) {
            size_t path_length = strlen(path), suffix_length = strlen(path_suffix);
            if (path_length < suffix_length ||
                strcmp(path + path_length - suffix_length, path_suffix) != 0) return;
        }
        atomic_fetch_add_explicit(&counters[MATCHED_FSYNC + operation], 1, memory_order_relaxed);
    }
}

static int tracked_fsync(int fd) {
    counted_call(fd, FSYNC);
    return fsync(fd);
}

static int tracked_openat(int directory, const char *path, int flags, ...) {
    int fd;
    if (flags & O_CREAT) {
        va_list args;
        va_start(args, flags);
        int mode = va_arg(args, int);
        va_end(args);
        fd = openat(directory, path, flags, mode);
    } else {
        fd = openat(directory, path, flags);
    }
    if (wal_io && counters != NULL && fd >= 0 &&
        (strcmp(path, "bloom.wal") == 0 || strncmp(path, "bloom.wal.", 10) == 0)) {
        if ((unsigned)fd >= sizeof wal_fd) _exit(70);
        atomic_store_explicit(&wal_fd[fd], 1, memory_order_relaxed);
        atomic_fetch_add_explicit(&counters[WAL_OPENAT], 1, memory_order_relaxed);
    }
    return fd;
}

static int is_wal_fd(int fd) {
    return wal_io && counters != NULL && (unsigned)fd < sizeof wal_fd &&
           atomic_load_explicit(&wal_fd[fd], memory_order_relaxed);
}

static int tracked_close(int fd) {
    if (is_wal_fd(fd)) {
        atomic_store_explicit(&wal_fd[fd], 0, memory_order_relaxed);
        atomic_fetch_add_explicit(&counters[WAL_CLOSE], 1, memory_order_relaxed);
    }
    return close(fd);
}

static ssize_t tracked_write(int fd, const void *buffer, size_t size) {
    if (is_wal_fd(fd)) atomic_fetch_add_explicit(&counters[WAL_WRITE], 1, memory_order_relaxed);
    return write(fd, buffer, size);
}

static off_t tracked_lseek(int fd, off_t from, int whence) {
    if (is_wal_fd(fd)) atomic_fetch_add_explicit(&counters[WAL_LSEEK], 1, memory_order_relaxed);
    return lseek(fd, from, whence);
}

__attribute__((used, visibility("hidden"))) int tracked_full_sync(int fd, int command) {
    counted_call(fd, FULLSYNC);
    return fcntl(fd, command);
}

/*
 * Nonmatching calls tail-branch to the original fcntl with their exact
 * registers and variadic stack intact. F_FULLFSYNC takes no third argument.
 */
extern int tracked_fcntl(int, int, ...);
__asm__(".text\n"
        ".globl _tracked_fcntl\n"
        "_tracked_fcntl:\n"
        "cmp w1, #51\n"
        "b.ne 1f\n"
        "b _tracked_full_sync\n"
        "1: b _fcntl\n");

#define INTERPOSE(replacement, original) \
    __attribute__((used, section("__DATA,__interpose"))) \
    static const struct { const void *replacement_address; const void *original_address; } \
        interpose_##original = { (const void *)(replacement), (const void *)(original) }

INTERPOSE(tracked_fsync, fsync);
INTERPOSE(tracked_fcntl, fcntl);
INTERPOSE(tracked_openat, openat);
INTERPOSE(tracked_close, close);
INTERPOSE(tracked_write, write);
INTERPOSE(tracked_lseek, lseek);
