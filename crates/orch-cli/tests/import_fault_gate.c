// Linux-only test interposer for the offline importer's file-handling faults. Like
// import_read_gate.c it adds no importer branch and no production environment hook:
// the test preloads it into one synthetic `orch import` child.
//
// Each switch is an environment variable; with none set every call passes through.
//   IMPORT_FAULT_FSYNC_SUFFIX  fsync() of a descriptor whose path ends with this
//                              fails with EIO (the data was already written).
//   IMPORT_FAULT_NOATIME       fcntl(F_SETFL) that asks for O_NOATIME fails with EPERM,
//                              which is what a descriptor the caller does not own gets.
//   IMPORT_FAULT_READ_SUFFIX   read() of a descriptor whose path ends with this is
//                              recorded (it is still performed).
//   IMPORT_FAULT_HIT           file that receives one byte per recorded or injected
//                              event, so the test can prove the fault really fired.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int (*next_fsync)(int);
static int (*next_fcntl)(int, int, ...);
static ssize_t (*next_read)(int, void *, size_t);

__attribute__((constructor)) static void initialize(void) {
    next_fsync = dlsym(RTLD_NEXT, "fsync");
    next_fcntl = dlsym(RTLD_NEXT, "fcntl");
    next_read = dlsym(RTLD_NEXT, "read");
}

static void hit(char tag) {
    const char *path = getenv("IMPORT_FAULT_HIT");
    if (!path) return;
    int saved = errno;
    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0600);
    if (fd >= 0) {
        if (write(fd, &tag, 1) < 0) { /* the marker is best effort */ }
        close(fd);
    }
    errno = saved;
}

static int path_ends_with(int fd, const char *suffix) {
    char link[64], path[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n <= 0) return 0;
    path[n] = 0;
    size_t length = strlen(suffix);
    return (size_t)n >= length && strcmp(path + n - length, suffix) == 0;
}

int fsync(int fd) {
    const char *suffix = getenv("IMPORT_FAULT_FSYNC_SUFFIX");
    if (suffix && path_ends_with(fd, suffix)) {
        hit('s');
        errno = EIO;
        return -1;
    }
    return next_fsync(fd);
}

// fcntl() takes a third argument whose type depends on the command, and a variadic
// argument may only be read with the type the caller passed. Commands that take no
// argument (F_GETFL, F_GETFD, ...) must not read one at all, integer commands (F_SETFL,
// F_SETFD, F_DUPFD, ...) are read and forwarded as int, and every other command takes
// a pointer (struct flock, struct f_owner_ex, uint64_t hints) and is forwarded as one.
static int fcntl_takes_no_argument(int cmd) {
    switch (cmd) {
    case F_GETFD:
    case F_GETFL:
    case F_GETOWN:
    case F_GETSIG:
    case F_GETLEASE:
    case F_GETPIPE_SZ:
    case F_GET_SEALS:
        return 1;
    default:
        return 0;
    }
}

static int fcntl_takes_int(int cmd) {
    switch (cmd) {
    case F_DUPFD:
    case F_DUPFD_CLOEXEC:
    case F_SETFD:
    case F_SETFL:
    case F_SETOWN:
    case F_SETSIG:
    case F_SETLEASE:
    case F_NOTIFY:
    case F_SETPIPE_SZ:
    case F_ADD_SEALS:
        return 1;
    default:
        return 0;
    }
}

int fcntl(int fd, int cmd, ...) {
    if (fcntl_takes_no_argument(cmd)) return next_fcntl(fd, cmd);
    va_list args;
    va_start(args, cmd);
    if (fcntl_takes_int(cmd)) {
        int arg = va_arg(args, int);
        va_end(args);
        if (cmd == F_SETFL && (arg & O_NOATIME) && getenv("IMPORT_FAULT_NOATIME")) {
            hit('n');
            errno = EPERM;
            return -1;
        }
        return next_fcntl(fd, cmd, arg);
    }
    void *arg = va_arg(args, void *);
    va_end(args);
    return next_fcntl(fd, cmd, arg);
}

ssize_t read(int fd, void *buf, size_t count) {
    const char *suffix = getenv("IMPORT_FAULT_READ_SUFFIX");
    if (suffix && path_ends_with(fd, suffix)) hit('r');
    return next_read(fd, buf, count);
}
