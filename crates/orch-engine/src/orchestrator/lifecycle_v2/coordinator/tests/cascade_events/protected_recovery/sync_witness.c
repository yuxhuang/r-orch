// Linux-only test interposer for the finish spool's physical cuts. It records
// the successful syncs, renames and unlinks under T13_SYNC_ROOT in T13_SYNC_LOG,
// one tab-separated line each, keeps a copy of every synced regular file beside
// the log, and with T13_KILL_BEFORE_SYNC set kills the process before it syncs a
// finish record (a scratch file under blobs/tmp that holds a JSON object).
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define JOINED (2 * PATH_MAX)
#define LINE (4 * PATH_MAX + 64)

static int fd_path(int fd, char *out, size_t size) {
    char link[64];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t length = readlink(link, out, size - 1);
    if (length <= 0) return 0;
    out[length] = 0;
    return 1;
}

static int watched(const char *path) {
    const char *root = getenv("T13_SYNC_ROOT");
    return root && strncmp(path, root, strlen(root)) == 0;
}

static void put(int fd, const char *bytes, size_t length) {
    while (length > 0) {
        ssize_t written = write(fd, bytes, length);
        if (written <= 0) _exit(70);
        bytes += written;
        length -= (size_t)written;
    }
}

static void note(const char *line) {
    const char *log = getenv("T13_SYNC_LOG");
    if (!log) return;
    int fd = open(log, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    if (fd < 0) _exit(70);
    put(fd, line, strlen(line));
    close(fd);
}

// Reopens the descriptor for reading: the writer's own may be write-only.
static int reopen(int fd) {
    char link[64];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    return open(link, O_RDONLY | O_CLOEXEC);
}

static int holds_a_record(int fd, const char *path) {
    if (!strstr(path, "/blobs/tmp/")) return 0;
    int from = reopen(fd);
    if (from < 0) _exit(70);
    char first = 0;
    ssize_t got = read(from, &first, 1);
    close(from);
    return got == 1 && first == '{';
}

static void keep(int fd, unsigned long long inode) {
    const char *log = getenv("T13_SYNC_LOG");
    if (!log) return;
    char name[JOINED];
    snprintf(name, sizeof name, "%.*s.%llu", PATH_MAX, log, inode);
    int from = reopen(fd);
    int to = open(name, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (from < 0 || to < 0) _exit(70);
    char buffer[4096];
    ssize_t got;
    while ((got = read(from, buffer, sizeof buffer)) > 0) put(to, buffer, (size_t)got);
    if (got < 0) _exit(70);
    close(from);
    close(to);
}

static int synced(int fd, const char *symbol) {
    int (*next)(int) = (int (*)(int))dlsym(RTLD_NEXT, symbol);
    char path[PATH_MAX], line[LINE];
    struct stat status;
    int ours = fd_path(fd, path, sizeof path) && watched(path) && fstat(fd, &status) == 0;
    int regular = ours && S_ISREG(status.st_mode);
    if (regular && getenv("T13_KILL_BEFORE_SYNC") && holds_a_record(fd, path)) {
        snprintf(line, sizeof line, "killed-before-sync\t%s\n", path);
        note(line);
        raise(SIGKILL);
    }
    int result = next(fd);
    if (result == 0 && ours) {
        int saved = errno;
        unsigned long long inode = (unsigned long long)status.st_ino;
        if (regular) keep(fd, inode);
        snprintf(line, sizeof line, "%s\t%s\t%llu\n", regular ? "sync-file" : "sync-dir", path,
                 inode);
        note(line);
        errno = saved;
    }
    return result;
}

int fsync(int fd) { return synced(fd, "fsync"); }

int fdatasync(int fd) { return synced(fd, "fdatasync"); }

static int join(int dir, const char *name, char *out, size_t size) {
    char base[PATH_MAX];
    if (name[0] == '/') {
        snprintf(out, size, "%.*s", PATH_MAX, name);
        return 1;
    }
    if (!fd_path(dir, base, sizeof base)) return 0;
    snprintf(out, size, "%s/%.*s", base, NAME_MAX, name);
    return 1;
}

int renameat(int from_dir, const char *from, int to_dir, const char *to) {
    int (*next)(int, const char *, int, const char *) =
        (int (*)(int, const char *, int, const char *))dlsym(RTLD_NEXT, "renameat");
    char old[JOINED], new[JOINED], line[LINE];
    int known = join(from_dir, from, old, sizeof old) && join(to_dir, to, new, sizeof new);
    int result = next(from_dir, from, to_dir, to);
    if (result == 0 && known && watched(new)) {
        snprintf(line, sizeof line, "rename\t%s\t%s\n", old, new);
        note(line);
    }
    return result;
}

int unlinkat(int dir, const char *name, int flags) {
    int (*next)(int, const char *, int) =
        (int (*)(int, const char *, int))dlsym(RTLD_NEXT, "unlinkat");
    char path[JOINED], line[LINE];
    int known = join(dir, name, path, sizeof path);
    int result = next(dir, name, flags);
    if (result == 0 && known && watched(path)) {
        snprintf(line, sizeof line, "unlink\t%s\n", path);
        note(line);
    }
    return result;
}
