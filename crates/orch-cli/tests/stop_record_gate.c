// Linux-only test interposer that holds one synthetic daemon at the publication
// of its stop record (R139): the renameat() of `events-at-stop.tmp-*` onto
// `events-at-stop`. Like import_fault_gate.c it adds no product branch and no
// production hook: a test preloads it into its own daemon.
//
// With either variable unset every call passes through.
//   STOP_GATE_DIR   folder for the two marker files. `gate-reached` is created
//                   when the publication arrives; the call then waits until the
//                   test creates `gate-release`, or at most 30 s.
//   STOP_GATE_SIDE  "before": wait before the rename is made.
//                   "after":  wait after the rename has succeeded.
//                   "both":   wait before it, then again after it. The second
//                   wait uses `gate-reached-after` and `gate-release-after`.
// Only the first publication that finds no `gate-reached` is held.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int (*next_renameat)(int, const char *, int, const char *);

__attribute__((constructor)) static void initialize(void) {
    next_renameat = dlsym(RTLD_NEXT, "renameat");
}

static void hold(const char *dir, const char *suffix) {
    char reached[PATH_MAX], release[PATH_MAX];
    snprintf(reached, sizeof reached, "%s/gate-reached%s", dir, suffix);
    snprintf(release, sizeof release, "%s/gate-release%s", dir, suffix);
    int fd = open(reached, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) return;
    close(fd);
    const struct timespec step = {0, 5 * 1000 * 1000};
    for (int turn = 0; turn < 6000 && access(release, F_OK) != 0; turn++) nanosleep(&step, NULL);
}

static int publishes_the_record(const char *from, const char *to) {
    static const char scratch[] = "events-at-stop.tmp-";
    return strcmp(to, "events-at-stop") == 0 && strncmp(from, scratch, sizeof scratch - 1) == 0;
}

int renameat(int from_dir, const char *from, int to_dir, const char *to) {
    const char *dir = getenv("STOP_GATE_DIR");
    const char *side = getenv("STOP_GATE_SIDE");
    if (!dir || !side || !publishes_the_record(from, to))
        return next_renameat(from_dir, from, to_dir, to);
    int both = strcmp(side, "both") == 0;
    if (both || strcmp(side, "before") == 0) hold(dir, "");
    int result = next_renameat(from_dir, from, to_dir, to);
    int saved = errno;
    if (result == 0 && (both || strcmp(side, "after") == 0)) hold(dir, both ? "-after" : "");
    errno = saved;
    return result;
}
