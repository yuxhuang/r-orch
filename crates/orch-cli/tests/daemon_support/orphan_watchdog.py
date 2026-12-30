"""Linux test-fixture backstop; invoked with python -I -S, never installed.

The parent alone holds stdin's write end (CLOEXEC). EOF covers SIGKILL without
polling a reusable parent PID. No process is selected by name, arguments or
environment: require an allowed executable inode AND a working directory inside
the fixture's private folders. pidfds pin that process across the final identity
check and signal. Another executable working there is reported, never signalled.
"""
import os
import select
import shutil
import signal
import stat
import sys
import time


def identity(path):
    info = os.stat(path)
    return info.st_dev, info.st_ino


root, short, *executables = sys.argv[1:]
directories = [(path, identity(path)) for path in (root, short)]
allowed = {identity(path) for path in executables}
# Resolved now: the folders may be gone by the time the owner is.
private = [os.path.realpath(path) for path in (root, short)]
unproven = set()


def inside(pid):
    try:
        # A removed working directory reads as "... (deleted)" and still counts.
        cwd = os.readlink(f"/proc/{pid}/cwd").removesuffix(" (deleted)")
    except OSError:
        return False
    return any(cwd == path or cwd.startswith(path + "/") for path in private)


def owned(pid):
    if not inside(pid):
        return False
    try:
        if identity(f"/proc/{pid}/exe") in allowed:
            return True
        unproven.add(int(pid))
    except (OSError, ValueError):
        pass
    return False


# Refuse the fixture before launching anything if this kernel lacks pidfds.
probe = os.pidfd_open(os.getpid())
signal.pidfd_send_signal(probe, 0)
os.close(probe)
print("ready", flush=True)
while os.read(0, 1):
    pass

deadline = time.monotonic() + 5
while time.monotonic() < deadline:
    victims = []
    # /proc is local kernel metadata; bound both entries and per-entry bytes.
    with os.scandir("/proc") as entries:
        for index, entry in enumerate(entries):
            if index >= 100000 or time.monotonic() >= deadline:
                break
            if not entry.name.isdecimal() or not owned(entry.name):
                continue
            fd = None
            try:
                fd = os.pidfd_open(int(entry.name))
                # PID reuse before open must not admit another executable/folder.
                if owned(entry.name):
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
                    victims.append(fd)
                else:
                    os.close(fd)
            except (OSError, ValueError):
                if fd is not None and fd not in victims:
                    os.close(fd)
    if not victims:
        break
    for fd in victims:
        select.select([fd], [], [], max(0, deadline - time.monotonic()))
        os.close(fd)

for pid in sorted(unproven):
    if inside(pid):
        try:
            print(f"watchdog: pid {pid} left running, ownership not proven",
                  file=sys.stderr, flush=True)
        except OSError:
            pass

# Do not remove a replacement path or follow a symlink at an owned root.
# shutil.rmtree uses its descriptor-relative symlink-safe implementation here.
assert shutil.rmtree.avoids_symlink_attacks
for path, expected in directories:
    try:
        info = os.lstat(path)
        if stat.S_ISDIR(info.st_mode) and (info.st_dev, info.st_ino) == expected:
            shutil.rmtree(path)
    except FileNotFoundError:
        pass
