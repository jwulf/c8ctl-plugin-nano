#!/usr/bin/env python3
# Issue #630: a real (Landlock) stand-in for the agent sandbox, used by git-version-matrix.test.mjs.
# The command and all its descendants may read everything and write only below the given directories;
# every TCP connect is refused. Unix sockets (the broker) still work.
#
#   landlock-exec.py --probe                 exit 0 when file and TCP rules are supported (ABI >= 4)
#   landlock-exec.py DIR[:DIR...] CMD ARGS   confine, then exec CMD
import ctypes, os, sys

SYS_CREATE, SYS_ADD_RULE, SYS_RESTRICT = 444, 445, 446  # same on x86_64 and aarch64
READ = (1 << 0) | (1 << 2) | (1 << 3)  # execute, read file, read dir
ALL_FS = (1 << 15) - 1  # ABI 3: every right up to TRUNCATE
FILE_RIGHTS = (1 << 0) | (1 << 1) | (1 << 2) | (1 << 14)
CONNECT_TCP = 2

libc = ctypes.CDLL(None, use_errno=True)
libc.syscall.restype = ctypes.c_long


class Ruleset(ctypes.Structure):
    _fields_ = [('fs', ctypes.c_uint64), ('net', ctypes.c_uint64)]


class PathBeneath(ctypes.Structure):
    _fields_ = [('allowed', ctypes.c_uint64), ('parent_fd', ctypes.c_int32)]


def check(ret, what):
    if ret < 0:
        raise OSError(ctypes.get_errno(), what)
    return ret


def allow(ruleset, path, rights):
    fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
    rule = PathBeneath(rights if os.path.isdir(path) else rights & FILE_RIGHTS, fd)
    check(libc.syscall(SYS_ADD_RULE, ctypes.c_int(ruleset), ctypes.c_int(1), ctypes.byref(rule), ctypes.c_uint32(0)), 'landlock_add_rule')
    os.close(fd)


def main(argv):
    if argv[:1] == ['--probe']:
        return 0 if libc.syscall(SYS_CREATE, None, ctypes.c_size_t(0), ctypes.c_uint32(1)) >= 4 else 1
    attr = Ruleset(ALL_FS, CONNECT_TCP)
    ruleset = check(libc.syscall(SYS_CREATE, ctypes.byref(attr), ctypes.c_size_t(ctypes.sizeof(attr)), ctypes.c_uint32(0)), 'landlock_create_ruleset')
    allow(ruleset, '/', READ)
    allow(ruleset, '/dev/null', ALL_FS)
    for d in argv[0].split(':'):
        allow(ruleset, d, ALL_FS)
    check(libc.prctl(38, 1, 0, 0, 0), 'prctl(NO_NEW_PRIVS)')
    check(libc.syscall(SYS_RESTRICT, ctypes.c_int(ruleset), ctypes.c_uint32(0)), 'landlock_restrict_self')
    os.execvp(argv[1], argv[1:])


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
