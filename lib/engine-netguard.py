#!/usr/bin/env python3
# Issue #765: kernel-level engine isolation for agent jobs. Applies a Landlock
# (Linux >= 6.7, ABI >= 4) TCP-connect policy that refuses the host engine
# ports from NANO_ENGINE_GUARD ({"ports": [...]}) and then execs the command.
# The policy is inherited by every descendant (curl, Java, Go, ...), not only
# Node processes. Ports are refused on every address. Other TCP ports, UDP and
# unix sockets are untouched.
#
#   engine-netguard.py --probe          exit 0 when Landlock TCP rules work
#   engine-netguard.py CMD [ARGS...]    apply NANO_ENGINE_GUARD, exec CMD
import ctypes, json, os, sys

SYS_CREATE, SYS_ADD_RULE, SYS_RESTRICT = 444, 445, 446  # same on x86_64 and aarch64
RULE_PATH_BENEATH = 1
RULE_NET_PORT = 2
ACCESS_FS_REFER = 1 << 13
ACCESS_NET_CONNECT_TCP = 2
PR_SET_NO_NEW_PRIVS = 38
SHARED_PORTS = {80, 443}

libc = ctypes.CDLL(None, use_errno=True)
libc.syscall.restype = ctypes.c_long


class RulesetAttr(ctypes.Structure):
    _fields_ = [('fs', ctypes.c_uint64), ('net', ctypes.c_uint64)]


class PathBeneathAttr(ctypes.Structure):
    # The kernel struct is packed (12 bytes) and read by pointer; the natural
    # layout only adds trailing padding, so no _pack_ (deprecated in 3.14+).
    _fields_ = [('allowed', ctypes.c_uint64), ('parent_fd', ctypes.c_int32)]


class NetPortAttr(ctypes.Structure):
    _fields_ = [('allowed', ctypes.c_uint64), ('port', ctypes.c_uint64)]


def abi():
    return libc.syscall(SYS_CREATE, None, ctypes.c_size_t(0), ctypes.c_uint32(1))


def restrict(blocked):
    # Issue #785: Landlock denies LANDLOCK_ACCESS_FS_REFER (moving/linking a
    # file into another directory) in every layer that does not handle AND
    # allow it. A network-only layer is harmless alone (no layer has fs rules),
    # but once the harness stacks its own filesystem sandbox, this layer would
    # count as denying REFER and cross-directory renames fail with EXDEV (rustc).
    # So this network guard handles REFER and grants it on '/': it then has no
    # effect on files and the harness's own sandbox decides.
    attr = RulesetAttr(ACCESS_FS_REFER, ACCESS_NET_CONNECT_TCP)
    fd = libc.syscall(SYS_CREATE, ctypes.byref(attr), ctypes.c_size_t(ctypes.sizeof(attr)), ctypes.c_uint32(0))
    if fd < 0:
        raise OSError(ctypes.get_errno(), 'landlock_create_ruleset')
    root = os.open('/', os.O_PATH | os.O_CLOEXEC)
    try:
        prule = PathBeneathAttr(ACCESS_FS_REFER, root)
        if libc.syscall(SYS_ADD_RULE, ctypes.c_int(fd), ctypes.c_int(RULE_PATH_BENEATH), ctypes.byref(prule), ctypes.c_uint32(0)) != 0:
            raise OSError(ctypes.get_errno(), 'landlock_add_rule(path)')
    finally:
        os.close(root)
    rule = NetPortAttr(ACCESS_NET_CONNECT_TCP, 0)
    for port in range(65536):
        if port in blocked:
            continue
        rule.port = port
        if libc.syscall(SYS_ADD_RULE, ctypes.c_int(fd), ctypes.c_int(RULE_NET_PORT), ctypes.byref(rule), ctypes.c_uint32(0)) != 0:
            raise OSError(ctypes.get_errno(), 'landlock_add_rule')
    if libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'prctl(NO_NEW_PRIVS)')
    if libc.syscall(SYS_RESTRICT, ctypes.c_int(fd), ctypes.c_uint32(0)) != 0:
        raise OSError(ctypes.get_errno(), 'landlock_restrict_self')
    os.close(fd)


def ports_from_env():
    try:
        p = json.loads(os.environ.get('NANO_ENGINE_GUARD') or '{}').get('ports') or []
    except ValueError:
        return set()
    # Port-wide (every address) rules cannot be address-aware, so shared web
    # ports are never kernel-blocked: that would cut model-provider HTTPS too.
    return {int(x) for x in p if isinstance(x, int) and 0 < x < 65536 and x not in SHARED_PORTS}


def main(argv):
    if argv[:1] == ['--probe']:
        print(sys.executable)
        return 0 if abi() >= 4 else 1
    if not argv:
        sys.stderr.write('engine-netguard: no command\n')
        return 2
    blocked = ports_from_env()
    if blocked:
        try:
            restrict(blocked)
        except OSError as e:
            # Fail open (the Node preload still guards Node clients).
            sys.stderr.write('engine-netguard: kernel guard not applied: %s\n' % e)
    try:
        os.execvp(argv[0], argv)
    except OSError as e:
        sys.stderr.write('engine-netguard: exec %s: %s\n' % (argv[0], e))
        return 127


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
