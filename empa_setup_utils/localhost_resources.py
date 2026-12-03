"""CPU and memory available to the Linux process running the localhost jobs."""

import os
from pathlib import Path


def _read(path):
    try:
        return path.read_text().strip()
    except OSError:
        return ""


def _cgroup_directories(proc):
    """Visit the process cgroup and visible ancestors on v1 and v2 mounts."""
    groups = {}
    for line in _read(proc / "self/cgroup").splitlines():
        _, controllers, path = line.split(":", 2)
        groups.update((controller, Path(path)) for controller in controllers.split(","))
    for line in _read(proc / "self/mountinfo").splitlines():
        mount, _, fs = line.partition(" - ")
        fields = fs.split()
        if not fields or fields[0] not in {"cgroup", "cgroup2"}:
            continue
        root, mountpoint = (Path(value.replace(r"\040", " ")) for value in mount.split()[3:5])
        controllers = {""} if fields[0] == "cgroup2" else set(fields[2].split(",")) & {"cpu", "memory"}
        for controller in controllers & groups.keys():
            member = groups[controller]
            # Inside a cgroup namespace membership may be relative to the mount root.
            relative = member.relative_to(root) if member.is_relative_to(root) else member.relative_to("/")
            directory = mountpoint / relative
            if ".." in relative.parts or not directory.is_dir():
                directory = mountpoint
            while True:
                yield controller, directory
                if directory == mountpoint:
                    break
                directory = directory.parent


def localhost_defaults(proc=Path("/proc")):
    try:
        cpus = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        cpus = os.cpu_count() or 1
    memory = []
    for line in _read(proc / "meminfo").splitlines():
        if line.startswith("MemTotal:"):
            memory.append(int(line.split()[1]) * 1024)
            break
    for controller, directory in _cgroup_directories(proc):
        if controller in {"", "cpu"}:
            if controller:
                quota = [_read(directory / name) for name in ("cpu.cfs_quota_us", "cpu.cfs_period_us")]
            else:
                quota = _read(directory / "cpu.max").split()
            if len(quota) == 2 and all(n.isdecimal() and int(n) > 0 for n in quota):
                cpus = min(cpus, max(1, int(quota[0]) // int(quota[1])))
        if controller in {"", "memory"}:
            limit = _read(directory / ("memory.max" if not controller else "memory.limit_in_bytes"))
            if limit.isdecimal() and 0 < int(limit) < 2**60:
                memory.append(int(limit))
    result = {"local_default_mpi": str(max(1, cpus))}
    if memory:
        # Round the suggestion down to a quarter GiB, keeping fractional limits
        # on small containers. User-entered values are converted separately.
        kib = min(memory) // 1024
        quarter_gib = 256 * 1024
        result["local_memory_kib"] = str(kib - kib % quarter_gib if kib >= quarter_gib else max(1, kib))
    return result
