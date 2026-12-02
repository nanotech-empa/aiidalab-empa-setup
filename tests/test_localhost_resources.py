from empa_setup_utils.localhost_resources import localhost_defaults


def test_cgroup_v2_descendant_uses_parent_quota_and_child_memory(tmp_path, monkeypatch):
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "meminfo").write_text("MemTotal: 67108864 kB\n")
    root = tmp_path / "cgroup"
    leaf = root / "docker" / "app"
    leaf.mkdir(parents=True)
    (proc / "self/cgroup").write_text("0::/docker/app\n")
    (proc / "self/mountinfo").write_text(f"31 0 0:31 / {root} ro - cgroup2 cgroup rw\n")
    (root / "cpu.max").write_text("max 100000")
    (leaf.parent / "cpu.max").write_text("250000 100000")
    (leaf / "cpu.max").write_text("max 100000")
    (root / "memory.max").write_text(str(16 * 2**30))
    (leaf / "memory.max").write_text(str(5 * 2**29))
    monkeypatch.setattr("os.sched_getaffinity", lambda _: set(range(8)))
    assert localhost_defaults(proc) == {"local_default_mpi": "2", "local_memory_kib": "2621440"}
    (leaf.parent / "cpu.max").write_text("max 100000")
    assert localhost_defaults(proc)["local_default_mpi"] == "8"


def test_cgroup_v1_namespace_and_affinity(tmp_path, monkeypatch):
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "meminfo").write_text("MemTotal: 16777216 kB\n")
    mounts = []
    for controller in ("cpu", "memory"):
        root = tmp_path / controller
        root.mkdir()
        mounts.append(f"33 0 0:31 /docker/id {root} rw - cgroup cgroup rw,{controller}")
    (proc / "self/cgroup").write_text("5:cpu:/\n4:memory:/\n")
    (proc / "self/mountinfo").write_text("\n".join(mounts))
    (tmp_path / "cpu/cpu.cfs_quota_us").write_text("-1")
    (tmp_path / "cpu/cpu.cfs_period_us").write_text("100000")
    (tmp_path / "memory/memory.limit_in_bytes").write_text(str(7 * 2**30))
    monkeypatch.setattr("os.sched_getaffinity", lambda _: {2, 3})
    assert localhost_defaults(proc) == {"local_default_mpi": "2", "local_memory_kib": "7340032"}


def test_catalog_keeps_site_defaults(tmp_path, monkeypatch):
    from empa_setup_utils.configuration import load_config_bundle

    monkeypatch.setattr("empa_setup_utils.configuration.localhost_defaults", lambda: {
        "local_default_mpi": "8", "local_memory_kib": str(16 * 2**20),
    })
    path = tmp_path / "config.yml"
    path.write_text("variables: {local_default_mpi: '3', local_memory_kib: '1048576'}\n")
    assert load_config_bundle(path)["variables"] == {
        "local_default_mpi": "3", "local_memory_kib": str(16 * 2**20),
    }
