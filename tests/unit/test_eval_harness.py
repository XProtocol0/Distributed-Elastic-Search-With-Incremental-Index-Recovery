"""Docker benchmark harness: containers never leave files the host user can't delete."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "eval"))
import harness  # noqa: E402


def test_containers_run_as_the_host_user(tmp_path: Path) -> None:
    cluster = harness.DockerCluster(tmp_path, num_shards=2, replicas_per_shard=1)
    compose = cluster.compose_file.read_text()
    expected = f'    user: "{os.getuid()}:{os.getgid()}"'
    assert compose.count(expected) == len(cluster.roles)


def test_copy_dir_container_runs_as_the_host_user(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(harness.subprocess, "run", lambda args, **_: calls.append(args))
    cluster = harness.DockerCluster(tmp_path, num_shards=1, replicas_per_shard=1)
    cluster.copy_dir(cluster.data_dir / "a", cluster.data_dir / "b")
    (args,) = calls
    assert args[args.index("--user") + 1] == harness.HOST_USER


def test_make_cluster_removes_previous_runs(tmp_path: Path) -> None:
    first = harness.make_cluster("process", tmp_path, 1, 1)
    (first.data_dir / "state.db").parent.mkdir(parents=True, exist_ok=True)
    (first.data_dir / "state.db").write_text("x")
    second = harness.make_cluster("process", tmp_path, 1, 1)
    assert [p.name for p in tmp_path.glob("cluster-*")] == [second.data_dir.parent.name]


def test_undeletable_leftovers_are_removed_through_a_container(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Root-owned files from older Docker runs: host rmtree fails, a root container deletes them."""
    old = tmp_path / "cluster-old"
    old.mkdir()
    calls: list[list[str]] = []

    def denied(path, *args, **kwargs):
        raise PermissionError(13, "Permission denied", str(path))

    def fake_run(args, **kwargs):
        calls.append(args)
        if args[:2] == ["docker", "run"]:
            os.rmdir(old)  # what the container does
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(harness.shutil, "rmtree", denied)
    monkeypatch.setattr(harness.subprocess, "run", fake_run)
    monkeypatch.setattr(harness, "_image_built", True)
    harness.remove_tree(old, "docker")
    assert not old.exists()
    assert calls == [["docker", "run", "--rm", "-v", f"{tmp_path}:/w", "dsearch:latest", "rm", "-rf", "/w/cluster-old"]]

    old.mkdir()
    with pytest.raises(PermissionError):  # the process backend never needs root to clean up
        harness.remove_tree(old, "process")
