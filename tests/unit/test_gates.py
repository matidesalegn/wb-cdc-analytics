"""The DAG's quality gates, run against stand-in databases.

Each test plants one fault and asserts that the gate refuses it. The faults here are the
quiet ones: a warehouse with too many rows, and a replication slot that looks healthy
because it is dead.
"""

from __future__ import annotations

import re
from contextlib import nullcontext

import pytest
import yaml

from dags.utils import gates
from ingest.settings import REPO_ROOT


class FakePostgres:
    """Answers every query with the same rows."""

    def __init__(self, rows: list[tuple]) -> None:
        self._rows = rows

    def __enter__(self) -> FakePostgres:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def cursor(self) -> nullcontext[FakePostgres]:
        return nullcontext(self)

    def execute(self, _query: str) -> None:
        return None

    def fetchone(self) -> tuple:
        return self._rows[0]

    def fetchall(self) -> list[tuple]:
        return self._rows


class FakeClickHouse:
    """Returns one count per query, repeating the last."""

    def __init__(self, *counts: int) -> None:
        self._counts = list(counts)

    def query(self, _query: str) -> FakeClickHouse:
        count = self._counts.pop(0) if len(self._counts) > 1 else self._counts[0]
        self.result_rows = [(count,)]
        return self

    def close(self) -> None:
        return None


def parity(monkeypatch: pytest.MonkeyPatch, source: int, *warehouse: int) -> dict:
    monkeypatch.setattr(gates, "_postgres", lambda: FakePostgres([(source,)]))
    monkeypatch.setattr(gates, "_clickhouse", lambda: FakeClickHouse(*warehouse))
    return gates.gate_cdc_parity(timeout_seconds=0.05, poll_seconds=0.001)


def test_parity_waits_until_the_counts_match(monkeypatch):
    assert parity(monkeypatch, 2970, 0, 1500, 2970) == {"expected": 2970, "landed": 2970}


@pytest.mark.parametrize("landed", [2969, 2971], ids=["one row short", "one deleted row left"])
def test_parity_refuses_any_difference(monkeypatch, landed):
    with pytest.raises(gates.GateFailed, match=f"ClickHouse has {landed}"):
        parity(monkeypatch, 2970, landed)


def test_parity_follows_a_source_that_changes_while_it_waits(monkeypatch):
    # The warehouse passes 2970 between two polls and settles on the source's new count.
    source = iter([2970] + [2971] * 1000)
    monkeypatch.setattr(gates, "_postgres", lambda: FakePostgres([(next(source),)]))
    monkeypatch.setattr(gates, "_clickhouse", lambda: FakeClickHouse(2969, 2971))
    result = gates.gate_cdc_parity(timeout_seconds=0.05, poll_seconds=0.001)
    assert result == {"expected": 2971, "landed": 2971}


def test_a_working_slot_passes(monkeypatch):
    slot = ("wb_cdc_slot", True, 4096, "reserved")
    monkeypatch.setattr(gates, "_postgres", lambda: FakePostgres([slot]))
    assert gates.gate_source_health()["slots"][0]["retained_bytes"] == 4096


def test_an_invalidated_slot_is_not_healthy(monkeypatch):
    # What PostgreSQL reports once a slot passes max_slot_wal_keep_size: no restart_lsn, so
    # nothing retained, which the size check alone reads as perfect.
    slot = ("wb_cdc_slot", False, 0, "lost")
    monkeypatch.setattr(gates, "_postgres", lambda: FakePostgres([slot]))
    with pytest.raises(gates.GateFailed, match="invalidated"):
        gates.gate_source_health()


def test_gates_and_alerts_use_the_same_thresholds():
    env = dict(
        re.findall(r"^(CDC_\w+)=(\d+)$", (REPO_ROOT / ".env.example").read_text("utf-8"), re.M)
    )
    text = (REPO_ROOT / "observability/prometheus/alerts.yml").read_text("utf-8")
    rules = {r["alert"]: r for g in yaml.safe_load(text)["groups"] for r in g["rules"]}
    for alert, variable in (
        ("CdcPipelineStalled", "CDC_LAG_ERROR_SECONDS"),
        ("ReplicationSlotRetainingWal", "CDC_SLOT_LAG_ERROR_BYTES"),
    ):
        assert rules[alert]["expr"].split(">")[-1].strip() == env[variable], alert
