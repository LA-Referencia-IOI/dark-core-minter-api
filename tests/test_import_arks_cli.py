"""Tests for the direct CSV-to-blockchain ARK importer."""

import csv
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.cli.import_arks import (
    import_rows,
    main,
    parse_ark,
    read_csv,
)


def write_input(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "darkidentifier",
                "oaiidentifier",
                "datestamp",
                "itemurl",
                "lastmodified",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)


def input_row(identifier="ark:/41046/abc", url="https://example.org/item"):
    return {
        "darkidentifier": identifier,
        "oaiidentifier": "oai:example:1",
        "datestamp": "2025-07-31 12:28:05",
        "itemurl": url,
        "lastmodified": "2025-09-27 00:18:26",
    }


def orchestrator(authority_naans=None):
    mock = MagicMock()
    mock.get_authority_by_uuid.return_value = SimpleNamespace(
        active=True,
        wallet_address="0xABC",
        naans=authority_naans or ["41046"],
    )
    mock.is_authorized_for_naan.return_value = True
    mock.ark_exists.return_value = False
    mock.publish_ark_operations.side_effect = lambda **kw: [
        SimpleNamespace(ref=op.ref, status="confirmed", error=None) for op in kw["operations"]
    ]
    return mock


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("ark:/41046/name", ("41046", "name")),
        ("ark:41046/name", ("41046", "name")),
    ],
)
def test_parse_ark_accepts_canonical_and_legacy_forms(value, expected):
    assert parse_ark(value) == expected


def test_read_csv_reports_missing_url_and_duplicate(tmp_path):
    source = tmp_path / "input.csv"
    write_input(
        source,
        [
            input_row(),
            input_row(identifier="ark:41046/abc"),
            input_row(identifier="ark:/48912/no-url", url=""),
        ],
    )

    valid, invalid = read_csv(source)

    assert [row.darkidentifier for row in valid] == ["ark:41046/abc"]
    assert len(invalid) == 2
    assert "Duplicate ARK" in invalid[0].error
    assert "absolute HTTP(S) URL" in invalid[1].error


def test_preflight_aborts_before_writes_when_naan_is_not_authorized(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row()])
    rows, invalid = read_csv(source)
    mock = orchestrator()
    mock.is_authorized_for_naan.return_value = False

    with pytest.raises(RuntimeError, match="not authorized.*41046"):
        import_rows(
            orchestrator=mock,
            authority_id="authority-1",
            rows=rows,
            invalid_rows=invalid,
            results_path=results,
            execute=True,
        )

    mock.publish_ark_operations.assert_not_called()
    assert not results.exists()


def test_execute_creates_ark_with_empty_cid(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row()])
    rows, invalid = read_csv(source)
    mock = orchestrator()

    counts = import_rows(
        orchestrator=mock,
        authority_id="authority-1",
        rows=rows,
        invalid_rows=invalid,
        results_path=results,
        execute=True,
    )

    assert counts["created"] == 1
    mock.publish_ark_operations.assert_called_once()
    call = mock.publish_ark_operations.call_args.kwargs
    assert call["uuid"] == "authority-1"
    assert call["pipeline_size"] == 1
    [operation] = call["operations"]
    assert (operation.action, operation.naan, operation.name, operation.url, operation.cid) == (
        "create", "41046", "abc", "https://example.org/item", "",
    )
    assert "created" in results.read_text(encoding="utf-8")


def test_dry_run_validates_without_creating(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row()])
    rows, invalid = read_csv(source)
    mock = orchestrator()

    counts = import_rows(
        orchestrator=mock,
        authority_id="authority-1",
        rows=rows,
        invalid_rows=invalid,
        results_path=results,
        execute=False,
    )

    assert counts["validated"] == 1
    mock.publish_ark_operations.assert_not_called()
    assert "validated" in results.read_text(encoding="utf-8")


def test_existing_different_url_is_a_conflict_and_is_not_updated(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row()])
    rows, invalid = read_csv(source)
    mock = orchestrator()
    mock.ark_exists.return_value = True
    mock.get_ark.return_value = SimpleNamespace(
        owner="0xabc",
        url="https://example.org/other",
    )

    counts = import_rows(
        orchestrator=mock,
        authority_id="authority-1",
        rows=rows,
        invalid_rows=invalid,
        results_path=results,
        execute=True,
    )

    assert counts["conflict"] == 1
    mock.publish_ark_operations.assert_not_called()
    assert "conflict_url" in results.read_text(encoding="utf-8")


def test_existing_result_resumes_without_blockchain_lookup(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row()])
    results.write_text(
        "row,darkidentifier,itemurl,naan,name,status,owner,error\n"
        "2,ark:/41046/abc,https://example.org/item,41046,abc,created,0xABC,\n",
        encoding="utf-8",
    )
    rows, invalid = read_csv(source)
    mock = orchestrator()

    counts = import_rows(
        orchestrator=mock,
        authority_id="authority-1",
        rows=rows,
        invalid_rows=invalid,
        results_path=results,
        execute=True,
    )

    assert counts["resumed"] == 1
    mock.ark_exists.assert_not_called()
    mock.publish_ark_operations.assert_not_called()


def test_changed_url_does_not_resume_from_stale_result(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row(url="https://example.org/new")])
    results.write_text(
        "row,darkidentifier,itemurl,naan,name,status,owner,error\n"
        "2,ark:/41046/abc,https://example.org/old,41046,abc,created,0xABC,\n",
        encoding="utf-8",
    )
    rows, invalid = read_csv(source)
    mock = orchestrator()

    counts = import_rows(
        orchestrator=mock,
        authority_id="authority-1",
        rows=rows,
        invalid_rows=invalid,
        results_path=results,
        execute=True,
    )

    assert counts["created"] == 1
    mock.publish_ark_operations.assert_called_once()


def test_results_cannot_overwrite_input_csv(tmp_path, capsys):
    source = tmp_path / "input.csv"
    write_input(source, [input_row()])

    exit_code = main(
        [
            str(source),
            "--authority-id",
            "authority-1",
            "--results",
            str(source),
        ]
    )

    assert exit_code == 2
    assert "must not overwrite" in capsys.readouterr().err


@pytest.mark.parametrize("batch_size", [20, 50, 100])
def test_resume_after_confirmed_batch_loses_its_checkpoint(tmp_path, batch_size):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row(f"ark:/41046/id{i}") for i in range(2 * batch_size + 5)])
    rows, invalid = read_csv(source)
    mock = orchestrator()
    stored = {}
    windows = []

    def publish(**kwargs):
        operations = kwargs["operations"]
        windows.append(len(operations))
        for op in operations:
            assert op.name not in stored
            stored[op.name] = SimpleNamespace(owner="0xABC", url=op.url)
        if len(windows) == 2:
            raise KeyboardInterrupt
        return [SimpleNamespace(ref=op.ref, status="confirmed", error=None) for op in operations]

    mock.ark_exists.side_effect = lambda naan, name: name in stored
    mock.get_ark.side_effect = lambda naan, name: stored[name]
    mock.publish_ark_operations.side_effect = publish
    options = dict(orchestrator=mock, authority_id="authority-1", rows=rows,
                   invalid_rows=invalid, results_path=results, execute=True, batch_size=batch_size)
    with pytest.raises(KeyboardInterrupt):
        import_rows(**options)
    counts = import_rows(**options)
    assert windows == [batch_size, batch_size, 5]
    assert counts["resumed"] == counts["skipped"] == batch_size
    assert counts["created"] == 5
    assert len(stored) == 2 * batch_size + 5

def test_cli_passes_batch_size_to_pipeline(tmp_path, monkeypatch):
    source = tmp_path / "input.csv"
    write_input(source, [input_row(f"ark:/41046/id{i}") for i in range(51)])
    mock = orchestrator()
    monkeypatch.setattr("app.cli.import_arks.build_orchestrator", lambda _: mock)

    assert main([str(source), "--authority-id", "authority-1",
                 "--execute", "--batch-size", "50"]) == 0
    assert [call.kwargs["pipeline_size"] for call in mock.publish_ark_operations.call_args_list] == [50, 1]


def test_cli_rejects_nonpositive_batch_size(tmp_path, capsys):
    assert main([str(tmp_path / "input.csv"), "--authority-id", "authority-1",
                 "--batch-size", "0"]) == 2
    assert "--batch-size must be positive" in capsys.readouterr().err


def test_uncertain_result_checkpoints_each_row_and_stops_next_window(tmp_path):
    source = tmp_path / "input.csv"
    results = tmp_path / "results.csv"
    write_input(source, [input_row(f"ark:41046/id{i}") for i in range(4)])
    rows, invalid = read_csv(source)
    mock = orchestrator()

    def mixed_batch(**kwargs):
        return [
            SimpleNamespace(ref=op.ref, status=status, error=None)
            for op, status in zip(kwargs["operations"], ("confirmed", "ambiguous", "not_sent"), strict=True)
        ][::-1]  # Match replies by ARK even if they arrive out of order.

    mock.publish_ark_operations.side_effect = mixed_batch
    counts = import_rows(orchestrator=mock, authority_id="authority-1", rows=rows,
                         invalid_rows=invalid, results_path=results, execute=True, batch_size=3)
    assert counts["created"] == 1 and counts["failed"] == 2
    mock.publish_ark_operations.assert_called_once()
    with results.open(encoding="utf-8", newline="") as handle:
        saved = list(csv.DictReader(handle))
    assert [(row["darkidentifier"], row["status"]) for row in saved] == [
        ("ark:41046/id0", "created"), ("ark:41046/id1", "failed"), ("ark:41046/id2", "failed"),
    ]
    assert saved[1]["error"].startswith("ambiguous:")
    assert saved[2]["error"].startswith("not_sent:")
