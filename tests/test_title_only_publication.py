"""Follow a title-only deposit through publication and public resolution."""

import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy.orm import Session, sessionmaker

from dark_core_lib.metadata import FileSystemMetadataStorage, MetadataService
from dark_core_lib.models import ARKPublishResult

from app.workers import publisher


RESOLVER = Path(__file__).resolve().parents[2] / "dark-core-resolver-api"


@pytest.fixture
def published_deposit(client, mock_corelib, test_db_engine, monkeypatch, tmp_path):
    original = '<record><title>Océanos</title></record>\r\n'
    target = "https://repository.example/item/1"
    reserved = client.post("/api/v1/arks/batch", json={
        "authority_id": "test-uuid", "naan": "12345", "items": [{"client_item_id": "oai:example:1"}],
    })
    assert reserved.status_code == 200, reserved.text
    ark = reserved.json()["results"][0]["ark"]
    path = f"/api/v1/arks/{ark}"
    staged = client.put(path, json={
        "authority_id": "test-uuid", "target": target,
        "minimal_metadata": {"title": "Océanos"}, "original_metadata": original,
        "metadata_schema": "local-xml", "metadata_media_type": "application/xml",
    })
    assert staged.status_code == 200, staged.text
    assert staged.json()["state"] == "D"

    storage = FileSystemMetadataStorage(str(tmp_path))
    sessions = sessionmaker(bind=test_db_engine)
    monkeypatch.setattr(publisher, "SessionLocal", lambda: sessions)
    if test_db_engine.dialect.name == "sqlite":
        # SQLite has no PostgreSQL advisory locks. Each worker still gets its own session.
        monkeypatch.setattr(publisher, "acquire_ark_lock", lambda ark: Session(test_db_engine))
    mock_corelib.publish_ark_operations.return_value = [
        ARKPublishResult(ref=ark, action="create", status="confirmed")
    ]

    publisher.ARKPublisher(mock_corelib, storage).run_publish_cycle()

    mock_corelib.publish_ark_operations.assert_called_once()
    operation, = mock_corelib.publish_ark_operations.call_args.kwargs["operations"]
    assert (operation.ref, operation.url) == (ark, target)
    mock_corelib.get_ark.return_value.url = operation.url
    mock_corelib.get_ark.return_value.cid = operation.cid
    published = client.get(path)
    assert published.status_code == 200, published.text
    assert published.json()["state"] == "P"
    assert published.json()["metadata_cid"] == operation.cid

    return operation, storage, published.json()["level2_cid"], original


def test_title_only_publication(published_deposit):
    operation, storage, level2_cid, original = published_deposit
    reader = MetadataService(storage)
    level1 = reader.load_level1(operation.cid)
    assert (level1.ark, level1.title) == (operation.ref, "Océanos")
    assert level1.authors is None and level1.year is None
    assert level1.original_metadata.cid == level2_cid
    assert reader.load_level2(level1).content == original.encode("utf-8")


@pytest.mark.skipif(
    not (RESOLVER / "app/main.py").is_file(),
    reason="Cross-component check requires a sibling dark-core-resolver-api checkout",
)
def test_resolver_reads_published_title_and_original(published_deposit):
    operation, storage, _, original = published_deposit
    # Both services have a top-level package named app. Start the resolver in its own interpreter.
    probe = Path(__file__).with_name("resolve_published_ark.py")
    result = subprocess.run(
        [sys.executable, "-", str(storage.storage_path), operation.naan, operation.name,
         operation.url, operation.cid],
        input=probe.read_bytes(), cwd=RESOLVER, capture_output=True, timeout=45,
    )
    assert result.returncode == 0, result.stderr.decode()
    assert result.stdout == original.encode("utf-8")
