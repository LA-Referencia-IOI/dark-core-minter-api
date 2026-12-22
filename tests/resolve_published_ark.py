"""Query the resolver from its own checkout and return the published L2 bytes."""

import sys
from datetime import datetime, timezone
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient
from dark_core_lib.metadata import FileSystemMetadataStorage
from dark_core_lib.models import ARKInfo
from app.main import create_app

directory, naan, name, target, cid = sys.argv[1:]
chain = Mock()
now = datetime.now(timezone.utc)
record = ARKInfo(naan=naan, name=name, url=target, cid=cid, owner="fixture", created_at=now, updated_at=now)
chain.get_ark.return_value = record
with patch("app.main.build_core_client", return_value=chain), patch(
    "app.main.build_storage", return_value=FileSystemMetadataStorage(directory, read_only=True)
), TestClient(create_app()) as client:
    path = "/api/v1/arks/" + record.ark_id
    redirect = client.get(path, follow_redirects=False)
    assert redirect.is_redirect and redirect.headers["location"] == target
    info = client.get(path, params={"info": ""})
    info.raise_for_status()
    data = info.json()
    assert data["title"] == "Océanos"
    assert data["target"] == target
    # Public info omits optional fields absent from the deposited record.
    assert "authors" not in data and "year" not in data
    original = client.get(path, params={"metadata": "original"})
    original.raise_for_status()
    assert original.headers["content-type"].split(";")[0] == "application/xml"
    sys.stdout.buffer.write(original.content)
