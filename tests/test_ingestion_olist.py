"""Tests de l'ingestion brute Olist (téléchargement, manifeste, dépôt WebHDFS idempotent)."""

import json
import threading
import urllib.parse
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import download_olist as dl


def make_archive(tmp_path, skip=()):
    archive = tmp_path / "olist.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        for name in dl.EXPECTED_FILES:
            if name not in skip:
                zf.writestr(f"data/{name}", f"col\n{name}\n")
    return archive


def test_extract_csvs_returns_the_nine_files(tmp_path):
    files = dl.extract_csvs(make_archive(tmp_path), tmp_path / "out")
    assert [f.name for f in files] == list(dl.EXPECTED_FILES)
    assert all(f.exists() for f in files)


def test_extract_csvs_fails_when_a_file_is_missing(tmp_path):
    with pytest.raises(ValueError, match="olist_orders_dataset.csv"):
        dl.extract_csvs(make_archive(tmp_path, skip={"olist_orders_dataset.csv"}), tmp_path / "out")


def test_manifest_is_stable_and_detects_changes(tmp_path):
    files = dl.extract_csvs(make_archive(tmp_path), tmp_path / "out")
    first = dl.build_manifest(files, "2026-12-07")
    assert first == dl.build_manifest(files, "2026-12-07")
    assert not dl.needs_upload(first, first)
    assert dl.needs_upload(first, None)

    files[0].write_text("col\nmodifié\n")
    assert dl.needs_upload(dl.build_manifest(files, "2026-12-07"), first)


def test_bronze_dir_and_date_validation():
    assert dl.bronze_dir("2026-12-07") == "/datalake/bronze/olist/date=2026-12-07"
    with pytest.raises(Exception):
        dl.parse_date("07/12/2026")


class FakeWebHdfs(BaseHTTPRequestHandler):
    """Imite le NameNode et le DataNode : un dictionnaire chemin -> contenu."""

    store: dict = {}
    calls: list = []

    def log_message(self, *args):
        pass

    def _parse(self):
        url = urllib.parse.urlparse(self.path)
        return urllib.parse.unquote(url.path), dict(urllib.parse.parse_qsl(url.query))

    def _reply(self, code, body=b""):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self):
        path, query = self._parse()
        if path.startswith("/datanode"):
            length = int(self.headers.get("Content-Length", 0))
            self.store[path.removeprefix("/datanode")] = self.rfile.read(length)
            self.calls.append(("WRITE", path.removeprefix("/datanode")))
            return self._reply(201)
        hdfs_path = path.removeprefix("/webhdfs/v1")
        if query["op"] == "CREATE":
            location = f"http://{self.headers['Host']}/datanode{hdfs_path}"
            return self._reply(200, json.dumps({"Location": location}).encode())
        return self._reply(200, b'{"boolean": true}')  # MKDIRS

    def do_GET(self):
        path, _ = self._parse()
        content = self.store.get(path.removeprefix("/webhdfs/v1"))
        return self._reply(404) if content is None else self._reply(200, content)

    def do_DELETE(self):
        path, _ = self._parse()
        prefix = path.removeprefix("/webhdfs/v1")
        for key in [k for k in self.store if k.startswith(prefix + "/")]:
            del self.store[key]
        self.calls.append(("DELETE", prefix))
        return self._reply(200, b'{"boolean": true}')


@pytest.fixture
def webhdfs():
    FakeWebHdfs.store, FakeWebHdfs.calls = {}, []
    server = HTTPServer(("127.0.0.1", 0), FakeWebHdfs)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield dl.WebHdfs(f"http://127.0.0.1:{server.server_port}"), FakeWebHdfs
    server.shutdown()


def test_upload_is_idempotent(tmp_path, webhdfs):
    client, fake = webhdfs
    files = dl.extract_csvs(make_archive(tmp_path), tmp_path / "out")
    manifest = dl.build_manifest(files, "2026-12-07")
    target = dl.bronze_dir("2026-12-07")

    assert dl.upload_to_bronze(client, files, manifest, target) is True
    assert len(fake.store) == len(dl.EXPECTED_FILES) + 1  # 9 CSV + manifeste
    assert fake.store[f"{target}/olist_orders_dataset.csv"] == (tmp_path / "out/olist_orders_dataset.csv").read_bytes()
    assert fake.calls[-1] == ("WRITE", f"{target}/{dl.MANIFEST_NAME}")  # manifeste écrit en dernier

    fake.calls.clear()
    assert dl.upload_to_bronze(client, files, manifest, target) is False  # relance : rien à faire
    assert fake.calls == []
    assert len(fake.store) == len(dl.EXPECTED_FILES) + 1


def test_incomplete_upload_is_redone(tmp_path, webhdfs):
    client, fake = webhdfs
    files = dl.extract_csvs(make_archive(tmp_path), tmp_path / "out")
    target = dl.bronze_dir("2026-12-07")
    fake.store[f"{target}/olist_orders_dataset.csv"] = b"fichier partiel"  # pas de manifeste

    assert dl.upload_to_bronze(client, files, dl.build_manifest(files, "2026-12-07"), target) is True
    assert ("DELETE", target) in fake.calls
    assert fake.store[f"{target}/olist_orders_dataset.csv"] != b"fichier partiel"
