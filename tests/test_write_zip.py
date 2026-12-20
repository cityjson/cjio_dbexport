import gzip
import zipfile

from cjio_dbexport import utils


def test_write_zip_preserves_full_filename_on_linux(tmp_path):
    out = utils.write_zip(b"data", "tile.city.json", tmp_path)

    assert out == tmp_path / "tile.city.json.gz"
    assert gzip.decompress(out.read_bytes()) == b"data"


def test_write_zip_preserves_jsonl_extension_on_linux(tmp_path):
    out = utils.write_zip(b"feature", "abc.city.jsonl", tmp_path)

    assert out == tmp_path / "abc.city.jsonl.gz"
    assert gzip.decompress(out.read_bytes()) == b"feature"


def test_write_zip_preserves_full_filename_on_windows(tmp_path, monkeypatch):
    monkeypatch.setattr(utils, "platform", lambda: "Windows-11")
    out = utils.write_zip(b"data", "tile.city.json", tmp_path)

    assert out == tmp_path / "tile.city.json.zip"
    with zipfile.ZipFile(out) as zf:
        assert zf.namelist() == ["tile.city.json"]
        assert zf.read("tile.city.json") == b"data"
