from pathlib import Path

from rundra.sync import preview_source_snapshot, source_excludes


def test_in_tree_store_excluded_even_with_custom_location(tmp_path: Path) -> None:
    custom = tmp_path / "state" / "records"
    for store in (custom, tmp_path / ".rundra-data"):
        store.mkdir(parents=True)
        (store / "run.json").write_text("private", encoding="ascii")
    (tmp_path / "main.py").write_text("pass", encoding="ascii")
    patterns = source_excludes((), tmp_path, custom)
    preview = preview_source_snapshot(tmp_path, patterns)
    assert preview.file_count == 1
    assert preview.size_bytes == 4
