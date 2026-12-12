import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
DRAFT_SCRIPTS = {
    "surrealdb-concurrent-table-scan.md": ("truncated_scan.py", "concurrent_scan.py"),
    "surrealdb-bitmap-and-selectivity.md": ("bitmap_and.py",),
    "surrealdb-bulk-upsert-batch-size.md": ("bulk_upsert.py",),
    "surrealdb-for-loop-index-comment.md": ("loop_index.py",),
    "surrealdb-py-decode-performance.md": ("sdk_decode.py",),
    "surrealdb-py-text-frame.md": ("text_error_frame.py",),
}
EMBEDDED_SCRIPT = re.compile(r"```python\n(# /// script\n.*?)```", re.DOTALL)


@pytest.mark.parametrize(("draft", "scripts"), DRAFT_SCRIPTS.items())
def test_drafts_embed_the_reproductions_unchanged(draft, scripts):
    text = (ROOT / "docs" / "upstream" / draft).read_text(encoding="utf-8")

    assert EMBEDDED_SCRIPT.findall(text) == [
        (ROOT / "reproductions" / script).read_text(encoding="utf-8") for script in scripts
    ]
