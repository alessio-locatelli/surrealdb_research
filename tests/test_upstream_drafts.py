import re
from pathlib import Path

ROOT = Path(__file__).parent.parent
EMBEDDED_SCRIPT = re.compile(r"```python\n(# /// script\n.*?)```", re.DOTALL)


def test_comment_draft_embeds_the_reproduction_unchanged():
    draft = ROOT / "docs" / "upstream" / "surrealdb-for-loop-index-comment.md"
    script = ROOT / "reproductions" / "loop_index.py"

    assert EMBEDDED_SCRIPT.findall(draft.read_text(encoding="utf-8")) == [
        script.read_text(encoding="utf-8")
    ]
