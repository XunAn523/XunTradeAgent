"""Validation for browser-owned folder and title edits."""
from uuid import uuid4

import pytest
from pydantic import ValidationError

from apps.api.src.routers import chat


@pytest.mark.parametrize("data", [
    {}, {"title": None}, {"title": "   "}, {"title": "x" * 121}, {"title": "a\nb"},
    {"folder_id": "bad"}, {"browser_id": str(uuid4())}, {"question": "overwrite"},
])
def test_invalid_thread_edits(data):
    with pytest.raises(ValidationError):
        chat.ThreadEdit(**data)


def test_folder_names_and_partial_edits():
    assert chat.FolderName(name="  研究  ").name == "研究"
    for name in ("  ", "x" * 49, "a\x00b"):
        with pytest.raises(ValidationError):
            chat.FolderName(name=name)
    assert chat.ThreadEdit(title="  研究  ").model_fields_set == {"title"}
    assert chat.ThreadEdit(folder_id=None).model_fields_set == {"folder_id"}
