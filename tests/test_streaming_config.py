import json
from types import SimpleNamespace

import pytest

from telehealth.streaming.config import bind_checkpoint, validate_names


class FakeFs:
    """The four dbutils.fs calls used by bindings; put refuses to overwrite."""

    def __init__(self):
        self.files = {}

    def mkdirs(self, path):
        pass

    def ls(self, directory):
        prefix = directory + "/"
        return [
            SimpleNamespace(name=p.removeprefix(prefix))
            for p in self.files
            if p.startswith(prefix)
        ]

    def head(self, path):
        return self.files[path]

    def put(self, path, text, overwrite):
        assert not overwrite and path not in self.files
        self.files[path] = text


def test_binding_is_created_once_and_rejects_changes():
    fs = FakeFs()
    binding = {"source": "a.b.c", "target": "a.b.d"}
    bind_checkpoint(fs, "/Volumes/x/s02/v1/", binding)
    # Existing cloud checkpoints rely on this exact location and content.
    path = "/Volumes/x/s02/v1_binding/source-sink.json"
    assert {k: json.loads(v) for k, v in fs.files.items()} == {path: binding}
    bind_checkpoint(fs, "/Volumes/x/s02/v1", dict(binding))
    with pytest.raises(ValueError, match="binding changed"):
        bind_checkpoint(fs, "/Volumes/x/s02/v1", {**binding, "target": "a.b.e"})
    assert json.loads(fs.files[path]) == binding


@pytest.mark.parametrize(
    "arguments",
    [
        ("a.b.c", "a.b.c", "/Volumes/x", "app"),
        ("a.b.c", "a.b.d", "/tmp/x", "app"),
        ("a.b.c", "a.b.d", "/Volumes/x/../y", "app"),
        ("a.b.c", "b.d", "/Volumes/x", "app"),
        ("a.b.c", "a.b.d", "/Volumes/x", ""),
    ],
)
def test_unsafe_names_are_rejected(arguments):
    with pytest.raises(ValueError):
        validate_names(*arguments)
