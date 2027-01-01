"""Checks shared by every streaming job: identifiers, checkpoints and bindings."""

import json
import re

DURABLE_PREFIXES = ("/Volumes/", "s3://", "abfss://", "gs://")


def validate_table(name):
    if not re.fullmatch(r"[A-Za-z_]\w*\.[A-Za-z_]\w*\.[A-Za-z_]\w*", name):
        raise ValueError("Table must be catalog.schema.table using simple identifiers")


def validate_checkpoint(path):
    if not path.startswith(DURABLE_PREFIXES):
        raise ValueError("Use a durable UC Volume or cloud-storage checkpoint path")
    if any(part in (".", "..") for part in path.split("/")):
        raise ValueError("Checkpoint cannot contain relative path components")


def validate_names(source, target, checkpoint, app_id):
    validate_table(source)
    validate_table(target)
    validate_checkpoint(checkpoint)
    if source == target or not app_id:
        raise ValueError("Separate source/target and a stable app ID are required")


def bind_checkpoint(fs, checkpoint, binding):
    """Record what a checkpoint belongs to; refuse to reuse it for anything else.

    `fs` is `dbutils.fs`. The file location and content are a persisted format:
    changing either would orphan the bindings of existing checkpoints.
    """
    directory = checkpoint.rstrip("/") + "_binding"
    path = directory + "/source-sink.json"
    fs.mkdirs(directory)
    if any(entry.name == "source-sink.json" for entry in fs.ls(directory)):
        if json.loads(fs.head(path)) != binding:
            raise ValueError("Checkpoint binding changed; review configuration")
    else:
        fs.put(path, json.dumps(binding, sort_keys=True), overwrite=False)
