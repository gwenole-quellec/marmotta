"""Build reproducible signatures for reusable task results."""

import hashlib
import json
import stat
from pathlib import Path


SIGNATURE_VERSION = 1
CHUNK_SIZE = 1024 * 1024


def canonical_json(value):
    """Serialize JSON data deterministically, rejecting non-finite numbers.

    Configuration values must be JSON-compatible, with string dictionary
    keys. Convert paths and other application-specific types explicitly.
    """

    def check_keys(item):

        if isinstance(item, dict):

            for key, child in item.items():

                if not isinstance(key, str):
                    raise TypeError("Signature dictionary keys must be strings")

                check_keys(child)

        elif isinstance(item, (list, tuple)):

            for child in item:
                check_keys(child)

    check_keys(value)

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False
    )


def signature_digest(value):
    """Return the SHA-256 digest of a canonical JSON value."""

    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _regular_file(path):
    """Resolve an existing regular file and obtain its metadata."""

    path = Path(path).expanduser().resolve(strict=True)
    metadata = path.stat()

    if not stat.S_ISREG(metadata.st_mode):
        raise ValueError(f"Expected a regular file: {path}")

    return path, metadata


def _stat_key(metadata):
    """Identify a file snapshot while reading its contents."""

    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns
    )


def _hash_file(path, metadata):
    """Hash a file in bounded memory and detect changes during reading."""

    digest = hashlib.sha256()

    with path.open("rb") as stream:

        while True:

            chunk = stream.read(CHUNK_SIZE)

            if not chunk:
                break

            digest.update(chunk)

    if _stat_key(path.stat()) != _stat_key(metadata):
        raise RuntimeError(f"File changed while computing its hash: {path}")

    return digest.hexdigest()


def fingerprint(path, *, content=False):
    """Fingerprint an input file using metadata and optionally its contents.

    The default avoids reading large videos or intermediate archives.
    Metadata alone cannot detect changes preserving size and mtime.
    """

    path, metadata = _regular_file(path)

    result = {
        "path": str(path),
        "size": metadata.st_size,
        "mtime_ns": metadata.st_mtime_ns
    }

    if content:
        result["sha256"] = _hash_file(path, metadata)

    return result


def code_signature(paths):
    """Hash explicitly declared code dependencies, independent of order.

    Changes to timestamps alone do not invalidate code. Absolute paths
    distinguish files with identical basenames in different directories.
    """

    result = {}

    for path in paths:

        path, metadata = _regular_file(path)
        key = str(path)

        if key not in result:
            result[key] = _hash_file(path, metadata)

    return dict(sorted(result.items()))


def build_signature(
    *, inputs, configuration, code_files=None, code=None,
    hash_inputs=False, fingerprint_cache=None
):
    """Build the JSON-compatible signature of one unit of work.

    Preserve input order because it may affect the scientific result.
    Only include result-affecting parameters in configuration. Declare the
    entry script and relevant imported code explicitly in code_files.
    A precomputed code signature and a cache scoped to one planning pass
    avoid hashing shared dependencies repeatedly. Never reuse that cache
    for input checks during execution.
    """

    if not isinstance(configuration, dict):
        raise TypeError("Configuration must be a dictionary")

    # Take an independent, JSON-normalized snapshot of the configuration.
    configuration = json.loads(canonical_json(configuration))

    if (code_files is None) == (code is None):
        raise ValueError("Supply code_files or a precomputed code signature")

    if code is None:
        code = code_signature(code_files)

    def input_fingerprint(path):

        if fingerprint_cache is None:
            return fingerprint(path, content=hash_inputs)

        key = (Path(path).expanduser().resolve(strict=True), hash_inputs)

        if key not in fingerprint_cache:
            fingerprint_cache[key] = fingerprint(key[0], content=hash_inputs)

        return fingerprint_cache[key].copy()

    return {
        "version": SIGNATURE_VERSION,
        "inputs": [input_fingerprint(path) for path in inputs],
        "configuration": configuration,
        "code": code.copy()
    }
