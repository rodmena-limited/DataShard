"""Claim (#105): a failed local write leaves no open descriptor and no temporary file.

The write fails because of a file size limit set on this process, which is a real error from
the kernel. On 0.11.2 each failure leaks one descriptor. The second claim is that the metadata
size warning names methods that exist.
"""
import logging
import os
import re
import resource
import signal
import tempfile

import _harness as H

H.local_env()
from datashard import Transaction, create_table  # noqa: E402
from datashard.local_backend import LocalStorageBackend  # noqa: E402

FAILURES = 50


def descriptors():
    low, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    count = 0
    for fd in range(min(low, 4096)):
        try:
            os.fstat(fd)
            count += 1
        except OSError:
            pass
    return count


messages = []


class Keep(logging.Handler):
    def emit(self, record):
        messages.append(record.getMessage())


with tempfile.TemporaryDirectory() as root:
    backend = LocalStorageBackend(root)
    backend.write_file("metadata/before", b"x")
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    before, failed = descriptors(), 0
    resource.setrlimit(resource.RLIMIT_FSIZE, (1024, hard))
    try:
        for _ in range(FAILURES):
            try:
                backend.write_file("metadata/too-big", b"x" * 65536)
            except OSError:
                failed += 1
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
    leaked, left = descriptors() - before, sorted(os.listdir(os.path.join(root, "metadata")))
    H.report("failed-writes-release-their-descriptor", failed == FAILURES and leaked == 0 and left == ["before"],
             f"{failed} of {FAILURES} writes failed, {leaked} descriptors leaked, files left: {left}")

    logger = logging.getLogger("datashard")
    logger.addHandler(Keep())
    logger.setLevel(logging.WARNING)
    table = create_table(os.path.join(root, "t"), H.simple_schema())
    with table.new_transaction() as tx:
        tx.set_properties({"datashard.metadata.warn-bytes": "10"})
        tx.commit()
    table.append_records([{"id": 1, "name": "a", "value": 1.0}])
    warning = next((m for m in messages if "metadata document" in m), "")
    names = [(type(table), n) for n in re.findall(r"table\.(\w+)\(", warning)] + [(Transaction, n) for n in re.findall(r"tx\.(\w+)\(", warning)]
    missing = [n for owner, n in names if not hasattr(owner, n)]
    H.report("the-metadata-warning-names-methods-that-exist", len(names) >= 3 and not missing,
             f"named {[n for _, n in names]}, missing {missing}")
H.finish()
