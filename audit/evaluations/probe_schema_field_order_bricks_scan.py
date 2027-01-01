"""Claim (#49 fix): an append whose schema diverges from the table's is rejected so a
scan can never fail on concat.

_validate_schema_against_table compares an unordered SET of
(name, type, required); pa.concat_tables requires identical field ORDER. A writer in a
fresh process (empty arrow-schema cache) passing the same fields in a different order
is accepted and writes parquet in that order -> every full scan then raises.
"""
import os
import subprocess
import sys
import tempfile

import _harness as H

H.local_env()
tmp = tempfile.mkdtemp(prefix="audit_order_")
path = os.path.join(tmp, "t")
env = dict(os.environ, PYTHONPATH=H.SRC)


def run(code):
    r = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=180)
    return r.returncode, (r.stdout + r.stderr).strip()


A = '[{"id":1,"name":"id","type":"long","required":True},{"id":2,"name":"name","type":"string","required":False}]'
B = '[{"id":2,"name":"name","type":"string","required":False},{"id":1,"name":"id","type":"long","required":True}]'
C = '[{"id":1,"name":"id","type":"string","required":True},{"id":2,"name":"name","type":"string","required":False}]'
APPEND = (
    "from datashard import create_table, load_table, Schema\n"
    "s = Schema(schema_id=1, fields={fields})\n"
    "t = {opened}; t.append_records([{row}], s); print('ROWS', t.row_count())"
)
SCAN = f"from datashard import load_table\nprint('SCAN', sorted((r['id'], r['name']) for r in load_table({path!r}).scan()))"

rc1, out1 = run(APPEND.format(fields=A, opened=f"create_table({path!r}, s)", row="{'id':1,'name':'a'}"))
rc2, out2 = run(APPEND.format(fields=B, opened=f"load_table({path!r})", row="{'id':2,'name':'b'}"))
rc3, out3 = run(SCAN)
H.report(
    "reordered-schema-append-is-accepted-and-scan-returns-both-rows",
    (rc1, rc2, rc3) == (0, 0, 0) and "ROWS 2" in out2 and "SCAN [(1, 'a'), (2, 'b')]" in out3,
    f"create rc={rc1}, reordered append rc={rc2}: {out2[-120:]}; scan rc={rc3}: {out3[-160:]}",
)
rc4, out4 = run(APPEND.format(fields=C, opened=f"load_table({path!r})", row="{'id':'x','name':'c'}"))
rc5, out5 = run(SCAN)
H.report(
    "a-different-type-is-rejected-by-the-schema-check-and-scan-still-works",
    rc4 != 0 and "ValueError: " in out4 and "Table fields:" in out4 and rc5 == 0 and out5 == out3,
    f"append rc={rc4}: {out4[-200:]}; scan rc={rc5}: {out5[-120:]}",
)
H.finish()
