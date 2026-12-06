#!/usr/bin/env bash
# Run inside the AWS SAM Python 3.12 build image.
set -euo pipefail

rm -rf layers/pyarrow
mkdir -p layers/pyarrow/python

python -m pip install \
  --no-cache-dir \
  --disable-pip-version-check \
  --target layers/pyarrow/python \
  -r requirements-lambda.txt

python - <<'PY'
import os
import zipfile

source = "layers/pyarrow/python"
target = "layers/pyarrow-layer.zip"
with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
    for dirpath, _, filenames in os.walk(source):
        for filename in filenames:
            full_path = os.path.join(dirpath, filename)
            archive_name = os.path.relpath(full_path, "layers/pyarrow")
            archive.write(full_path, archive_name)
print(f"Wrote {target}")
PY

PYTHONPATH="$PWD/layers/pyarrow/python" python - <<'PY'
import io
import os

import pyarrow
import pyarrow.parquet as pq
import pyarrow as pa

assert pyarrow.__version__ == "20.0.0", pyarrow.__version__
table = pa.table({"product_id": [1, 2], "price": [1.5, 2.5]})
buffer = io.BytesIO()
pq.write_table(table, buffer)
buffer.seek(0)
assert pq.read_table(buffer).num_rows == 2
print(f"Verified pyarrow {pyarrow.__version__} with Parquet read/write", flush=True)
# Avoid a known native thread-pool teardown abort in some container runtimes.
os._exit(0)
PY

python - <<'PY'
import os
import zipfile

for path in ("layers/pyarrow-layer.zip",):
    size = os.path.getsize(path)
    print(f"{path}: {size / (1024 * 1024):.1f} MiB")
with zipfile.ZipFile("layers/pyarrow-layer.zip") as archive:
    total = sum(info.file_size for info in archive.infolist())
    print(f"Uncompressed payload: {total / (1024 * 1024):.1f} MiB")
PY
