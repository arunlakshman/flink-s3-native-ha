#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_ROOT}"

echo "[minio-it] Running MinIO integration tests..."
mvn -Dtest='*IT' test

if ! ls "${REPO_ROOT}"/target/surefire-reports/TEST-*.xml >/dev/null 2>&1; then
  echo "[minio-it] ERROR: no surefire XML reports found."
  exit 1
fi

read -r total_tests total_failures total_errors total_skipped <<EOF
$(python3 - <<'PY'
import glob
import os
import xml.etree.ElementTree as ET

repo_root = os.getcwd()
pattern = os.path.join(repo_root, "target", "surefire-reports", "TEST-*.xml")
files = [f for f in glob.glob(pattern) if ".ha.s3.it." in os.path.basename(f)]

tests = failures = errors = skipped = 0
for path in files:
    root = ET.parse(path).getroot()
    tests += int(root.attrib.get("tests", "0"))
    failures += int(root.attrib.get("failures", "0"))
    errors += int(root.attrib.get("errors", "0"))
    skipped += int(root.attrib.get("skipped", "0"))

print(f"{tests} {failures} {errors} {skipped}")
PY
)
EOF

echo "[minio-it] Summary: tests=${total_tests}, failures=${total_failures}, errors=${total_errors}, skipped=${total_skipped}"

if [[ "${total_tests}" -eq 0 ]]; then
  echo "[minio-it] ERROR: no tests executed."
  exit 1
fi

if [[ "${total_skipped}" -eq "${total_tests}" ]]; then
  echo "[minio-it] ERROR: all MinIO IT tests were skipped. Check Docker/Testcontainers availability on CI runner."
  exit 1
fi

echo "[minio-it] MinIO integration test guard passed."
