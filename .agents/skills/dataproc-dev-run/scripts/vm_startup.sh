#!/bin/bash
# VM startup script: install gentropy, run the uploaded run.sh once, upload logs and a
# DONE or FAILED marker, then delete the VM. Writes only under the prefix in instance metadata.
set -uo pipefail
META=http://metadata.google.internal/computeMetadata/v1/instance
PREFIX=$(curl -s -H "Metadata-Flavor: Google" "${META}/attributes/prefix")
W=/mnt/work
mkdir -p "${W}/logs"
exec > >(tee -a "${W}/logs/run.log") 2>&1
echo "start $(date -Is)"

finish() {
    # Keep the VM if an upload fails, so the logs are not lost: --max-run-duration deletes it.
    local uploaded=1
    gcloud storage cp -r "${W}/logs" "${PREFIX}/vm/" || uploaded=0
    echo "$1" | gcloud storage cp - "${PREFIX}/vm/$1" || uploaded=0
    if [[ ${uploaded} -eq 0 ]]; then
        echo "upload failed; leaving the VM to --max-run-duration"
        exit 1
    fi
    NAME=$(curl -s -H "Metadata-Flavor: Google" "${META}/name")
    ZONE=$(curl -s -H "Metadata-Flavor: Google" "${META}/zone" | awk -F/ '{print $NF}')
    gcloud compute instances delete "${NAME}" --zone "${ZONE}" --quiet
}
fail() {
    echo "FAILED at $1"
    finish FAILED
    exit 1
}

echo "== install $(date -Is)"
apt-get update -qq && apt-get install -y -qq openjdk-17-jre-headless >/dev/null || fail install
curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh >/dev/null || fail install
mkdir -p "${W}/gentropy" && gcloud storage cat "${PREFIX}/vm/code/gentropy.tar.gz" | tar -xz -C "${W}/gentropy" || fail install
uv venv -q -p 3.12 "${W}/venv" && VIRTUAL_ENV="${W}/venv" uv pip install -q -e "${W}/gentropy" || fail install
PY="${W}/venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="${PY}" PYSPARK_DRIVER_PYTHON="${PY}"
"${PY}" -c "import gentropy, pyspark; print('pyspark', pyspark.__version__)" || fail install
gcloud storage cp "${PREFIX}/vm/code/run.sh" "${W}/run.sh" || fail install

echo "== run $(date -Is)"
(cd "${W}" && W="${W}" PY="${PY}" PREFIX="${PREFIX}" bash "${W}/run.sh") >"${W}/logs/run_sh.log" 2>&1 || {
    tail -60 "${W}/logs/run_sh.log"
    fail run
}

echo "== done $(date -Is)"
finish DONE
