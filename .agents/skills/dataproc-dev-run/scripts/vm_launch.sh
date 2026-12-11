#!/usr/bin/env bash
# Start a VM that runs vm_startup.sh once, uploads its logs and deletes itself.
# Usage: vm_launch.sh <vm name> <gs:// output prefix> <gentropy commit> <run script>
# The run script is a bash file that runs on the VM with $W (work disk), $PY (venv python)
# and $PREFIX set; it writes its results under $PREFIX.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VM=$1 PREFIX=$2 COMMIT=$3 RUN=$4
PROJECT=open-targets-genetics-dev ZONE=europe-west1-b

git archive --format=tar.gz "${COMMIT}" | gcloud storage cp - "${PREFIX}/vm/code/gentropy.tar.gz"
gcloud storage cp "${RUN}" "${PREFIX}/vm/code/run.sh"
gcloud compute instances create "${VM}" --project="${PROJECT}" --zone="${ZONE}" \
    --machine-type=n2-highmem-16 \
    --boot-disk-size=500GB --boot-disk-type=pd-standard \
    --image-family=debian-12 --image-project=debian-cloud --scopes=cloud-platform \
    --labels="team=open-targets,subteam=gentropy,created_by=${USER}" \
    --max-run-duration=2h --instance-termination-action=DELETE \
    --metadata="prefix=${PREFIX}" \
    --metadata-from-file=startup-script="${HERE}/vm_startup.sh"
echo "started ${VM}; logs and DONE or FAILED marker in ${PREFIX}/vm/"
