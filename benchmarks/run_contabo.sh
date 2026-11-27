#!/usr/bin/env bash
set -euo pipefail
work=$(cd "${1:?provide the isolated benchmark directory}" && pwd)
service=${2:?rust or fastapi}
trial=${3:?trial label}
seconds=${4:?seconds per standard phase}
shift 4
unit="image-bench-${trial}.service"
port=38180

if [[ -n $(ss -H -ltn "sport = :$port") ]]; then
    echo "Loopback benchmark port $port is already in use" >&2
    exit 1
fi

if [[ $service == rust ]]; then
    argv=("$work/rust/target/release/image-service")
elif [[ $service == fastapi ]]; then
    argv=(/usr/bin/env LD_PRELOAD="$work/libbenchsqlite.so" "$work/py/bin/python" -m uvicorn --app-dir "$work/fastapi" app:app
          --host 127.0.0.1 --port "$port" --loop uvloop --http httptools --no-access-log --workers 1)
else
    exit 2
fi

systemd-run --quiet --collect --unit="$unit" --service-type=exec \
    -p AllowedCPUs=0-1 -p CPUQuota=175% -p MemoryMax=2G -p TasksMax=128 \
    -p RuntimeMaxSec=180 -p WorkingDirectory="$work" \
    /usr/bin/env IMAGE_DATA="$work/run-$trial" IMAGE_LISTEN="127.0.0.1:$port" \
    IMAGE_VIPS="$work/vips-env/bin/vips" IMAGE_VIPSHEADER="$work/vips-env/bin/vipsheader" \
    IMAGE_WORKERS=2 IMAGE_HEAVY_WORKERS=1 IMAGE_VIPS_THREADS=1 IMAGE_PROBE_WORKERS=2 \
    IMAGE_DOWNLOAD_SLOTS=64 IMAGE_PER_CREDENTIAL_DOWNLOADS=24 \
    IMAGE_UPLOAD_SLOTS=8 IMAGE_PER_CREDENTIAL_UPLOADS=2 IMAGE_PER_CREDENTIAL_JOBS=8 \
    IMAGE_PER_CREDENTIAL_RUNNING=2 IMAGE_QUEUE=32 IMAGE_WORKING_MEMORY=1500000000 \
    "${argv[@]}"
trap 'systemctl stop "$unit" >/dev/null 2>&1 || true' EXIT
ready=0
for ((attempt=0; attempt<100; attempt++)); do
    if curl -fsS --max-time 1 "http://127.0.0.1:$port/readyz" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep .2
done
if [[ $ready == 0 ]]; then
    journalctl -u "$unit" --no-pager -n 25
    exit 1
fi
cg=$(systemctl show "$unit" --property=ControlGroup --value)
taskset -c 2 nice -n 8 "$work/py/bin/python" "$work/benchmarks/compare.py" \
    --port "$port" --cgroup "/sys/fs/cgroup$cg" --seconds "$seconds" \
    --fixtures "$work/fixtures" --out "$work/$trial.json" --label "$service" "$@"
