#!/usr/bin/env bash
# Print '#' comment lines describing the machine and build, for the top of a CSV.
# Usage: machine_info.sh "<exact build command>"
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

cpu=$(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -1)
threads=$(nproc)
cores=$(lscpu -p=CORE,SOCKET 2>/dev/null | grep -v '^#' | sort -u | wc -l)
ram=$(awk '/^MemTotal/ {printf "%.1f GiB", $2/1048576}' /proc/meminfo)
wsl=$( (timeout 20 wsl.exe --version </dev/null 2>/dev/null || true) | tr -d '\000\r' | sed '/^[[:space:]]*$/d' | paste -sd ';' - | sed 's/;/; /g')
dirty=$(git status --porcelain | wc -l)

echo "# cpu: $cpu"
echo "# cores/threads visible to WSL: $cores/$threads"
echo "# ram visible to WSL: $ram"
echo "# uname: $(uname -srvmo)"
echo "# wsl: ${wsl:-WSL2 (wsl.exe --version not available)}"
echo "# compiler: $(go version) (selected by go.mod; go on PATH is $(cd / && go version | cut -d' ' -f3))"
echo "# build: ${1:-not given}"
echo "# environment: GOMAXPROCS=${GOMAXPROCS:-default}, GOGC=${GOGC:-default}, GOFLAGS=${GOFLAGS:-none}, ulimit -n $(ulimit -n)"
echo "# date: $(date -Is)"
echo "# git: $(git rev-parse HEAD) on $(git rev-parse --abbrev-ref HEAD), $dirty uncommitted paths"
echo "# load average at start: $(cut -d' ' -f1-3 /proc/loadavg)"
echo "# note: WSL2 is a virtual machine; timings can be noisy"
