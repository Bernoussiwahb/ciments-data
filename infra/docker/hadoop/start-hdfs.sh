#!/usr/bin/env bash
set -euo pipefail

role="${1:-}"

if [[ "${role}" == "namenode" ]]; then
  if [[ ! -f /data/hdfs/namenode/current/VERSION ]]; then
    hdfs namenode -format -force -nonInteractive
  fi
  exec hdfs namenode
fi

if [[ "${role}" == "datanode" ]]; then
  exec hdfs datanode
fi

echo "Unknown HDFS role: ${role}" >&2
exit 2
