#!/bin/bash
# 刷新 TRAMS/TMS 频道列表，避免上游签名 token 过期导致 /smt/* 返回 404
set -u
CFG=/var/snap/docker/common/var-lib-docker/volumes/tms-data/_data/config.json
DID=$(python3 -c "import json;print(json.load(open(\"$CFG\")).get(\"device_id\",\"\"))" 2>/dev/null)
[ -z "$DID" ] && { echo "$(date "+%F %T") config.json 读取 device_id 失败"; exit 1; }
TOKEN=$(docker inspect tms --format "{{range .Config.Env}}{{println .}}{{end}}" | grep "^ADMIN_TOKEN=" | cut -d= -f2-)
CK=$(mktemp)
trap "rm -f $CK" EXIT
curl -s -m 15 -c "$CK" -o /dev/null -d "token=$TOKEN" http://127.0.0.1:5000/login
RES=$(curl -s -m 90 -b "$CK" -X POST -H "Content-Type: application/json" -d "{\"device_id\":\"$DID\"}" http://127.0.0.1:5000/api/config)
echo "$(date "+%F %T") refresh did=$DID -> $RES"
