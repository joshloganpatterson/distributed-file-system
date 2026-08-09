#!/usr/bin/env bash
# End-to-end demo: upload, kill a node, watch the coordinator detect it and restore 3 copies,
# while downloads keep working.
set -u
cd "$(dirname "$0")/.."
CP="build/classes:lib/sqlite-jdbc.jar"
DFS="java -cp $CP dfs.client.DfsClient"

cleanup() {
  pkill -f 'dfs.coordinator.Coordinator' 2>/dev/null
  pkill -f 'dfs.node.StorageNode' 2>/dev/null
}
trap cleanup EXIT
cleanup; sleep 1
rm -rf data logs; mkdir -p data logs

# Poll until N nodes report ALIVE. Never "sleep and hope" - wait for the condition itself.
wait_for_nodes() {
  local want=$1 waited=0
  while [ $waited -lt 60 ]; do
    if [ "$($DFS nodes 2>/dev/null | grep -c ALIVE)" -ge "$want" ]; then return 0; fi
    sleep 1; waited=$((waited+1))
  done
  echo "cluster did not come up"; exit 1
}

echo "### starting coordinator + 4 nodes"
java -cp "$CP" dfs.coordinator.Coordinator config/coordinator.properties > logs/coordinator.log 2>&1 &
for n in 1 2 3 4; do
  java -cp "$CP" dfs.node.StorageNode config/node$n.properties > logs/node$n.log 2>&1 &
done
wait_for_nodes 4
echo "    4 nodes alive"

echo
echo "### uploading 10MB file"
head -c 10485760 /dev/urandom > /tmp/test.bin
BEFORE=$(sha256sum < /tmp/test.bin)
$DFS upload /tmp/test.bin test.bin

echo
echo "### chunk placement on disk"
for n in 1 2 3 4; do echo "  node-$n: $(ls data/node-$n 2>/dev/null | wc -l) chunks"; done

echo
echo "### download with all nodes healthy"
$DFS download test.bin /tmp/out1.bin
[ "$BEFORE" = "$(sha256sum < /tmp/out1.bin)" ] && echo "  checksum MATCHES" || echo "  checksum MISMATCH"

echo
echo "### killing node-2"
pkill -f 'config/node2.properties'
sleep 8   # 3 missed heartbeats = 6s, then a repair scan

echo "### node status"
$DFS nodes

echo
echo "### download while node-2 is dead"
$DFS download test.bin /tmp/out2.bin
[ "$BEFORE" = "$(sha256sum < /tmp/out2.bin)" ] && echo "  checksum MATCHES" || echo "  checksum MISMATCH"

sleep 5
echo
echo "### chunk placement after self-healing"
for n in 1 2 3 4; do echo "  node-$n: $(ls data/node-$n 2>/dev/null | wc -l) chunks"; done

echo
echo "### coordinator log"
cat logs/coordinator.log