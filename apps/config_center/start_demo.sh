#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RPC_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BUILD_DIR="$RPC_ROOT/build"

if [ ! -x "$BUILD_DIR/config_web_gateway" ]; then
  echo "Building project first..."
  cmake -S "$RPC_ROOT" -B "$BUILD_DIR" -DCMAKE_BUILD_TYPE=Release
  cmake --build "$BUILD_DIR" -j4
fi

cleanup() {
  echo ""
  echo "Stopping Mini-Nacos demo cluster..."
  kill $PID_WEB $PID_CFG1 $PID_BROKER $PID_REG 2>/dev/null || true
  wait 2>/dev/null || true
  echo "Stopped."
}
trap cleanup INT TERM EXIT

# Clean up any previous demo instances to avoid SO_REUSEPORT split-brain
pkill -f "registry_server|topic_broker_server|config_server|config_web_gateway" 2>/dev/null || true
sleep 0.2

cd "$RPC_ROOT"
"$BUILD_DIR/registry_server" >/tmp/mini_nacos_reg.log 2>&1 &
PID_REG=$!
"$BUILD_DIR/topic_broker_server" >/tmp/mini_nacos_broker.log 2>&1 &
PID_BROKER=$!
sleep 0.4

"$BUILD_DIR/config_server" 9101 /tmp/pulseconfig_data.json >/tmp/pulseconfig_cfg1.log 2>&1 &
PID_CFG1=$!
sleep 0.4

echo "============================================================"
echo " PulseConfig Demo Started! (Powered by PulseNet + PulseRPC)"
echo "   RegistryServer : 127.0.0.1:8080"
echo "   TopicBroker    : 127.0.0.1:7070"
echo "   ConfigServer   : 127.0.0.1:9101 (data: /tmp/pulseconfig_data.json)"
echo "   Web Console    : http://localhost:8085"
echo " Press Ctrl+C to stop all services."
echo "============================================================"

"$BUILD_DIR/config_web_gateway" 8085 127.0.0.1 8080 127.0.0.1 7070 &
PID_WEB=$!
wait $PID_WEB
