#!/usr/bin/env bash
set -euo pipefail

# injetar_latencia.sh - simples helper para adicionar/remover netem no container alvo
# Uso:
#   ./injetar_latencia.sh add <container> [delay] [jitter] [loss]
#   ./injetar_latencia.sh del <container>
# Exemplos:
#   ./injetar_latencia.sh add sensor_A 2000ms 50ms 5%
#   ./injetar_latencia.sh del sensor_A

ACTION=${1:-}
CONTAINER=${2:-sensor_A}
DELAY=${3:-2000ms}
JITTER=${4:-50ms}
LOSS=${5:-5%}

if [[ -z "$ACTION" ]]; then
  echo "Usage: $0 add|del <container> [delay] [jitter] [loss]"
  exit 2
fi

# helper to check tc availability
function check_tc() {
  if ! docker exec "$CONTAINER" which tc >/dev/null 2>&1; then
    echo "Warning: 'tc' not found inside container $CONTAINER. You may need to install 'iproute2' in the image or run the command on the host." >&2
    return 1
  fi
  return 0
}

case "$ACTION" in
  add)
    echo "Applying netem on $CONTAINER: delay=$DELAY jitter=$JITTER loss=$LOSS"
    check_tc || true
    docker exec "$CONTAINER" tc qdisc add dev eth0 root netem delay "$DELAY" "$JITTER" loss "$LOSS" || {
      echo "Failed to add qdisc. It may already exist. Try running 'del' first." >&2
      exit 1
    }
    ;;
  del)
    echo "Removing netem on $CONTAINER"
    docker exec "$CONTAINER" tc qdisc del dev eth0 root || true
    ;;
  *)
    echo "Unknown action: $ACTION" >&2
    echo "Usage: $0 add|del <container> [delay] [jitter] [loss]"
    exit 2
    ;;
esac
