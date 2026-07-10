#!/usr/bin/env bash
set -euo pipefail

# partir_rede.sh - cria ou reverte uma partição de rede para containers especificados
# Uso:
#   ./partir_rede.sh partition <container1> [container2 ...]
#   ./partir_rede.sh revert <container1> [container2 ...]
# Exemplo:
#   ./partir_rede.sh partition semaforo_3 semaforo_4
#   ./partir_rede.sh revert semaforo_3 semaforo_4

CMD=${1:-}
shift || true
CONTAINERS=(${@:-semaforo_3 semaforo_4})
ISO_NET=rede_isolada
MAIN_NET=rede_trafego

if [[ -z "$CMD" ]]; then
  echo "Usage: $0 partition|revert <container1> [container2 ...]"
  exit 2
fi

case "$CMD" in
  partition)
    echo "Creating isolation network: $ISO_NET"
    docker network create "$ISO_NET" >/dev/null 2>&1 || true
    for c in "${CONTAINERS[@]}"; do
      echo "Disconnecting $c from $MAIN_NET (ignore errors if not connected)"
      docker network disconnect "$MAIN_NET" "$c" || true
      echo "Connecting $c to $ISO_NET"
      docker network connect "$ISO_NET" "$c" || true
    done
    ;;
  revert)
    for c in "${CONTAINERS[@]}"; do
      echo "Connecting $c back to $MAIN_NET"
      docker network connect "$MAIN_NET" "$c" || true
      echo "Disconnecting $c from $ISO_NET"
      docker network disconnect "$ISO_NET" "$c" || true
    done
    echo "Removing isolation network $ISO_NET"
    docker network rm "$ISO_NET" || true
    ;;
  *)
    echo "Unknown command: $CMD" >&2
    echo "Usage: $0 partition|revert <container1> [container2 ...]"
    exit 2
    ;;
esac
