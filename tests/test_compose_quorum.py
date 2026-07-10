import re
import unittest
from pathlib import Path


class ComposeQuorumConfigTests(unittest.TestCase):
    def test_semaforos_receive_quorum_override(self) -> None:
        compose_text = Path("docker-compose.yml").read_text(encoding="utf-8")

        for service_name in ["semaforo-1", "semaforo-2", "semaforo-3", "semaforo-4"]:
            service_block = re.search(
                rf"  {re.escape(service_name)}:\n(?P<body>(?:    .*\n)+)",
                compose_text,
            )
            self.assertIsNotNone(service_block, f"Service {service_name} not found")
            self.assertRegex(
                service_block.group("body"),
                r"(?m)^\s+- QUORUM_MINIMO=.*$",
                msg=f"{service_name} is not receiving QUORUM_MINIMO",
            )


if __name__ == "__main__":
    unittest.main()
