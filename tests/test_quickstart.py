import re
import unittest
from pathlib import Path


class QuickstartTest(unittest.TestCase):
    def test_dotenv_examples_are_copyable(self):
        readme = (Path(__file__).resolve().parents[1] / "README.md").read_text()
        blocks = re.findall(r"^```dotenv\n(.*?)^```", readme, re.M | re.S)
        self.assertTrue(blocks)
        for block in blocks:
            for line in block.splitlines():
                if line and not line.startswith("#"):
                    self.assertRegex(line, r'^[A-Z_]+="[^"]+"(?:\s+#.*)?$')
