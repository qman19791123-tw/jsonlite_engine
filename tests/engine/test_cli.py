import json
import shutil
import tempfile
import unittest
from pathlib import Path

from jsonlite_engine.engine.cli import main as cli_main


class CLITests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-cli-")
        self.doc = Path(self.root) / "doc.json"
        self.doc.write_text('{"name": "a", "amount": 10}', encoding="utf-8")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_local_commands(self):
        self.assertEqual(
            cli_main(
                [
                    "create-table",
                    "--root",
                    self.root,
                    "items",
                    "--columns",
                    "name,amount",
                ]
            ),
            0,
        )
        self.assertEqual(
            cli_main(
                [
                    "put",
                    "--root",
                    self.root,
                    "items",
                    "a",
                    "--file",
                    str(self.doc),
                ]
            ),
            0,
        )
        self.assertEqual(
            cli_main(
                [
                    "get",
                    "--root",
                    self.root,
                    "items",
                    "a",
                    "--json",
                ]
            ),
            0,
        )
        self.assertEqual(
            cli_main(
                [
                    "find",
                    "--root",
                    self.root,
                    "items",
                    "--json",
                ]
            ),
            0,
        )
        self.assertEqual(
            cli_main(
                [
                    "aggregate",
                    "--root",
                    self.root,
                    "items",
                    "amount",
                    "--agg",
                    "sum",
                    "--json",
                ]
            ),
            0,
        )
        export = Path(self.root) / "out.json"
        self.assertEqual(
            cli_main(
                [
                    "export",
                    "--root",
                    self.root,
                    "items",
                    "--file",
                    str(export),
                ]
            ),
            0,
        )
        self.assertEqual(len(json.loads(export.read_text(encoding="utf-8"))), 1)

    def test_backup_restore(self):
        self.assertEqual(
            cli_main(
                [
                    "create-table",
                    "--root",
                    self.root,
                    "items",
                    "--columns",
                    "name",
                ]
            ),
            0,
        )
        backup = Path(self.root) / "backup"
        self.assertEqual(cli_main(["backup", self.root, "--to", str(backup)]), 0)
        restored = Path(self.root) / "restored"
        self.assertEqual(
            cli_main(
                [
                    "restore",
                    str(backup),
                    "--to",
                    str(restored),
                ]
            ),
            0,
        )
        self.assertTrue((restored / "manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
