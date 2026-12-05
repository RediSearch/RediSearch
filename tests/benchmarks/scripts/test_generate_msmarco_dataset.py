#!/usr/bin/env python3
# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import contextlib
import csv
import gzip
import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("generate_msmarco_dataset.py")

TEXT_FIELDS = ("url", "title", "headings", "body")

SOURCE_DOC = {
    "docid": "msmarco_doc_00_0",
    "url": "http://example.com/a\\/b",
    "title": 'He said "hello world" today',
    "headings": "First heading\nSecond heading\r\nThird heading\rFourth heading",
    "body": 'printf("done\\n"); C:\\Users\\name\r\nnext line',
}

STORED_TEXT = {
    "url": "http://example.com/a\\/b",
    "title": 'He said "hello world" today',
    "headings": "First heading Second heading Third heading Fourth heading",
    "body": 'printf("done\\n"); C:\\Users\\name next line',
}


def load_generator_module():
    spec = importlib.util.spec_from_file_location("generate_msmarco_dataset", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read_commands(path):
    """Parse a SETUP.csv the way ftsb does: one command per physical line."""
    lines = path.read_bytes().decode("utf-8").split("\n")
    return [next(csv.reader([line.rstrip("\r")])) for line in lines if line]


def generate_setup(generator, tmp, doc_format):
    shards_dir = Path(tmp) / "shards"
    shards_dir.mkdir(exist_ok=True)
    with gzip.open(shards_dir / "msmarco_doc_00.gz", "wt", encoding="utf-8") as shard:
        shard.write(json.dumps(SOURCE_DOC) + "\n")

    setup_file = Path(tmp) / f"{doc_format}.csv"
    with contextlib.redirect_stdout(io.StringIO()):
        generator.generate_setup_commands_from_shards(
            shards_dir=shards_dir,
            tar_path=None,
            output_file=setup_file,
            doc_limit=10,
            doc_format=doc_format,
        )
    return read_commands(setup_file)


class GenerateMsMarcoDatasetTextTest(unittest.TestCase):
    def test_each_line_break_becomes_one_space(self):
        generator = load_generator_module()

        self.assertEqual(generator.normalize_text("a\r\nb\nc\rd"), "a b c d")

    def test_hash_command_stores_the_source_text(self):
        generator = load_generator_module()

        with tempfile.TemporaryDirectory() as tmp:
            commands = generate_setup(generator, tmp, "hash")

        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertEqual(command[3], "HSET")
        fields = dict(zip(command[5::2], command[6::2]))
        self.assertEqual({name: fields[name] for name in TEXT_FIELDS}, STORED_TEXT)

    def test_json_command_stores_the_same_text_as_hash(self):
        generator = load_generator_module()

        with tempfile.TemporaryDirectory() as tmp:
            commands = generate_setup(generator, tmp, "json")

        self.assertEqual(len(commands), 1)
        command = commands[0]
        self.assertEqual(command[3], "JSON.SET")
        document = json.loads(command[6])
        self.assertEqual({name: document[name] for name in TEXT_FIELDS}, STORED_TEXT)


if __name__ == "__main__":
    unittest.main()
