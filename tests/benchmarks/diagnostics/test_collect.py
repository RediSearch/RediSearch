# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import json
import subprocess
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError

import collect


class CollectorTest(unittest.TestCase):
    def setUp(self):
        self.ec2 = Mock()
        self.ec2.get_console_output.return_value = {"Output": "Kernel panic - not syncing: test"}
        self.logs = Mock()
        self.logs.exceptions.ResourceAlreadyExistsException = type("AlreadyExists", (ClientError,), {})
        self.logs.put_log_events.return_value = {}
        self.install = self.enter_patch(collect, "install", return_value=True)
        self.enter_patch(collect, "discover", return_value={"InstanceId": "i-test"})
        clients = {"ec2": self.ec2, "logs": self.logs}
        self.enter_patch(collect.boto3, "client", side_effect=lambda name, **kwargs: clients[name])
        self.enter_patch(collect.signal, "signal")

    def enter_patch(self, obj, name, **options):
        patcher = patch.object(obj, name, **options)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def poll(self, count):
        class EndPolling(Exception):
            pass

        self.enter_patch(collect.time, "sleep", side_effect=[None] * (count - 1) + [EndPolling])
        with self.assertRaises(EndPolling):
            collect.collect(Namespace(instance_connect=False, run_id=1, sha="test", started=0), Path("."))

    def test_install_during_stream_creation_outage(self):
        error = ClientError({"Error": {"Code": "ThrottlingException"}}, "CreateLogStream")
        self.logs.create_log_stream.side_effect = error
        self.poll(2)
        self.install.assert_called_once()
        self.assertEqual(self.logs.create_log_stream.call_count, 2)

    def test_install_during_delivery_outage(self):
        error = ClientError({"Error": {"Code": "ThrottlingException"}}, "PutLogEvents")
        self.logs.put_log_events.side_effect = error
        self.poll(2)
        self.install.assert_called_once()
        self.assertEqual(self.logs.put_log_events.call_count, 2)

    def test_kernel_delivery_during_ssh_outage(self):
        self.install.side_effect = subprocess.CalledProcessError(255, "ssh")
        self.poll(2)
        self.assertEqual(self.install.call_count, 2)
        self.logs.put_log_events.assert_called_once()
        event, = self.logs.put_log_events.call_args.kwargs["logEvents"]
        self.assertEqual(json.loads(event["message"])["message"], "kernel panic")
