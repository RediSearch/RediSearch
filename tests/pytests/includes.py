# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

import sys
import os
from RLTest import Defaults
import platform
import sysconfig

if sys.version_info > (3, 0):
    Defaults.decode_responses = True


UNSTABLE = os.getenv('UNSTABLE', '0') == '1'
SANITIZER = os.getenv('SANITIZER', '')
CLUSTER = os.getenv('REDIS_STANDALONE', '1') == '0'
VALGRIND = os.getenv('VALGRIND', '0') == '1'
CODE_COVERAGE = os.getenv('CODE_COVERAGE', '0') == '1'
NO_LIBEXT = os.getenv('NO_LIBEXT', '0') == '1'
CI = os.getenv('CI', '') != ''
GHA = os.getenv('GITHUB_ACTIONS', '') != ''
TEST_DEBUG = os.getenv('TEST_DEBUG', '0') == '1'
REJSON = os.getenv('REJSON', '0') == '1'
BUILD_INTEL_SVS_OPT = os.getenv('BUILD_INTEL_SVS_OPT', '0') in ('1', 'yes')
EXTENDED_PYTESTS = not os.getenv('QUICK', '0') == '1'
RS_TEST_ENTERPRISE = os.getenv('RS_TEST_ENTERPRISE', '0') == '1'
REQUIRE_MEMORY_API = os.getenv('REQUIRE_MEMORY_API', '0') == '1'

system=platform.system()
OS =  'macos' if system == 'Darwin' else system
MUSL = 'musl' in (sysconfig.get_config_var('MULTIARCH') or '')
