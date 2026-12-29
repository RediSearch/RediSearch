#!/usr/bin/env bash
set -eo pipefail
export DEBIAN_FRONTEND=noninteractive
MODE=$1 # whether to install using sudo or not

apt_install git wget build-essential openssl libssl-dev \
        rsync unzip curl gdb

# A GCC built from source (as in the gcc:* images) keeps a fixincludes copy of
# pthread.h that goes stale when glibc is updated (new PTHREAD_COND_INITIALIZER
# layout) and shadows the system header; drop it. Distro GCC has no such copy.
_sh "fixed_dir=\"\$(gcc -print-file-name=include-fixed 2>/dev/null || true)\"; if [ \"\${fixed_dir#/}\" != \"\$fixed_dir\" ] && [ -f \"\$fixed_dir/pthread.h\" ]; then echo \"Removing stale fixincludes header \$fixed_dir/pthread.h\"; $MODE rm -f \"\$fixed_dir/pthread.h\"; fi"

# Need clang for LTO
source "$(dirname "${BASH_SOURCE[0]}")/install_llvm.sh" $MODE
