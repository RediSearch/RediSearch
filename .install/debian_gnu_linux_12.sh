
#!/usr/bin/env bash
ARCH=$(uname -m)
export DEBIAN_FRONTEND=noninteractive
MODE=$1 # whether to install using sudo or not

$MODE apt update -qq
$MODE apt install -yqq git wget build-essential lcov openssl libssl-dev \
        rsync unzip curl libclang-dev gdb

# A GCC built from source (as in the gcc:* images) keeps a fixincludes copy of
# pthread.h that goes stale when glibc is updated (new PTHREAD_COND_INITIALIZER
# layout) and shadows the system header; drop it. Distro GCC has no such copy.
fixed_dir="$(gcc -print-file-name=include-fixed 2>/dev/null || true)"
if [ "${fixed_dir#/}" != "$fixed_dir" ] && [ -f "$fixed_dir/pthread.h" ]; then
    echo "Removing stale fixincludes header $fixed_dir/pthread.h"
    $MODE rm -f "$fixed_dir/pthread.h"
fi
