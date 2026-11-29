#!/usr/bin/env bash
set -eo pipefail

export DEBIAN_FRONTEND=noninteractive
APT_GET_LOCK_TIMEOUT_SECONDS="${APT_GET_LOCK_TIMEOUT_SECONDS:-600}"

# =============================================================================
# install_llvm.sh — Install LLVM across all CI platforms
#
# Usage:
#   ./install_llvm.sh [MODE]
#
# MODE is an optional privilege-escalation prefix (e.g. "sudo").
# If empty, commands run unprivileged (useful inside containers).
#
# Reads LLVM_VERSION.sh for LLVM_VERSION (major, e.g. "21") and
# LLVM_FULL_VERSION (e.g. "21.1.8").
#
# Environment variables:
#   LLVM_INSTALL_DIR  — Where to unpack tarball installs (default: /usr/local/llvm)
# =============================================================================

OS_TYPE=$(uname -s)
ARCH=$(uname -m)

# Source LLVM_VERSION (major) and LLVM_FULL_VERSION (e.g. 21.1.8)
source "$(dirname "${BASH_SOURCE[0]}")/LLVM_VERSION.sh"
LLVM_VER="${LLVM_VERSION}"
LLVM_FULL_VER="${LLVM_FULL_VERSION}"

INSTALL_DIR="${LLVM_INSTALL_DIR:-/usr/local/llvm}"
MODE="${1:-}"

# Download and unpack the official LLVM tarball into $INSTALL_DIR.
# Works on any glibc-based Linux. Will NOT work on musl/Alpine.
install_from_tarball() {
    local tarball_name
    case "$ARCH" in
        x86_64)  tarball_name="LLVM-${LLVM_FULL_VER}-Linux-X64.tar.xz" ;;
        aarch64) tarball_name="LLVM-${LLVM_FULL_VER}-Linux-ARM64.tar.xz" ;;
        *)       echo "ERROR: unsupported arch ${ARCH}"; return 1 ;;
    esac

    local url="https://github.com/llvm/llvm-project/releases/download/llvmorg-${LLVM_FULL_VER}/${tarball_name}"

    echo ">>> Downloading LLVM ${LLVM_FULL_VER} from ${url}"

    local tmpdir
    tmpdir=$(mktemp -d)
    curl -fSL --retry 3 -o "${tmpdir}/${tarball_name}" "$url"

    echo ">>> Extracting to ${INSTALL_DIR}..."
    $MODE mkdir -p "$INSTALL_DIR"
    $MODE tar -xf "${tmpdir}/${tarball_name}" -C "$INSTALL_DIR" --strip-components=1
    rm -rf "$tmpdir"

    export_path_gha
    echo ">>> LLVM ${LLVM_FULL_VER} installed to ${INSTALL_DIR}"
}

# Wire up $INSTALL_DIR/bin for GitHub Actions and the current shell.
export_path_gha() {
    local bindir="${INSTALL_DIR}/bin"
    if [[ -n "${GITHUB_PATH:-}" ]]; then
        echo "${bindir}" >> "$GITHUB_PATH"
    fi
    if [[ -n "${GITHUB_ENV:-}" ]]; then
        echo "LIBCLANG_PATH=${INSTALL_DIR}/lib" >> "$GITHUB_ENV"
    fi
    export PATH="${bindir}:${PATH}"
    export LIBCLANG_PATH="${INSTALL_DIR}/lib"
}

llvm_major() {
    { "$1" --version 2>/dev/null || true; } | head -1 | sed -En \
        -e 's/.*[Vv]ersion[[:space:]]+([0-9]+).*/\1/p' \
        -e 's/.*[[:space:]]LLD[[:space:]]+([0-9]+).*/\1/p' \
        -e 's/^LLD[[:space:]]+([0-9]+).*/\1/p'
}

# The official LLVM tarballs are built on Ubuntu 22.04 and need GLIBCXX_3.4.30
# from libstdc++. EL9 (GCC 11) stops at 3.4.29, so a tarball clang cannot even
# start there: "version `GLIBCXX_3.4.30' not found (required by clang-21)".
TARBALL_MIN_GLIBCXX="3.4.30"
tarball_runtime_ok() {
    local lib
    lib=$(ls /usr/lib64/libstdc++.so.6 /usr/lib/*-linux-gnu/libstdc++.so.6 2>/dev/null | head -1)
    [[ -n "$lib" ]] || return 0  # nothing to check against; let the tarball try
    grep -aq "GLIBCXX_${TARBALL_MIN_GLIBCXX}" "$lib"
}

# Keep whatever clang the distro ships, for bindgen's libclang only: LTO needs
# clang-${LLVM_VER} and stays off (task-get-config sets enable_lto accordingly).
accept_native_libclang() {
    command -v clang &>/dev/null || return 1
    [[ -n "${GITHUB_ENV:-}" ]] && echo "LIBCLANG_PATH=/usr/lib64" >> "$GITHUB_ENV"
    export LIBCLANG_PATH=/usr/lib64
}

accept_native_llvm() {
    local clang_cmd="$1"
    local lld_cmd="$2"

    command -v "$clang_cmd" &>/dev/null || return 1
    command -v "$lld_cmd" &>/dev/null || return 1

    local actual
    actual=$(llvm_major "$clang_cmd")
    [[ "$actual" == "$LLVM_VER" ]] || return 1

    # RHEL-family puts shared libs in /usr/lib64, except for side-by-side LLVM
    # packages (EPEL's clang21) that use their own libdir; expose it for
    # bindgen/clang-sys.
    local libdir=/usr/lib64 cfg_libdir=""
    if command -v "llvm-config-${LLVM_VER}" &>/dev/null; then
        cfg_libdir=$("llvm-config-${LLVM_VER}" --libdir 2>/dev/null || true)
        if [[ -n "$cfg_libdir" ]] && compgen -G "${cfg_libdir}/libclang*.so*" >/dev/null; then
            libdir="$cfg_libdir"
        fi
    fi
    [[ -n "${GITHUB_ENV:-}" ]] && echo "LIBCLANG_PATH=${libdir}" >> "$GITHUB_ENV"
    export LIBCLANG_PATH="$libdir"
}

# On EL8 LLVM ${LLVM_VER} and the newer default are versions of the same
# packages, so any later `dnf update` or `dnf install clang` (other modules'
# bootstrap scripts do both) silently moves them to the newer LLVM and breaks
# LTO. Lock the installed LLVM packages at their current versions.
lock_llvm_packages() {
    $MODE dnf install -y python3-dnf-plugin-versionlock >/dev/null 2>&1 || return 1
    local pkgs
    pkgs=$(rpm -qa --qf '%{NAME}-%{VERSION}-%{RELEASE}\n' 'clang*' 'llvm*' 'lld*' 'libomp*' 'compiler-rt*' 2>/dev/null)
    [[ -n "$pkgs" ]] || return 1
    # shellcheck disable=SC2086
    $MODE dnf versionlock add $pkgs >/dev/null 2>&1
}

# EPEL carries LLVM ${LLVM_VER} side by side with the distro's newer default
# (EL9 only ships the newer one), under versioned package names.
install_epel_llvm() {
    $MODE dnf install -y epel-release dnf-plugins-core >/dev/null 2>&1 || return 1
    $MODE dnf config-manager --set-enabled crb >/dev/null 2>&1 \
        || $MODE dnf config-manager --set-enabled powertools >/dev/null 2>&1 || true
    $MODE dnf install -y --nobest "clang${LLVM_VER}" "clang${LLVM_VER}-devel" \
        "lld${LLVM_VER}" "llvm${LLVM_VER}" 2>/dev/null
}

# ---------------------------------------------------------------------------
# Source the macOS profile updater if present.
# ---------------------------------------------------------------------------
if [[ "$OS_TYPE" == "Darwin" ]]; then
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    if [[ -f "${SCRIPT_DIR}/macos_update_profile.sh" ]]; then
        source "${SCRIPT_DIR}/macos_update_profile.sh"
    fi
fi

# ---------------------------------------------------------------------------
# Detect distro and install.
# ---------------------------------------------------------------------------
install_llvm() {
    # ----- macOS (Homebrew) ---------------------------------------------------
    if [[ "$OS_TYPE" == "Darwin" ]]; then
        echo ">>> macOS — installing via Homebrew"
        brew install "llvm@${LLVM_VER}"

        local brew_prefix llvm_bin
        brew_prefix=$(brew --prefix)
        llvm_bin="${brew_prefix}/opt/llvm@${LLVM_VER}/bin"

        if type update_profile &>/dev/null; then
            [[ -f ~/.bash_profile ]] && update_profile ~/.bash_profile "$llvm_bin"
            [[ -f ~/.zshrc ]]        && update_profile ~/.zshrc "$llvm_bin"
        fi
        [[ -n "${GITHUB_PATH:-}" ]] && echo "${llvm_bin}" >> "$GITHUB_PATH"
        return 0
    fi

    # ----- Linux: detect distro -----------------------------------------------
    local distro="" distro_version=""
    if [[ -f /etc/os-release ]]; then
        distro=$(. /etc/os-release && echo "${ID:-unknown}")
        distro_version=$(. /etc/os-release && echo "${VERSION_ID:-}")
    fi
    # The GHA Alpine workaround rewrites /etc/os-release ID; detect via apk.
    if [[ -f /etc/alpine-release ]] && command -v apk &>/dev/null; then
        distro="alpine"
        distro_version=$(cat /etc/alpine-release)
    fi

    echo ">>> Detected distro=${distro} version=${distro_version} arch=${ARCH}"

    case "$distro" in

    # ----- Debian / Ubuntu (apt.llvm.org) ------------------------------------
    ubuntu|debian)
        echo ">>> Using apt.llvm.org"
        $MODE apt-get -o DPkg::Lock::Timeout="$APT_GET_LOCK_TIMEOUT_SECONDS" update -qq
        $MODE apt-get -o DPkg::Lock::Timeout="$APT_GET_LOCK_TIMEOUT_SECONDS" install -y --no-install-recommends \
            lsb-release wget software-properties-common gnupg ca-certificates
        wget -qO /tmp/llvm.sh https://apt.llvm.org/llvm.sh
        chmod +x /tmp/llvm.sh
        $MODE /tmp/llvm.sh "$LLVM_VER"
        rm -f /tmp/llvm.sh
        ;;

    # ----- Alpine Linux (apk) ------------------------------------------------
    alpine)
        echo ">>> Alpine Linux — trying apk packages"
        # Alpine 3.23+ has llvm21 in main; 3.22 only has llvm20.
        # Official tarballs are glibc-based and won't work here.
        if $MODE apk add --no-cache "llvm${LLVM_VER}" "clang${LLVM_VER}" "lld${LLVM_VER}" 2>/dev/null; then
            echo ">>> Installed llvm${LLVM_VER} from Alpine repos"
        elif $MODE apk add --no-cache llvm clang lld; then
            echo ">>> Installed default llvm/clang (may not be version ${LLVM_VER})"
        else
            echo "ERROR: No LLVM package available. Upgrade to Alpine 3.23+ or use edge."
            return 1
        fi
        ;;

    # ----- DNF-based (Rocky and AlmaLinux) ------
    rocky|almalinux)
        # Try native distro packages first — they're built against the system
        # glibc/libstdc++ so no version-mismatch issues with the tarball.
        if $MODE dnf install -y --nobest --skip-broken \
                "clang-${LLVM_VER}" "lld-${LLVM_VER}" "clang-devel-${LLVM_VER}" 2>/dev/null \
                && accept_native_llvm "clang-${LLVM_VER}" "lld-${LLVM_VER}"; then
            echo ">>> Installed clang-${LLVM_VER} from native dnf repos"
        # EL8 keeps LLVM ${LLVM_VER} in AppStream as version ${LLVM_VER}.x of the
        # unversioned packages, not as clang-${LLVM_VER}.
        elif $MODE dnf install -y --nobest --skip-broken \
                "clang-${LLVM_VER}.*" "lld-${LLVM_VER}.*" "clang-devel-${LLVM_VER}.*" "llvm-${LLVM_VER}.*" 2>/dev/null \
                && accept_native_llvm "clang-${LLVM_VER}" "lld-${LLVM_VER}"; then
            lock_llvm_packages \
                && echo ">>> Locked LLVM ${LLVM_VER}.x packages against later dnf updates" \
                || echo ">>> WARNING: could not lock LLVM ${LLVM_VER}.x packages; a later dnf update may replace them" >&2
            echo ">>> Installed clang ${LLVM_VER}.x from native dnf repos (versioned package spec)"
        elif install_epel_llvm && accept_native_llvm "clang-${LLVM_VER}" "lld-${LLVM_VER}"; then
            echo ">>> Installed clang ${LLVM_VER} from EPEL"
        elif $MODE dnf install -y --nobest --skip-broken clang lld clang-devel 2>/dev/null \
                && accept_native_llvm clang lld; then
            echo ">>> Installed default clang from native dnf repos (may not be ${LLVM_VER})"
        elif $MODE yum install -y clang lld clang-devel 2>/dev/null \
                && accept_native_llvm clang lld; then
            echo ">>> Installed clang from native yum repos"
        elif ! tarball_runtime_ok; then
            # The dnf attempts above already installed the distro clang; a second
            # install is a no-op and makes the dependency explicit.
            $MODE dnf install -y --nobest --skip-broken clang lld clang-devel 2>/dev/null || true
            if accept_native_libclang; then
                echo ">>> libstdc++ lacks GLIBCXX_${TARBALL_MIN_GLIBCXX}; the LLVM ${LLVM_VER} tarball cannot run here."
                echo ">>> Keeping the distro's clang $(llvm_major clang) for bindgen; LTO is unavailable on this platform."
            else
                echo "ERROR: no usable clang: the distro has no LLVM ${LLVM_VER} and the official tarball needs GLIBCXX_${TARBALL_MIN_GLIBCXX}" >&2
                return 1
            fi
        else
            echo ">>> Native packages unavailable or wrong LLVM major — falling back to official tarball"
            install_from_tarball
        fi
        ;;

    # ----- Everything else: official tarball ----------------------------------
    # CentOS, RHEL, Fedora, Amazon Linux, Mariner, Azure Linux
    *)
        echo ">>> ${distro} ${distro_version} — installing from official tarball"
        install_from_tarball
        ;;

    esac
}

install_llvm

echo ""
echo ">>> Verifying..."
if command -v "clang-${LLVM_VER}" &>/dev/null; then
    "clang-${LLVM_VER}" --version
elif command -v clang &>/dev/null; then
    clang --version
elif [[ -x "${INSTALL_DIR}/bin/clang" ]]; then
    "${INSTALL_DIR}/bin/clang" --version
else
    echo "WARNING: clang not found on PATH. You may need to add ${INSTALL_DIR}/bin to PATH."
fi
