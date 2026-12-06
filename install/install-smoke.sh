#!/usr/bin/env bash
#
# Test harness for install/install.sh. Exercises the installer as a black box against a local file://
# stub release tree, so no network is touched: platform detection and its four-tuple mapping, the
# unsupported-platform refusals (Windows/musl/unknown — the AC17 negatives, which must exit non-zero and
# leave no binary behind), sha256 verification (a mismatch must refuse), the TAPSTATE_INSTALL_DIR seam,
# and an idempotent re-run. A fake `uname` (and, for the musl case, a fake `ldd`) placed first on PATH
# drives the platform each run sees. Exit 0 iff every check passes.
set -uo pipefail
# Every case here runs the real installer, and the installer's default event endpoint is the
# production one. A harness that forgets to override it posts a forged install for each case it runs
# -- 29 from one run of this file -- into the very denominator that endpoint exists to collect, and
# not one of them is distinguishable from a real install afterwards. Point the default at a port
# nothing listens on: the send is refused instantly and the installer swallows it, exactly as it does
# for a user who is offline. A case that wants to observe an event still sets its own URL.
export TAPSTATE_TELEMETRY_URL="${TAPSTATE_TELEMETRY_URL:-http://127.0.0.1:1/e}"
# Cleared rather than defaulted. One case below is about what an install reports when nothing set a
# channel at all, and a value inherited from whatever started this suite would make that case an
# assertion about the caller instead of about the installer.
unset TAPSTATE_TELEMETRY_CHANNEL

HERE="$(cd "$(dirname "$0")" && pwd)"
INSTALL_SH="$HERE/install.sh"
# The version under test is the script's own pin, so these fixtures can never drift from the default
# a bare run installs; and the pin itself is held to pom.xml the same way the quickstart's is.
VERSION="$(sed -n 's/^PINNED_VERSION="\(.*\)"$/\1/p' "$INSTALL_SH")"
[ -n "$VERSION" ] || { printf 'cannot read PINNED_VERSION from %s\n' "$INSTALL_SH" >&2; exit 1; }
POM_VERSION="$(sed -n 's/.*<revision>\(.*\)<\/revision>.*/\1/p' "$HERE/../pom.xml" | head -1)"
if [ "$VERSION" != "$POM_VERSION" ]; then
  printf 'FAIL  pinned version %s does not match pom.xml revision %s -- bump install.sh\n' "$VERSION" "$POM_VERSION" >&2
  exit 1
fi

PASS=0; FAIL=0
ok()  { printf '  PASS  %s\n' "$1"; PASS=$((PASS + 1)); }
bad() { printf '  FAIL  %s\n' "$1"; FAIL=$((FAIL + 1)); }

sha256_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi; }

# --- a stub release tree: <stub>/download/v<ver>/tapstate-<ver>-<platform>.tar.gz (+ .sha256) --------
STUB="$(mktemp -d)"
trap 'rm -rf "$STUB"' EXIT
make_asset() {   # $1 = platform label; the fake binary echoes its platform so a test can prove the mapping
  platform="$1"
  d="$STUB/download/v$VERSION"; mkdir -p "$d"
  stage="$(mktemp -d)"
  mkdir -p "$stage/tapstate-cli-$VERSION/bin" "$stage/tapstate-cli-$VERSION/libexec"
  printf '#!/bin/sh\necho "tapstate %s %s"\n' "$VERSION" "$platform" > "$stage/tapstate-cli-$VERSION/bin/tapstate"
  chmod +x "$stage/tapstate-cli-$VERSION/bin/tapstate"
  printf '#!/bin/sh\necho mcp\n' > "$stage/tapstate-cli-$VERSION/libexec/tapstate-mcp"
  chmod +x "$stage/tapstate-cli-$VERSION/libexec/tapstate-mcp"
  echo license > "$stage/LICENSE"; echo notice > "$stage/NOTICE"
  asset="tapstate-$VERSION-$platform.tar.gz"
  tar -czf "$d/$asset" -C "$stage" "tapstate-cli-$VERSION" LICENSE NOTICE
  ( cd "$d" && sha256_of "$asset" > "$asset.sha256" )
  rm -rf "$stage"
}
for p in darwin-arm64 darwin-x64 linux-x64 linux-arm64; do make_asset "$p"; done

# run install.sh seeing a fake platform. args: OS ARCH MUSL(glibc|musl) INSTALL_DIR [VERSION]
# The fifth argument is the version this platform reports about itself -- a macOS product version on
# Darwin, a glibc version on Linux -- installed as a fake `sw_vers` or `ldd` accordingly, which is what
# drives the recommended-version notice. Leaving it empty means the run sees whatever this machine has
# (on Linux, no sw_vers at all), the same as every test written before the notice existed.
run_install() {
  local fos="$1" farch="$2" fmusl="$3" idir="$4" fver="${5:-}" shim
  shim="$(mktemp -d)"
  cat > "$shim/uname" <<EOF
#!/bin/sh
case "\$1" in
  -s) echo "$fos" ;;
  -m) echo "$farch" ;;
  *)  echo unknown ;;
esac
EOF
  chmod +x "$shim/uname"
  if [ -n "$fver" ]; then
    case "$fos" in
      Darwin) printf '#!/bin/sh\necho "%s"\n' "$fver" > "$shim/sw_vers"; chmod +x "$shim/sw_vers" ;;
      # the real banner's shape, package suffix and all, so the parse is tested against what ldd prints
      Linux)  printf '#!/bin/sh\necho "ldd (Ubuntu GLIBC %s-0ubuntu8.7) %s"\n' "$fver" "$fver" > "$shim/ldd"
              chmod +x "$shim/ldd" ;;
    esac
  fi
  # written last so the musl case wins: is_musl reads this same ldd, and refusing musl comes first
  if [ "$fmusl" = musl ]; then
    printf '#!/bin/sh\necho "musl libc (x86_64)\\nVersion 1.2.4"\n' > "$shim/ldd"
    chmod +x "$shim/ldd"
  fi
  OUT="$(PATH="$shim:$PATH" \
         TAPSTATE_VERSION="$VERSION" \
         TAPSTATE_BASE_URL="file://$STUB" \
         TAPSTATE_INSTALL_DIR="$idir" \
         sh "$INSTALL_SH" 2>&1)"
  RC=$?
  rm -rf "$shim"
}

printf '\033[1minstall smoke — %s\033[0m\n' "$INSTALL_SH"

# --- positive: the four supported tuples map correctly and install a runnable binary ----------------
for triple in "Darwin arm64 darwin-arm64" "Darwin x86_64 darwin-x64" "Linux x86_64 linux-x64" "Linux aarch64 linux-arm64"; do
  # shellcheck disable=SC2086
  set -- $triple
  idir="$(mktemp -d)/bin"
  run_install "$1" "$2" glibc "$idir"
  if [ "$RC" -eq 0 ] && [ -L "$idir/tapstate" ] \
     && [ -x "$idir/versions/$VERSION/bin/tapstate" ] \
     && [ -x "$idir/versions/$VERSION/libexec/tapstate-mcp" ] \
     && "$idir/tapstate" | grep -q "tapstate $VERSION $3"; then
    ok "maps $1/$2 -> $3 and installs an executable bundle with an atomic stable entry"
  else
    bad "install $1/$2 (want $3) rc=$RC: $OUT"
  fi
done

# --- detect-only: --print-platform maps and prints the tuple, downloading and writing nothing -------
# The demo bootstrap (quickstart.sh) reuses this to gate on the platform before it fetches anything, so
# an unsupported platform leaves the working directory untouched. It must print only the tuple, need no
# network (no version resolution), and create no install directory.
detect_shim="$(mktemp -d)"
# shellcheck disable=SC2016
printf '#!/bin/sh\ncase "$1" in -s) echo Darwin ;; -m) echo arm64 ;; *) echo unknown ;; esac\n' > "$detect_shim/uname"
chmod +x "$detect_shim/uname"
idir="$(mktemp -d)/bin"
out="$(PATH="$detect_shim:$PATH" TAPSTATE_INSTALL_DIR="$idir" sh "$INSTALL_SH" --print-platform 2>&1)"; rc=$?
if [ "$rc" -eq 0 ] && [ "$out" = darwin-arm64 ] && [ ! -e "$idir/tapstate" ] && [ ! -d "$idir" ]; then
  ok "--print-platform prints the tuple and downloads/writes nothing"
else
  bad "--print-platform (rc=$rc, out='$out', install dir present=$( [ -e "$idir" ] && echo yes || echo no ))"
fi
# and unsupported platforms still fail loudly in detect-only mode, pointing the user elsewhere
cat > "$detect_shim/uname" <<'EOF'
#!/bin/sh
case "$1" in -s) echo MINGW64_NT-10.0 ;; -m) echo x86_64 ;; *) echo unknown ;; esac
EOF
chmod +x "$detect_shim/uname"
idir="$(mktemp -d)/bin"
out="$(PATH="$detect_shim:$PATH" TAPSTATE_INSTALL_DIR="$idir" sh "$INSTALL_SH" --print-platform 2>&1)"; rc=$?
rm -rf "$detect_shim"
if [ "$rc" -ne 0 ] && [ ! -e "$idir" ] && printf '%s' "$out" | grep -qiE 'wsl|source'; then
  ok "--print-platform on an unsupported platform fails loudly and writes nothing"
else
  bad "--print-platform unsupported (rc=$rc, out='$out')"
fi

# --- the declared platform list: what a release is checked against -----------------------------------
# The release manifest check asks the installer which platforms it can serve, and fails a release whose
# assets do not match. So the list has to be answerable on a machine no build exists for -- the check
# runs on one runner and speaks for all four -- and it has to be the same list detect_platform maps
# onto, which the four positive cases above already prove by installing through it.
unsupported_shim="$(mktemp -d)"
cat > "$unsupported_shim/uname" <<'EOF'
#!/bin/sh
case "$1" in -s) echo Plan9 ;; -m) echo sparc ;; *) echo unknown ;; esac
EOF
chmod +x "$unsupported_shim/uname"
idir="$(mktemp -d)/bin"
out="$(PATH="$unsupported_shim:$PATH" TAPSTATE_INSTALL_DIR="$idir" sh "$INSTALL_SH" --print-platforms 2>&1)"; rc=$?
rm -rf "$unsupported_shim"
expected="$(printf 'darwin-arm64\ndarwin-x64\nlinux-arm64\nlinux-x64')"
if [ "$rc" -eq 0 ] && [ "$out" = "$expected" ] && [ ! -e "$idir" ]; then
  ok "--print-platforms lists every published platform, from a machine that is not one of them"
else
  bad "--print-platforms (rc=$rc, out='$(printf '%s' "$out" | tr '\n' ' ')', install dir present=$( [ -e "$idir" ] && echo yes || echo no ))"
fi

# --- idempotent: an identical version retains the live bundle before updating the stable entry --------
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir"; rc1=$RC
printf '\n# immutable-version-sentinel\n' >> "$idir/versions/$VERSION/bin/tapstate"
run_install Darwin arm64 glibc "$idir"; rc2=$RC
if [ "$rc1" -eq 0 ] && [ "$rc2" -eq 0 ] && [ -L "$idir/tapstate" ] \
   && [ -x "$idir/versions/$VERSION/bin/tapstate" ] \
   && [ -x "$idir/versions/$VERSION/libexec/tapstate-mcp" ] \
   && grep -q 'immutable-version-sentinel' "$idir/versions/$VERSION/bin/tapstate"; then
  ok "re-run retains the complete immutable version bundle (exit 0, stable entry intact)"
else
  bad "re-run replaced or damaged the immutable version bundle (rc1=$rc1 rc2=$rc2): $OUT"
fi

# --- AC17 negatives: unsupported platforms refuse, non-zero, no binary left behind ------------------
neg() {   # OS ARCH MUSL grep-for label
  local idir; idir="$(mktemp -d)/bin"
  run_install "$1" "$2" "$3" "$idir"
  if [ "$RC" -ne 0 ] && printf '%s' "$OUT" | grep -qiE "$4" && [ ! -e "$idir/tapstate" ]; then
    ok "$5"
  else
    bad "$5 (rc=$RC, binary present=$( [ -e "$idir/tapstate" ] && echo yes || echo no )): $OUT"
  fi
}
neg "MINGW64_NT-10.0" x86_64  glibc 'wsl|source'         "refuses Git Bash / MinGW (points to WSL or source)"
neg "MSYS_NT-10.0"    x86_64  glibc 'wsl|source'         "refuses MSYS2 (points to WSL or source)"
neg "CYGWIN_NT-10.0"  x86_64  glibc 'wsl|source'         "refuses Cygwin (points to WSL or source)"
neg "Linux"           x86_64  musl  'musl'               "refuses musl libc (Alpine)"
neg "Linux"           riscv64 glibc 'architecture|riscv' "refuses an unknown architecture, never guesses"
neg "SunOS"           x86_64  glibc 'system|sunos'       "refuses an unknown OS, never guesses"

# --- sha256 verification: a mismatch refuses (does not silently install) -----------------------------
echo "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef  tapstate-$VERSION-darwin-arm64.tar.gz" \
  > "$STUB/download/v$VERSION/tapstate-$VERSION-darwin-arm64.tar.gz.sha256"
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir"
if [ "$RC" -ne 0 ] && [ ! -e "$idir/tapstate" ] && printf '%s' "$OUT" | grep -qiE 'checksum|sha256|verif'; then
  ok "refuses to install when the sha256 does not match the download"
else
  bad "sha256 mismatch not refused (rc=$RC): $OUT"
fi
make_asset darwin-arm64   # restore the good checksum

# --- the pinned default over HTTP: no TAPSTATE_VERSION -> PINNED_VERSION, end to end ----------------
# A bare run must not consult /releases/latest at all: that redirect names only full releases, so it
# cannot see a prerelease, and the pinned default is the whole point. The stub still answers the
# redirect -- with a deliberately wrong version -- so a script that quietly went back to asking it
# installs the wrong thing here and fails. The stub double-forks and publishes its port + pid.
if command -v python3 >/dev/null 2>&1; then
  cat > "$STUB/httpstub.py" <<'PY'
import http.server, os, socketserver, sys
root = sys.argv[1]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        host, port = self.server.server_address
        if self.path == "/releases/latest":
            self.send_response(302)
            self.send_header("Location", "http://%s:%d/releases/tag/v9999.0.0" % (host, port))
            self.end_headers(); return
        if self.path.startswith("/releases/tag/"):
            self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers(); return
        if self.path.startswith("/releases/download/"):
            local = root + self.path[len("/releases"):]
            if os.path.isfile(local):
                data = open(local, "rb").read()
                self.send_response(200); self.send_header("Content-Length", str(len(data))); self.end_headers()
                self.wfile.write(data); return
        self.send_response(404); self.end_headers()
    def log_message(self, *a):
        pass
srv = socketserver.TCPServer(("127.0.0.1", 0), H)
with open(sys.argv[3], "w") as f:
    f.write(str(srv.server_address[1]))
if os.fork() > 0:
    os._exit(0)
os.setsid()
with open(sys.argv[4], "w") as f:
    f.write(str(os.getpid()))
srv.serve_forever()
PY
  python3 "$STUB/httpstub.py" "$STUB" "$VERSION" "$STUB/port" "$STUB/pid"
  port="$(cat "$STUB/port")"
  shim="$(mktemp -d)"
  # the $1 is the fake uname script's own argument — it must stay literal here.
  # shellcheck disable=SC2016
  printf '#!/bin/sh\ncase "$1" in -s) echo Darwin ;; -m) echo arm64 ;; *) echo unknown ;; esac\n' > "$shim/uname"
  chmod +x "$shim/uname"
  idir="$(mktemp -d)/bin"
  out="$(PATH="$shim:$PATH" TAPSTATE_VERSION='' TAPSTATE_BASE_URL="http://127.0.0.1:$port/releases" \
         TAPSTATE_INSTALL_DIR="$idir" sh "$INSTALL_SH" 2>&1)"; rc=$?
  if [ -f "$STUB/pid" ]; then kill "$(cat "$STUB/pid")" 2>/dev/null || true; fi
  rm -rf "$shim"
  if [ "$rc" -eq 0 ] && [ -x "$idir/tapstate" ] && printf '%s' "$out" | grep -q "tapstate $VERSION" \
     && printf '%s\n' "$out" | grep -Fq "$idir/tapstate add source --id my_db --connector mysql"; then
    ok "a bare run installs the pinned version over HTTP and recommends add source"
  else
    bad "pinned-default install failed (rc=$rc): $out"
  fi
else
  printf '  SKIP  pinned-default over HTTP (python3 not available)\n'
fi

# --- the explicit legacy release needs the scaffold command it shipped ------------------------------
legacy_version=0.4.5
VERSION="$legacy_version" make_asset darwin-arm64
idir="$(mktemp -d)/bin"
VERSION="$legacy_version" run_install Darwin arm64 glibc "$idir"
if [ "$RC" -eq 0 ] && [ -x "$idir/versions/$legacy_version/bin/tapstate" ] \
   && printf '%s\n' "$OUT" | grep -Fq "$idir/tapstate new --kind source --id my_db --connector mysql"; then
  ok "installing $legacy_version recommends new --kind source"
else
  bad "legacy scaffold command for $legacy_version (rc=$RC): $OUT"
fi

# --- the recommended macOS version: said out loud, never enforced -----------------------------------
# A native binary carries the deployment target of the machine that built it, so an older macOS may not
# load it -- and when that happens it happens at launch, from dyld, far from the install that caused it.
# So the installer says so. It does not refuse: unlike the platforms above, a binary for this one exists,
# and whether to try it is the user's call. Every case below therefore asserts the install *succeeded*;
# what varies is only whether the notice was printed. The recommendation belongs to the release (build
# machines move between releases), so it is published alongside the assets and read from there.
MINIMUMS="$STUB/download/v$VERSION/platform-minimums.txt"
FLOOR=
set_floor() { FLOOR="$1"; printf 'darwin-arm64 macos %s\ndarwin-x64 macos %s\n' "$1" "$1" > "$MINIMUMS"; }

# Detect the notice by a phrase only it carries. Matching on the version alone would be fooled by a
# temp path that happens to contain the same digits.
noticed() { printf '%s' "$OUT" | grep -q 'may not launch'; }

say() {   # MACOS_VERSION EXPECT(notice|quiet) LABEL
  local idir said; idir="$(mktemp -d)/bin"
  run_install Darwin arm64 glibc "$idir" "$1"
  if [ "$RC" -ne 0 ] || [ ! -x "$idir/tapstate" ]; then
    bad "$3 -- the install must never be refused (rc=$RC): $OUT"; return
  fi
  if noticed; then said=notice; else said=quiet; fi
  if [ "$said" != "$2" ]; then
    bad "$3 (wanted $2, got $said): $OUT"; return
  fi
  # a notice that does not name both versions leaves the reader to guess which macOS this needs
  if [ "$2" = notice ] && ! { printf '%s' "$OUT" | grep -qF "$FLOOR" && printf '%s' "$OUT" | grep -qF "$1"; }; then
    bad "$3 -- notice names neither the recommendation nor the running version: $OUT"; return
  fi
  ok "$3"
}

set_floor 15.0
say 14.7 notice "says so below the recommended version, and installs anyway, naming both versions"
say 15.0 quiet  "stays quiet on exactly the recommended version"
say 15.5 quiet  "stays quiet on a newer macOS in the same major"
say 26.1 quiet  "stays quiet on a higher major -- the version the next runner generation will publish"

# Version fields are numbers, not text, and both directions of getting that wrong are covered. Compared
# as text, 15.9 sorts above 15.10 -- so the machine that most needs telling would hear nothing -- and a
# bare "15" sorts below "15.0", which would nag a machine sitting exactly on the recommendation. Neither
# is hypothetical: macOS reports both shapes, and minor versions do reach double digits.
set_floor 15.10
say 15.9 notice "says so for 15.9 against a 15.10 recommendation (fields compared as numbers, not as text)"
set_floor 15.0
say 15 quiet "stays quiet on a bare major equal to the recommendation (an absent field counts as zero)"

# Each platform carries its own recommendation, and the two darwin legs are built on separate machines
# that need not move in step. The line is selected by the platform tuple, not by being first in the file.
printf 'darwin-arm64 macos 15.0\ndarwin-x64 macos 26.0\n' > "$MINIMUMS"
idir="$(mktemp -d)/bin"
run_install Darwin x86_64 glibc "$idir" 15.5
if [ "$RC" -eq 0 ] && [ -x "$idir/tapstate" ] && noticed && printf '%s' "$OUT" | grep -qF 26.0; then
  ok "reads the recommendation of the platform being installed, not whichever line comes first"
else
  bad "platform-keyed lookup (rc=$RC, noticed=$(noticed && echo yes || echo no)): $OUT"
fi
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir" 15.5
if [ "$RC" -eq 0 ] && [ -x "$idir/tapstate" ] && ! noticed; then
  ok "the same file leaves arm64 at 15.5 alone, whose own recommendation is lower"
else
  bad "arm64 nagged by the x64 recommendation (rc=$RC): $OUT"
fi

# a macOS recommendation says nothing about Linux, which has no sw_vers and no entry in the file
idir="$(mktemp -d)/bin"
run_install Linux x86_64 glibc "$idir"
if [ "$RC" -eq 0 ] && [ -x "$idir/tapstate" ] && ! noticed; then
  ok "a macOS recommendation does not reach a Linux install"
else
  bad "linux install saw the macOS notice (rc=$RC): $OUT"
fi

# --- the other platform's requirement travels the same path, told apart by the requirement field ------
# A Linux binary is tied to the newest glibc symbols it references rather than to an OS version, so its
# line names `glibc` and the running version comes from ldd. One code path serves both, which is what
# lets a release add a requirement this installer has never heard of: it is passed by, not guessed at.
printf 'linux-x64 glibc 2.34\nlinux-arm64 glibc 2.34\n' > "$MINIMUMS"

lsay() {   # GLIBC_VERSION EXPECT(notice|quiet) LABEL
  local idir said; idir="$(mktemp -d)/bin"
  run_install Linux x86_64 glibc "$idir" "$1"
  if [ "$RC" -ne 0 ] || [ ! -x "$idir/tapstate" ]; then
    bad "$3 -- the install must never be refused (rc=$RC): $OUT"; return
  fi
  if noticed; then said=notice; else said=quiet; fi
  if [ "$said" != "$2" ]; then
    bad "$3 (wanted $2, got $said): $OUT"; return
  fi
  if [ "$2" = notice ] && ! { printf '%s' "$OUT" | grep -qF 2.34 && printf '%s' "$OUT" | grep -qF "$1"; }; then
    bad "$3 -- notice names neither the recommendation nor the running version: $OUT"; return
  fi
  ok "$3"
}

lsay 2.31 notice "says so below the recommended glibc, and installs anyway, naming both versions"
lsay 2.34 quiet  "stays quiet on exactly the recommended glibc"
lsay 2.39 quiet  "stays quiet on a newer glibc"

# a requirement this installer does not implement is passed by in silence -- the seam that lets a later
# release publish something older installers were never taught to check
printf 'linux-x64 gizmo 9.9\n' > "$MINIMUMS"
idir="$(mktemp -d)/bin"
run_install Linux x86_64 glibc "$idir" 2.31
if [ "$RC" -eq 0 ] && [ -x "$idir/tapstate" ] && ! noticed; then
  ok "a requirement this installer does not know is passed by, not guessed at"
else
  bad "unknown requirement kind must produce no notice (rc=$RC): $OUT"
fi

# a release that publishes no minimums has nothing to compare against, and must not invent one
rm -f "$MINIMUMS"
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir" 14.7
if [ "$RC" -eq 0 ] && [ -x "$idir/tapstate" ] && ! noticed; then
  ok "a release without published minimums installs silently (nothing to compare against)"
else
  bad "missing minimums must produce no notice (rc=$RC): $OUT"
fi

# --- the CPU the x86-64 binary needs: a build choice nothing downstream can see ----------------------
# Every case above asks whether the machine is old in a way the installer can measure -- an OS version,
# a glibc. There is a third way to be too old, and it is the one nothing here can see: a native image is
# compiled for a CPU feature set, and on AMD64 native-image's default requires AVX, AVX2, BMI1, BMI2 and
# FMA. A machine without them does not get a slower CLI, it gets one that cannot start at all -- the
# image refuses, so the CLI never runs and the runtime's own diagnosis ("The current machine does not
# support all of the following CPU features that are required by the image") surfaces only on the
# machine that is already broken. Reported from an Ivy Bridge Xeon where every container came up healthy
# and the CLI could not run.
#
# The feature set is a build flag in cli/pom.xml's native profile, which is where this reads it. A
# binary exists only inside the release job, and by the time one does the choice has already been made;
# the installer meanwhile publishes linux-x64 and darwin-x64 with no way of knowing what was chosen.
POM="$HERE/../cli/pom.xml"
[ -r "$POM" ] || { printf 'cannot read %s\n' "$POM" >&2; exit 1; }
# The build args, with XML comments removed: an option written inside one is passed to nobody, so a
# commented-out flag must not be what this reads.
ARGS="$(sed -e 's/<!--.*-->//g' -e '/<!--/,/-->/d' "$POM")"
# Features named on their own are added to whatever the baseline chose -- native-image's own words are
# "in addition to -march" -- so a right baseline beside one of these is not the CPU that gets built.
# Matched with a `case` and not `grep -q`: under `pipefail` a grep that matches and exits early leaves
# its writer with SIGPIPE, and the pipeline then reports 141, which reads a match as no match.
case "$ARGS" in
  *CPUFeatures=?*)
    bad "cli/pom.xml's native profile passes -H:CPUFeatures, whose features are in addition to the baseline, so the CPU the CLI needs is not the one -march names" ;;
  *)
    # Either spelling reaches native-image; -H:MicroArchitecture is the name it prints for the option.
    march="$(printf '%s\n' "$ARGS" | sed -nE 's/.*<buildArg>-(march|H:MicroArchitecture)=([^<]*)<\/buildArg>.*/\2/p' | head -1)"
    case "$march" in
      compatibility)
        ok "the x86-64 CLI is built for a CPU baseline that predates AVX2 (-march=$march)" ;;
      "")
        bad "cli/pom.xml's native profile pins no CPU baseline, so the CLI is built for native-image's default, which needs AVX2/BMI2/FMA -- a CPU without them cannot start it" ;;
      *)
        # One profile builds every platform this release publishes, so a name is usable only if it is
        # valid on all of them, and `compatibility` is the only one that is.
        bad "the CLI is built with -march=$march, which is not the baseline every published platform can run (compatibility is the only name valid on all of them, and the only one that needs no AVX2/BMI2/FMA)" ;;
    esac ;;
esac

# --- the tap alias: opt-in shortcut, never a second copy of the binary --------------------------------
# `tapstate` stays the only real command; `tap` exists to save keystrokes. It is a link to the same
# target the stable entry points at, so an upgrade moves both at once -- two independent copies would
# drift the moment a version directory is replaced.
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir"
if [ -L "$idir/tap" ] \
   && [ "$(readlink "$idir/tap")" = "$(readlink "$idir/tapstate")" ]; then
  ok "installs a tap alias resolving to the same target as tapstate"
else
  bad "tap alias missing or pointing elsewhere: tap=$(readlink "$idir/tap" 2>/dev/null) tapstate=$(readlink "$idir/tapstate" 2>/dev/null)"
fi

# An upgrade must move the alias too. Creating it only on a first install leaves `tap` pointing into a
# version directory the installer has since deleted -- a dangling link that reports "no such file".
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir"
FIRST_VERSION="$VERSION"
VERSION=9.9.9; make_asset darwin-arm64        # a second release in the same stub tree
run_install Darwin arm64 glibc "$idir"
VERSION="$FIRST_VERSION"
if [ -L "$idir/tap" ] && [ -e "$idir/tap" ] \
   && [ "$(readlink "$idir/tap")" = "$(readlink "$idir/tapstate")" ]; then
  ok "an upgrade moves the alias with the stable entry rather than stranding it"
else
  bad "alias stranded after upgrade: tap=$(readlink "$idir/tap" 2>/dev/null) (exists: $([ -e "$idir/tap" ] && echo yes || echo no))"
fi

# A machine that already has a `tap` on PATH (node-tap ships one) keeps it. The installer must say so:
# skipping silently leaves the user with no alias and no idea why.
idir="$(mktemp -d)/bin"
occupied="$(mktemp -d)"
printf '#!/bin/sh\necho "not tapstate"\n' > "$occupied/tap"; chmod +x "$occupied/tap"
OUT="$(PATH="$occupied:$PATH" \
       TAPSTATE_VERSION="$VERSION" \
       TAPSTATE_BASE_URL="file://$STUB" \
       TAPSTATE_INSTALL_DIR="$idir" \
       sh "$INSTALL_SH" 2>&1)"; RC=$?
# The message has to be looked for by a phrase that cannot appear by accident: grepping for "tap"
# alone passes on any line mentioning tapstate, so this assertion would hold before the feature exists.
if [ "$RC" -eq 0 ] && [ ! -e "$idir/tap" ] && printf '%s' "$OUT" | grep -q 'already on PATH'; then
  ok "leaves an existing tap alone and says why the alias was skipped"
else
  bad "existing tap not respected or skip not explained rc=$RC: $OUT"
fi
rm -rf "$occupied"

# A foreign `tap` sitting in the install directory itself. PATH cannot see it whenever that directory
# is not on PATH -- which is the default this installer prints instructions about -- so a check that
# asks PATH alone finds nothing and the mv overwrites someone else's file.
idir="$(mktemp -d)/bin"
mkdir -p "$idir"
printf '#!/bin/sh\necho "not tapstate"\n' > "$idir/tap"; chmod +x "$idir/tap"
before="$(cat "$idir/tap")"
OUT="$(TAPSTATE_VERSION="$VERSION" TAPSTATE_BASE_URL="file://$STUB" TAPSTATE_INSTALL_DIR="$idir" \
       sh "$INSTALL_SH" 2>&1)"; RC=$?
if [ "$RC" -eq 0 ] && [ ! -L "$idir/tap" ] && [ "$(cat "$idir/tap")" = "$before" ] \
   && printf '%s' "$OUT" | grep -q 'is not ours'; then
  ok "a foreign tap inside the install directory is left untouched, and the skip says so"
else
  bad "local foreign tap was overwritten or the skip not explained rc=$RC: $OUT (is-link: $([ -L "$idir/tap" ] && echo yes || echo no))"
fi

# And the mirror image: our own alias must still be upgraded when some other tap precedes it on PATH.
# Deciding on PATH alone skipped the upgrade there, leaving the shortcut pointing into a version
# directory this script deletes on the way out -- a dangling command, produced by an installer that
# reported success.
#
# The second install has to be a different release, or the case proves nothing: install the same
# version twice and the alias matches whether or not it was rewritten, so the skipped-upgrade bug
# passes. The stub tree already carries 9.9.9 for exactly this.
idir="$(mktemp -d)/bin"
run_install Darwin arm64 glibc "$idir"
occupied="$(mktemp -d)"
printf '#!/bin/sh\necho "not tapstate"\n' > "$occupied/tap"; chmod +x "$occupied/tap"
FIRST_VERSION="$VERSION"
VERSION=9.9.9; make_asset darwin-arm64
PATH="$occupied:$PATH" run_install Darwin arm64 glibc "$idir"
VERSION="$FIRST_VERSION"
if [ "$RC" -eq 0 ] && [ "$(readlink "$idir/tap")" = "versions/9.9.9/bin/tapstate" ]; then
  ok "our own alias is upgraded to the new release even when another tap precedes it on PATH"
else
  bad "own alias not upgraded past a PATH conflict rc=$RC: tap=$(readlink "$idir/tap" 2>/dev/null)"
fi
rm -rf "$occupied"

# A crafted link that matches the shape but escapes the directory. The ownership test is a glob, so
# `..` is the way through it; adopting such a link means replacing a file this installation does not
# own, which is the same failure the plain foreign case covers, reached by a different road.
idir="$(mktemp -d)/bin"
mkdir -p "$idir"
elsewhere="$(mktemp -d)"
printf '#!/bin/sh\necho "not tapstate"\n' > "$elsewhere/tapstate"; chmod +x "$elsewhere/tapstate"
ln -s "versions/../../..$elsewhere/bin/tapstate" "$idir/tap"
target_before="$(readlink "$idir/tap")"
run_install Darwin arm64 glibc "$idir"
if [ "$RC" -eq 0 ] && [ "$(readlink "$idir/tap")" = "$target_before" ] \
   && printf '%s' "$OUT" | grep -q 'is not ours'; then
  ok "a link that matches the shape but escapes the directory is not adopted"
else
  bad "traversal link adopted rc=$RC: now=$(readlink "$idir/tap" 2>/dev/null) was=$target_before"
fi
rm -rf "$elsewhere"

# The alias is staged under a temporary name and moved into place, so a run that dies between the two
# must not leave that name behind. This drives the failure with an `mv` that refuses the alias move --
# the same window an interrupt opens, reached deterministically -- and then looks for the dot-file. The
# work area is a temp dir nobody sees again; this one lands in a directory the user keeps forever.
idir="$(mktemp -d)/bin"
shim="$(mktemp -d)"
cat > "$shim/mv" <<'SHIM'
#!/bin/sh
# Refuse only the alias staging move; everything else this installer does must still work, or the
# case would prove that a broken mv breaks the install rather than that the trap cleans up.
case "$*" in *.tap.*) exit 1 ;; esac
exec /bin/mv "$@"
SHIM
chmod +x "$shim/mv"
OUT="$(PATH="$shim:$PATH" \
       TAPSTATE_VERSION="$VERSION" \
       TAPSTATE_BASE_URL="file://$STUB" \
       TAPSTATE_INSTALL_DIR="$idir" \
       sh "$INSTALL_SH" 2>&1)"; RC=$?
STRANDED="$(find "$idir" -maxdepth 1 -name '.tap.*' 2>/dev/null | wc -l | tr -d ' ')"
if [ "$RC" -ne 0 ] && [ "$STRANDED" = 0 ]; then
  ok "an aborted alias move leaves no staged dot-file behind"
else
  bad "staged alias stranded or the abort was not detected rc=$RC stranded=$STRANDED: $OUT"
fi
rm -rf "$shim"

# --- the install event: what it carries, when it fires, and when it must not ------------------------
# A local sink stands in for the endpoint, so these run with no network and no credentials. Each case
# asserts on what actually arrived, not on what the script claims it sends. The sink and the wait for
# its port are in _event-sink.sh beside this file, which the quickstart smoke sources as well.
#
# The sink is a fixture, and a fixture that never started is one failure that says so. Reading a port it
# never published points every case below at an endpoint with no port, and each of them then fails as
# though the installer had sent the wrong thing: a sink that did not start, reported as defects in the
# thing this suite exists to test.
# shellcheck source=install/_event-sink.sh
. "$HERE/_event-sink.sh"
# This section's lines are bracketed in the output. install-smoke-test.sh reads the sink's verdict from
# between the two markers alone, so a case elsewhere in this file that fails for its own reasons is not
# reported a second time as though the sink had failed.
printf '  ----  install event cases\n'
if ! command -v python3 >/dev/null 2>&1; then
  bad "install event: python3 is needed for the local sink"
elif ! start_sink; then
  bad "install event: the local sink $SINK_FAILURE, so none of the install-event cases ran"
  stop_sink
else
  # A second stub version, so "which version did it report" has two possible answers. With only the
  # pinned one in the tree the assertion cannot fail, and the field it guards is what makes the funnel
  # per-version at all.
  OTHER_VERSION=9.9.9
  _real_version="$VERSION"; VERSION="$OTHER_VERSION"; make_asset darwin-arm64; VERSION="$_real_version"

  beacon_reset() { : > "$SINK_DIR/log"; rm -f "$SINK_DIR/default-target"; }
  beacon_count() { grep -c . "$SINK_DIR/log" 2>/dev/null | tr -d ' '; }
  beacon_field() { sed -n "s/.*\"$1\":\"\([^\"]*\)\".*/\1/p" "$SINK_DIR/log" | head -1; }

  # run the installer with an explicit version and arbitrary args, capturing stderr separately
  # $1 install_dir  $2 version  $3 stderr_file  $4 stdout_file  rest: args to install.sh
  # Extra environment goes through `env` on purpose. Writing ${EV_ENV} among the assignment prefixes
  # does not work: bash parses assignments before expanding, so the expanded text becomes the command
  # name and the run dies -- which is a failure shaped exactly like "nothing was sent".
  ev_run() {
    local idir="$1" fver="$2" errf="$3" outf="$4"; shift 4
    local shim; shim="$(mktemp -d)"
    # shellcheck disable=SC2016
    printf '#!/bin/sh\ncase "$1" in -s) echo Darwin ;; -m) echo arm64 ;; *) echo unknown ;; esac\n' > "$shim/uname"
    chmod +x "$shim/uname"
    # Default-endpoint controls record the selected production target and redirect it to our sink.
    # An incorrect send is observable without allowing the smoke to reach production.
    if [ "${EV_URL+x}" = x ]; then
      cat > "$shim/curl" <<'SHIM'
#!/usr/bin/env bash
args=("$@")
last=$((${#args[@]} - 1))
if [ "${args[$last]}" = https://install.tapstate.dev/e ]; then
  printf '%s\n' "${args[$last]}" > "$EV_DEFAULT_TARGET"
  args[$last]="$EV_SINK_URL"
fi
exec "$EV_REAL_CURL" "${args[@]}"
SHIM
      chmod +x "$shim/curl"
    fi
    # shellcheck disable=SC2086
    env ${EV_ENV:-} \
      PATH="$shim:$PATH" \
      TAPSTATE_VERSION="$fver" \
      TAPSTATE_BASE_URL="file://$STUB" \
      TAPSTATE_INSTALL_DIR="$idir" \
      TAPSTATE_TELEMETRY_URL="${EV_URL-$SINK_URL}" \
      EV_REAL_CURL="$(command -v curl)" EV_SINK_URL="$SINK_URL" \
      EV_DEFAULT_TARGET="$SINK_DIR/default-target" \
      sh "$INSTALL_SH" "$@" >"$outf" 2>"$errf"
    rm -rf "$shim"
  }

  ev_err="$(mktemp)"
  ev_out="$(mktemp)"

  # version fidelity: the event carries what was actually installed, not the script's own pin. An
  # implementation reporting PINNED_VERSION is byte-identical on a default run, so only an explicit
  # TAPSTATE_VERSION separates the two -- and the per-version funnel rests entirely on this field.
  d1="$(mktemp -d)/bin"
  beacon_reset; ev_run "$d1" "$OTHER_VERSION" "$ev_err" "$ev_out"
  got="$(beacon_field version)"
  if [ "$got" = "$OTHER_VERSION" ]; then ok "install event carries the resolved version ($got)"
  else bad "install event version: expected $OTHER_VERSION, got '$got'"; fi
  if [ "$(beacon_field entrypoint)" = cli ]; then ok "install event defaults entrypoint=cli"
  else bad "install event entrypoint: got '$(beacon_field entrypoint)'"; fi
  first_id="$(beacon_field installation_id)"

  # idempotence: the same installation root keeps its id, so a reinstall is not a second install --
  # and the denominator is exactly "installs", so regenerating here inflates it.
  beacon_reset; ev_run "$d1" "$OTHER_VERSION" "$ev_err" "$ev_out"
  second_id="$(beacon_field installation_id)"
  if [ -n "$first_id" ] && [ "$first_id" = "$second_id" ]; then ok "installation_id survives a reinstall in place"
  else bad "installation_id changed on reinstall: '$first_id' -> '$second_id'"; fi

  # isolation: another installation root is another installation. This pins the semantics -- an id
  # written to a fixed $HOME path would hand back the same value here.
  d2="$(mktemp -d)/bin"
  beacon_reset; ev_run "$d2" "$OTHER_VERSION" "$ev_err" "$ev_out"
  other_id="$(beacon_field installation_id)"
  if [ -n "$other_id" ] && [ "$other_id" != "$first_id" ]; then ok "a second installation root gets its own id"
  else bad "second installation root reused the first id ('$other_id')"; fi

  # the channel: which side of the denominator this install falls on. The default has to be the
  # community one, because unset is the path every real machine takes.
  d_ch="$(mktemp -d)/bin"
  beacon_reset; ev_run "$d_ch" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ "$(beacon_field channel)" = community ]; then ok "install event defaults channel=community"
  else bad "install event channel: expected community by default, got '$(beacon_field channel)'"; fi

  d_ch2="$(mktemp -d)/bin"
  beacon_reset; EV_ENV="TAPSTATE_TELEMETRY_CHANNEL=internal" ev_run "$d_ch2" "$OTHER_VERSION" "$ev_err" "$ev_out"; EV_ENV=""
  if [ "$(beacon_field channel)" = internal ]; then ok "TAPSTATE_TELEMETRY_CHANNEL=internal marks the event as ours"
  else bad "TAPSTATE_TELEMETRY_CHANNEL=internal produced channel='$(beacon_field channel)'"; fi

  # A near miss is a community install, deliberately. Normalising it to "internal" would make a typo
  # in one of our own lanes invisible -- and an invisible typo in exactly this variable is the failure
  # the field exists to end. The lane is held to the exact word by a gate that reads the lane.
  d_ch3="$(mktemp -d)/bin"
  beacon_reset; EV_ENV="TAPSTATE_TELEMETRY_CHANNEL=interal" ev_run "$d_ch3" "$OTHER_VERSION" "$ev_err" "$ev_out"; EV_ENV=""
  if [ "$(beacon_field channel)" = community ]; then ok "a misspelt channel is community, not quietly internal"
  else bad "a misspelt channel produced channel='$(beacon_field channel)'"; fi

  # The sender owns this policy because a stale fork's workflow cannot inherit a newer fence.
  # Suppression keeps its installation identity; an explicit endpoint still observes the same channel.
  d_ci="$(mktemp -d)/bin"
  beacon_reset; EV_URL="" EV_ENV="GITHUB_ACTIONS=true GITHUB_EVENT_NAME=schedule" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ -x "$d_ci/tapstate" ] && [ -s "$d_ci/.installation-id" ] \
      && [ "$(beacon_count)" = 0 ] && [ ! -e "$SINK_DIR/default-target" ]; then
    ok "scheduled GitHub Actions installs keep an id without posting to the default endpoint"
  else bad "scheduled install did not complete with an id, or still selected a default POST"; fi
  if grep -q 'skip the default telemetry POST' "$ev_err" \
      && ! grep -q 'reports one anonymous install event' "$ev_err"; then
    ok "the scheduled default install discloses that its telemetry POST is skipped"
  else bad "the scheduled default install disclosure does not describe suppression"; fi
  ci_id="$(cat "$d_ci/.installation-id" 2>/dev/null)"
  beacon_reset; EV_URL="" EV_ENV="GITHUB_ACTIONS=true GITHUB_EVENT_NAME=schedule" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ -n "$ci_id" ] && [ "$(cat "$d_ci/.installation-id" 2>/dev/null)" = "$ci_id" ] \
      && [ "$(beacon_count)" = 0 ] && [ ! -e "$SINK_DIR/default-target" ]; then
    ok "a suppressed scheduled reinstall preserves its installation id"
  else bad "a suppressed scheduled reinstall changed its id or selected a POST"; fi

  beacon_reset; EV_ENV="GITHUB_ACTIONS=true GITHUB_EVENT_NAME=schedule" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ "$(beacon_count)" = 1 ] && [ "$(beacon_field installation_id)" = "$ci_id" ] \
      && [ "$(beacon_field channel)" = community ]; then
    ok "a scheduled install's explicit endpoint receives its existing id and community channel"
  else bad "an explicit scheduled endpoint was suppressed or its id/channel changed"; fi
  beacon_reset; EV_ENV="GITHUB_ACTIONS=true GITHUB_EVENT_NAME=schedule TAPSTATE_TELEMETRY_CHANNEL=internal" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ "$(beacon_count)" = 1 ] && [ "$(beacon_field channel)" = internal ]; then
    ok "a scheduled install's explicit internal channel stays internal"
  else bad "a scheduled install's explicit internal channel was changed or suppressed"; fi

  beacon_reset; EV_URL=https://install.tapstate.dev/e \
    EV_ENV="GITHUB_ACTIONS=true GITHUB_EVENT_NAME=schedule" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ "$(beacon_count)" = 1 ] && [ -s "$SINK_DIR/default-target" ] \
      && [ "$(beacon_field channel)" = community ]; then
    ok "a scheduled install honors an explicit production endpoint (intercepted locally)"
  else bad "a scheduled install did not honor its explicit production endpoint"; fi

  beacon_reset; EV_URL="" EV_ENV="GITHUB_ACTIONS=true GITHUB_EVENT_NAME=workflow_dispatch" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ "$(beacon_count)" = 1 ] && [ -s "$SINK_DIR/default-target" ] \
      && [ "$(beacon_field channel)" = community ]; then
    ok "manual GitHub Actions installs still use the default community endpoint"
  else bad "manual GitHub Actions default telemetry was suppressed or reclassified"; fi
  beacon_reset; EV_URL="" EV_ENV="GITHUB_ACTIONS=false GITHUB_EVENT_NAME=schedule" \
    ev_run "$d_ci" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if [ "$(beacon_count)" = 1 ] && [ -s "$SINK_DIR/default-target" ] \
      && [ "$(beacon_field channel)" = community ]; then
    ok "a schedule value outside GitHub Actions still uses the default community endpoint"
  else bad "a schedule value outside GitHub Actions changed default telemetry"; fi

  # opt-out: nothing sent AND nothing written. Skipping only the request still leaves an identifier on
  # the user's disk, and no network assertion would ever notice.
  d3="$(mktemp -d)/bin"
  beacon_reset; EV_ENV="TAPSTATE_TELEMETRY=off" ev_run "$d3" "$OTHER_VERSION" "$ev_err" "$ev_out"; EV_ENV=""
  if [ ! -x "$d3/tapstate" ]; then
    bad "TAPSTATE_TELEMETRY=off: the install itself did not happen, so this case proves nothing"
  elif [ "$(beacon_count)" = 0 ]; then ok "TAPSTATE_TELEMETRY=off sends nothing (install did complete)"
  else bad "TAPSTATE_TELEMETRY=off still sent $(beacon_count) event(s)"; fi
  if find "$d3" -name '*installation*id*' 2>/dev/null | grep -q .; then
    bad "TAPSTATE_TELEMETRY=off still wrote an id file"
  else ok "TAPSTATE_TELEMETRY=off writes no id file"; fi

  # the platform gate stays side-effect free: quickstart.sh calls it before every install, so a beacon
  # hung at script entry would double every install this ever measures.
  # The directory must already exist, which is the quickstart's real shape (TAPSTATE_INSTALL_DIR=$PWD,
  # the demo directory it is standing in). With a not-yet-created directory an unrelated guard inside
  # the sender also happens to suppress the event, and the case would pass while the defect it exists
  # to catch -- an event fired from the platform gate -- was present.
  d4="$(mktemp -d)/bin"; mkdir -p "$d4"
  beacon_reset; ev_run "$d4" "$OTHER_VERSION" "$ev_err" "$ev_out" --print-platform
  if [ "$(beacon_count)" = 0 ]; then ok "--print-platform sends no event"
  else bad "--print-platform sent $(beacon_count) event(s)"; fi

  # disclosure on stderr: quickstart.sh runs the installer with stdout dropped, so a disclosure written
  # to stdout is invisible on the path most first-time users take -- while a stdout-based test passes.
  d5="$(mktemp -d)/bin"
  beacon_reset; ev_run "$d5" "$OTHER_VERSION" "$ev_err" "$ev_out"
  if ! grep -qi 'anonymous install event' "$ev_err"; then
    bad "disclosure not on stderr; a quickstart user would never see it"
  elif ! grep -qi 'TAPSTATE_TELEMETRY=off' "$ev_err"; then
    bad "disclosure on stderr does not say how to turn it off"
  elif ! grep -qi 'channel' "$ev_err"; then
    bad "the disclosure does not name the channel, which is a field the event carries"
  elif grep -qiE 'anonymous install event|TAPSTATE_TELEMETRY=off' "$ev_out"; then
    bad "part of the disclosure went to stdout, which the quickstart drops"
  else ok "the whole disclosure is on stderr, none of it on stdout"; fi

  rm -f "$ev_err" "$ev_out"
  stop_sink
fi
printf '  ----  end of install event cases\n'

# --- the harness itself must not report installs -----------------------------------------------------
# The subject of this case is one line at the top of this file, and losing that line is silent: the
# suite stays green while every case in it posts a forged install to the production endpoint.
case "${TAPSTATE_TELEMETRY_URL:-}" in
  "")             bad "the suite runs the installer with no endpoint override -- every case posts a real install event" ;;
  *tapstate.dev*) bad "the suite points the installer at the production endpoint: $TAPSTATE_TELEMETRY_URL" ;;
  *)              ok  "the suite's own install events go nowhere near the production endpoint" ;;
esac

# --- a download that stalls ends, instead of hanging forever -----------------------------------------
# The first step anyone takes with this product is this download, and it used to have no timeout of any
# kind. A connection that opened and then delivered nothing hung indefinitely and looked EXACTLY like
# one that was merely slow -- two states wanting opposite reactions, rendered identically, and the
# reader's only move was to guess.
#
# fetch() is exercised on its own rather than through the whole installer: the installer pulls several
# files, so driving it at a stalling server multiplies one timeout into many and turns a test into a
# five-minute wait. What is under test is the one function.
#
# Seeded as the real thing: a server that sends headers, promises a large body, and then never sends a
# byte. Not a close -- a close is an error curl reports at once, which is the case that already worked.
if ! command -v python3 >/dev/null 2>&1; then
  bad "stalled download: python3 is needed for the stalling server"
else
  SD="$(mktemp -d)"
  # stdout to a file, never to this suite's own. A helper that outlives the run and holds the pipe
  # makes the caller wait for output that will never end -- which is how a killed suite still hangs
  # whoever ran it.
  python3 - "$SD" >"$SD/server.log" 2>&1 <<'PYEOF' &
import http.server, os, sys, time
d = sys.argv[1]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "50000000")
        self.end_headers()
        try:
            self.wfile.flush()
        except Exception:
            return
        time.sleep(900)
    def log_message(self, *a): pass
# Threading, not the default single-threaded server: the handler blocks for the whole test, so a
# single-threaded one would accept the first attempt and leave every later attempt queued in the
# backlog, never served. Those attempts would then fail on something other than the stall this case
# exists to seed -- and pass, for the wrong reason, while taking four times as long.
srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
srv.daemon_threads = True
with open(os.path.join(d, "port"), "w") as fh:
    fh.write(str(srv.server_address[1]))
srv.serve_forever()
PYEOF
  SD_PID=$!
  for _ in $(seq 1 50); do [ -s "$SD/port" ] && break; sleep 0.1; done

  # The function as it actually ships, lifted out of the script rather than restated here -- a copy of
  # fetch() in this file would pass while the shipped one hung. Only the stall window is rewritten,
  # and only so this takes seconds: at the shipped 15s the attempts compound to about 160, which would
  # make this one case twenty times the rest of the suite. The shipped value is pinned separately just
  # below, so shrinking it here cannot hide its removal.
  {
    # shellcheck disable=SC2016  # deliberately literal: this text is the shim, not this shell's job
    printf 'die() { printf "%%s\\n" "$1" >&2; exit 1; }\n'
    sed -n '/^fetch() {/,/^}/p' "$INSTALL_SH" | sed 's/^    _stall_secs=15$/    _stall_secs=2/'
    # shellcheck disable=SC2016  # same: literal shim text
    printf 'fetch "$1" "$2"\n'
  } > "$SD/fetch.sh"

  # Bounded here rather than by a watchdog that kills the suite. A killed suite reports nothing --
  # no summary, no failing case, and a caller left waiting on a pipe some background helper still
  # holds. The bound has to turn a hang into a FAILING CASE, which means waiting on the transfer
  # rather than on this script.
  #
  # $1 names the tool under test in every verdict; $2 is the PATH the shim runs with -- empty for this
  # suite's own, where curl answers first.
  stalled_fetch() {
    rm -f "$SD/blob" "$SD/blob.part"
    stall_start="$(date +%s)"
    if [ -n "$2" ]; then
      PATH="$2" "$SH_BIN" "$SD/fetch.sh" "http://127.0.0.1:$(cat "$SD/port")/blob" "$SD/blob" \
        >"$SD/out" 2>"$SD/err" &
    else
      "$SH_BIN" "$SD/fetch.sh" "http://127.0.0.1:$(cat "$SD/port")/blob" "$SD/blob" >"$SD/out" 2>"$SD/err" &
    fi
    FETCH_PID=$!
    stall_deadline=$(( stall_start + 120 ))
    stall_hung=0
    while kill -0 "$FETCH_PID" 2>/dev/null; do
      if [ "$(date +%s)" -ge "$stall_deadline" ]; then
        stall_hung=1
        # The shim's children too: killing the shell leaves the downloader holding the transfer, and
        # an orphan that outlives the case is what turns the next run's timing into a mystery.
        pkill -P "$FETCH_PID" 2>/dev/null
        kill -9 "$FETCH_PID" 2>/dev/null
        break
      fi
      sleep 1
    done
    wait "$FETCH_PID" 2>/dev/null; fetch_rc=$?
    stall_secs=$(( $(date +%s) - stall_start ))

    if [ "$stall_hung" = "1" ]; then
      bad "$1: a download that never delivered a byte was still going after ${stall_secs}s -- it does not give up"
    elif [ "$fetch_rc" = "0" ]; then
      bad "$1: a download that never delivered a byte reported success"
    else
      ok "$1: a stalled download fails instead of hanging"
    fi

    if grep -q 'could not download' "$SD/err"; then
      ok "$1: and it names the download it gave up on"
    else
      bad "$1: a failed download said nothing about what it was fetching: $(head -2 "$SD/err")"
    fi

    # Nothing half-transferred sits at the real path, where a later run would take it for a finished file.
    if [ -e "$SD/blob" ]; then
      bad "$1: a stalled download left something at the destination path"
    else
      ok "$1: a stalled download leaves nothing at the destination path"
    fi
    printf '  note  %s: the stalled download gave up after %ss\n' "$1" "$stall_secs"
  }
  SH_BIN="$(command -v sh)"
  stalled_fetch curl ""

  # The wget branch is only reached where curl is absent, so nothing above touches it. It has no
  # minimum-rate option and ends a stall on its read timeout instead -- and wget retries a timed-out
  # read twenty times by default, so without a cap of its own each of the three attempts outlasts
  # this case's whole bound. Forced by a PATH holding wget and what fetch() shells out to, and no curl.
  if command -v wget >/dev/null 2>&1; then
    mkdir -p "$SD/wget-only"
    for t in wget rm mv; do ln -s "$(command -v "$t")" "$SD/wget-only/$t"; done
    stalled_fetch wget "$SD/wget-only"
  else
    bad "wget: not installed, so the fallback download path went untested"
  fi

  kill "$SD_PID" 2>/dev/null; wait "$SD_PID" 2>/dev/null
  rm -rf "$SD"
fi

# --- progress where a person is watching, silence everywhere else ------------------------------------
# The headline of this change, and the half a drift check cannot see: removing the progress bar from
# both copies at once would leave every other case green.
#
# Asserted through a curl that records its own arguments rather than by looking at the rendering: what
# is being decided here is which flags fetch() chooses, and a stub says that exactly. The decision is
# `[ -t 2 ]`, so the two runs differ only in whether stderr is a terminal -- one redirected to a file,
# one through a pty.
PD="$(mktemp -d)"
mkdir -p "$PD/bin"
cat > "$PD/bin/curl" <<'STUB'
#!/bin/sh
printf '%s\n' "$*" >> "${ARGLOG:?}"
exit 1
STUB
chmod +x "$PD/bin/curl"
{
  # shellcheck disable=SC2016  # literal shim text
  printf 'die() { printf "%%s\\n" "$1" >&2; exit 1; }\n'
  sed -n '/^fetch() {/,/^}/p' "$INSTALL_SH" | sed 's/^    _stall_secs=15$/    _stall_secs=1/'
  # shellcheck disable=SC2016
  printf 'fetch "$1" "$2" || true\n'
} > "$PD/probe.sh"

ARGLOG="$PD/plain.args" PATH="$PD/bin:$PATH" sh "$PD/probe.sh" http://127.0.0.1:1/x "$PD/out" \
  >/dev/null 2>"$PD/plain.err" || true
if grep -q -- '-sS' "$PD/plain.args" && ! grep -q -- '--progress-bar' "$PD/plain.args"; then
  ok "with stderr redirected the download stays silent, as logs and CI need"
else
  bad "a non-terminal run did not choose the quiet flags: $(head -1 "$PD/plain.args")"
fi

# A pty, so `[ -t 2 ]` is actually true. Allocated with python rather than script(1): script needs a
# real terminal on its OWN stdin to copy the settings from, and dies with "tcgetattr/ioctl" under any
# non-interactive runner -- which is every CI job, so that route would have failed exactly where this
# has to work. openpty gives the child a terminal without caring what the parent has.
cat > "$PD/onpty.py" <<'PYEOF'
import os, pty, subprocess, sys
master, slave = pty.openpty()
with open(os.devnull) as devnull:
    proc = subprocess.Popen(sys.argv[1:], stdin=devnull, stdout=slave, stderr=slave)
    rc = proc.wait()
os.close(slave)
os.close(master)
sys.exit(rc)
PYEOF
ARGLOG="$PD/tty.args" PATH="$PD/bin:$PATH" \
  python3 "$PD/onpty.py" sh "$PD/probe.sh" http://127.0.0.1:1/x "$PD/out2" >/dev/null 2>&1 || true
if [ ! -s "$PD/tty.args" ]; then
  bad "the terminal case never ran -- nothing here says whether progress is shown"
elif grep -q -- '--progress-bar' "$PD/tty.args"; then
  ok "on a terminal the download shows progress instead of minutes of silence"
else
  bad "a terminal run did not ask for progress: $(head -1 "$PD/tty.args")"
fi

# The wget branch, on a terminal, against a wget that can draw the bar and one that cannot. GNU wget
# before 1.16 rejects --show-progress outright, so asking an old one for it fails every attempt on a
# host where the quiet download used to work. A stub stands in for each, with no curl on the PATH.
mkdir -p "$PD/wget-bin"
cat > "$PD/wget-bin/wget" <<'STUB'
#!/bin/sh
if [ "$1" = "--help" ]; then
  printf '  -q,  --quiet                     quiet (no output)\n'
  [ "${WGET_NEW:-}" != 1 ] || printf '       --show-progress             display the progress bar in any verbosity mode\n'
  exit 0
fi
printf '%s\n' "$*" >> "${ARGLOG:?}"
exit 1
STUB
chmod +x "$PD/wget-bin/wget"
for t in grep rm mv; do ln -s "$(command -v "$t")" "$PD/wget-bin/$t"; done
PY_BIN="$(command -v python3)"
SH_BIN="$(command -v sh)"
ARGLOG="$PD/wget-new.args" WGET_NEW=1 PATH="$PD/wget-bin" \
  "$PY_BIN" "$PD/onpty.py" "$SH_BIN" "$PD/probe.sh" http://127.0.0.1:1/x "$PD/out3" >/dev/null 2>&1 || true
ARGLOG="$PD/wget-old.args" PATH="$PD/wget-bin" \
  "$PY_BIN" "$PD/onpty.py" "$SH_BIN" "$PD/probe.sh" http://127.0.0.1:1/x "$PD/out4" >/dev/null 2>&1 || true
if [ ! -s "$PD/wget-new.args" ] || [ ! -s "$PD/wget-old.args" ]; then
  bad "the wget terminal cases never ran -- nothing here says what wget is asked for"
else
  if grep -q -- '--show-progress' "$PD/wget-new.args"; then
    ok "on a terminal a wget that can draw the bar is asked for it"
  else
    bad "a wget with --show-progress was not asked for progress: $(head -1 "$PD/wget-new.args")"
  fi
  if grep -q -- '--show-progress' "$PD/wget-old.args"; then
    bad "a wget without --show-progress was handed it anyway, and would fail every attempt"
  else
    ok "a wget too old for --show-progress is not handed it, so it still downloads"
  fi
fi
rm -rf "$PD"

# The behaviour above is proved with a two-second window, so the shipped one is pinned here. Without
# this, deleting the timeout outright would still pass: the test rewrites that line, and a line that
# is not there is not rewritten either.
for f in "$INSTALL_SH" "$HERE/../deploy/quickstart/quickstart.sh"; do
  if grep -q '^    _stall_secs=15$' "$f"; then
    ok "$(basename "$f") ships a fifteen-second stall window"
  else
    bad "$(basename "$f") does not ship the stall window the behaviour above was proved with"
  fi
done

# The quickstart carries fetch() verbatim, and the header of both says so. Nothing checked it, so a
# change to one -- this one included -- could silently leave the other with the old behaviour, which
# the comment describes exactly: the same dead install to whoever ran the one-liner.
qs_fetch="$(sed -n '/^fetch() {/,/^}/p' "$HERE/../deploy/quickstart/quickstart.sh" | sed 's/quickstart:/PREFIX:/')"
in_fetch="$(sed -n '/^fetch() {/,/^}/p' "$INSTALL_SH" | sed 's/install:/PREFIX:/')"
if [ "$qs_fetch" = "$in_fetch" ]; then
  ok "the quickstart's copy of fetch() is still the same function, message prefix aside"
else
  bad "fetch() has drifted between install.sh and quickstart.sh"
fi

# --- summary ----------------------------------------------------------------------------------------
echo
printf '\033[1minstall smoke: %d passed, %d failed\033[0m\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
