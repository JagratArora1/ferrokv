# Source this from Git Bash before running cargo on Windows:
#   source scripts/windows-gnu/env.sh
#
# On the x86_64-pc-windows-gnu toolchain without MinGW-w64 binutils, crates
# that use `raw-dylib` (windows-sys 0.61, getrandom 0.4) fail to build because
# rustc needs `dlltool` and the GNU assembler `as`. This points rustc at
# scripts/windows-gnu/dlltool.cmd, which builds the import libraries with the
# toolchain's own rust-lld. rustc needs an absolute path (it runs from each
# crate's own directory), so it cannot live in .cargo/config.toml.
# See docs/DECISIONS.md (D-010). On any other host this does nothing.

export PATH="$HOME/.cargo/bin:$PATH"

__ferrokv_host="$(rustc -vV 2>/dev/null | sed -n 's/^host: //p')"
if [ "$__ferrokv_host" = "x86_64-pc-windows-gnu" ] \
  && ! { command -v dlltool >/dev/null 2>&1 && command -v as >/dev/null 2>&1; }; then
  __ferrokv_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -W)"
  case "$__ferrokv_dir" in
    *" "*) echo "env.sh: the repo path contains a space; move the repo (rustflags are space-separated)" >&2 ;;
    *) export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS="-C dlltool=$__ferrokv_dir/dlltool.cmd" ;;
  esac
  unset __ferrokv_dir
fi
unset __ferrokv_host
