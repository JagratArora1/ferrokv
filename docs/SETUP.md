# New machine setup

This lists everything you need to set up again to work on ferrokv on a new computer, and what you can skip. The commands are for Windows 11, which this project was set up on; macOS and Linux use the same tools.

## Already set up (lives on GitHub or Vercel)

- **Code, history, docs and CI:** the private repo `JagratArora1/ferrokv` on GitHub.
- **Deploy settings:** the `VERCEL_TOKEN` secret and the `VERCEL_ORG_ID` / `VERCEL_PROJECT_ID` variables are stored in the GitHub repo, so pushes to `main` keep deploying the project site without any local setup.
- **The Vercel project:** `ferrokv` (scope `jagrat-aroras-projects`, linked from `site/`), with production at https://ferrokv.jagratarora.com.
- **Context for Claude:** CLAUDE.md and `docs/` (STATUS, PLAN, ARCHITECTURE, DECISIONS). Claude Code's own memory stays on the old machine, so anything a session needs to know must be in these files.

## 1. Base tools

| Tool                                | Version | Windows install                                |
| ----------------------------------- | ------- | ---------------------------------------------- |
| Git for Windows (includes Git Bash) | recent  | `winget install Git.Git`                       |
| GitHub CLI                          | 2.x     | `winget install GitHub.cli`                    |
| Python                              | 3.11+   | python.org installer (for the crate-age and site checks) |
| Node.js                             | 24.x    | only for manual Vercel deploys (`npx vercel`)  |
| Claude Code                         | latest  | the VS Code extension or the CLI, then sign in |

The 14-day rule applies to tools as well as crates: install a release that was published at least 14 days ago.

```bash
gh auth login                               # GitHub.com, HTTPS, log in with a browser
gh auth refresh -h github.com -s workflow   # needed to push changes to .github/workflows
gh auth setup-git
git config --global user.name "JagratArora1"
git config --global user.email "<your GitHub email or no-reply address>"
```

## 2. Rust

`rust-toolchain.toml` pins Rust 1.99.1 with clippy and rustfmt; rustup installs it automatically the first time you build.

**Windows: choose one of these.**
- **Without Visual Studio Build Tools** (how the original machine was set up): use the GNU host. Download `rustup-init.exe` from https://rustup.rs, then:

  ```powershell
  rustup-init.exe -y --default-host x86_64-pc-windows-gnu --default-toolchain 1.99.1 --profile minimal --component clippy --component rustfmt
  ```

  Add `%USERPROFILE%\.cargo\bin` to PATH. Then, in **every new shell**, run `source scripts/windows-gnu/env.sh` (Git Bash) or `. .\scripts\windows-gnu\env.ps1` (PowerShell) before cargo build or test. The reason is in DECISIONS D-010: the GNU toolchain lacks MinGW's `as`, so a shim uses `rust-lld`.
- **With Visual Studio Build Tools** (the "Desktop development with C++" workload): use the default MSVC host and skip the env script.

On macOS or Linux, the standard rustup install works as is.

Optional, from M1: `redis-cli` for manual testing, via WSL (`sudo apt install redis-tools`) or Memurai. The tests use the Rust `redis` crate and don't need it.

## 3. Clone, build and check

```bash
git clone https://github.com/JagratArora1/ferrokv.git
cd ferrokv
source scripts/windows-gnu/env.sh   # Windows GNU host only
bash scripts/check.sh               # crate ages, fmt, clippy, tests, build, site check
```

## 4. Configuration

There are no secrets. All settings (node ID, listen and peer addresses, data directory, simulation seeds) are environment variables, listed in `.env.example`. Docker isn't needed for anything.

## 5. Manual Vercel deploys (optional)

CI deploys the site after every green push to `main`. A manual deploy runs from `site/`; the exact commands are in CLAUDE.md, "Deployment".
- Log in once with `npx --yes vercel@65.12.1 login`.
- `vercel link` writes a `.env.local` file containing a token. Delete it, and never commit `.vercel/`.

If the Vercel token ever expires, create a new one at vercel.com/account/settings/tokens. Then update the secret with `gh secret set VERCEL_TOKEN --repo JagratArora1/ferrokv`, and do the same for the other repos.

## 6. Continue building

Open the folder in VS Code (or run `claude` in it) and say "continue". CLAUDE.md loads `docs/STATUS.md` automatically, and the session picks up the next task in `docs/PLAN.md`.
