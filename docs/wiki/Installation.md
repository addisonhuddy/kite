# Installation

Prebuilt binaries are available for Linux x86_64/aarch64 and macOS x86_64/arm64. The installer verifies the download against the release's `SHA256SUMS`.

```sh
curl -fsSL https://raw.githubusercontent.com/addisonhuddy/kite/main/install.sh | sh
# Install a specific release without writing to /usr/local/bin:
curl -fsSL https://raw.githubusercontent.com/addisonhuddy/kite/main/install.sh | sh -s -- --bin-dir "$HOME/.local/bin" --version v0.5.0
kite --version
```

| Installer option | Environment variable | Default |
| --- | --- | --- |
| `-b`, `--bin-dir DIR` | `KITE_BIN_DIR` | `/usr/local/bin` |
| `-v`, `--version TAG` | `KITE_VERSION` | Latest release |

Add the destination to `PATH` if it isn't already there. The installer uses `sudo` only if it needs permission to write there. You can also download the appropriate binary and checksum from [Releases](https://github.com/addisonhuddy/kite/releases).

`kite update` checks for the latest release and is a no-op if already current. `kite update v0.5.0` targets a specific release. It runs the installer to replace the running binary in its current directory; it needs `/bin/sh` and either curl or wget.

## Build from source

Use Zig 0.16.0 from a [kite checkout](https://github.com/addisonhuddy/kite):

```sh
zig build
./zig-out/bin/kite --version
```

For cross-compilation, pass a target such as `-Dtarget=aarch64-macos` or `-Dtarget=x86_64-linux`. See [Testing kite](https://github.com/addisonhuddy/kite/blob/main/TESTING.md) for checks.

## Shell completions

The installer ships only the binary. Run these from a checkout with [the completion files](https://github.com/addisonhuddy/kite/tree/main/completions), with kite on your `PATH`.

**Bash** (automatic loading requires bash-completion):

```sh
mkdir -p ~/.local/share/bash-completion/completions
cp completions/kite.bash ~/.local/share/bash-completion/completions/kite
```

Without bash-completion, source the script from `~/.bashrc` instead.

**Zsh** (configure `fpath` before `compinit`):

```sh
mkdir -p ~/.zfunc
cp completions/kite.zsh ~/.zfunc/_kite
```

Add `fpath=(~/.zfunc $fpath)` before `autoload -Uz compinit && compinit` in `~/.zshrc`. If a stale cache hides the new function, remove the relevant `.zcompdump` and restart the shell.

**Fish:**

```fish
set -q __fish_config_dir; or set __fish_config_dir ~/.config/fish
mkdir -p $__fish_config_dir/completions
cp completions/kite.fish $__fish_config_dir/completions/
```

Open a new shell and try completing `kite consume --fr`.
