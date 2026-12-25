# Contributing

## Prerequisites

- Zig 0.17.1
- Python 3 with POSIX PTY support for the CLI regression checks
- Docker for end-to-end tests

## Checks

```sh
zig fmt --check src build.zig
zig build
zig build test
scripts/cli-check.sh
scripts/completion-check.sh
scripts/check-size.sh
scripts/e2e-docker.sh
```

The size check gates the binary at 1 MB (1,000,000 bytes). The Docker end-to-end check needs
Docker. See [TESTING.md](TESTING.md) for details.

## Pull requests

- Keep PRs small and focused.
- Add tests for behavior changes.
- Keep the binary under the size gate.
- Write a clear PR title; release notes are generated from merged PR titles.

## Homebrew releases

After the tag's [Release workflow](.github/workflows/release.yml) publishes the
binaries and `SHA256SUMS`, update `Formula/kite.rb` in
[addisonhuddy/homebrew-tap](https://github.com/addisonhuddy/homebrew-tap).
Set the formula version and update all four asset URLs and their matching
SHA-256 values from that release's `SHA256SUMS`.

After publishing the formula update, run `brew update`, then
`brew install addisonhuddy/tap/kite` (or `brew upgrade kite` if already
installed) and `brew test addisonhuddy/tap/kite`.
