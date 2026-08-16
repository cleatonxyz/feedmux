# Changelog

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning is [SemVer](https://semver.org/); while on `v0` the public API may
change in a minor release.

## [Unreleased]

### Added

- `Breaker` + `WithBreaker`: per-source circuit breaking with a single-trial
  half-open state. Budget exhaustion deliberately does not count as a failure.
- `TokenBucket` + `WithTokenBucket`: burst-then-refill limiting alongside the
  fixed-window budget, because quota and traffic shape are different problems.
- `FileCache`: disk-backed cache that survives a restart, with atomic writes and
  corruption treated as a miss.
- Request collapsing: concurrent identical queries become one upstream call.

### Changed

- Deduplication logic lives in `internal/singleflight`, tested directly against
  the thundering-herd case instead of only through the mux.

## [0.1.0] - 2026-08-16

### Added

- Initial release.
