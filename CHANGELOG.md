# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0] - 2026-09-02

### Changed
- Upgraded gRPC, OpenTelemetry, Chi, and Go networking dependencies to patched
  releases and raised the minimum Go version to 1.25.
- Corrected authentication, uniqueness, batch atomicity, visibility/retry,
  realtime, and workflow recovery behavior.
- CI now runs integration-tagged tests against its provisioned Redis service.
- Aligned release dependencies and hardened standalone CI, release artifacts,
  checksums, and provenance for the coordinated 0.5.0 train.

## [0.4.1] - 2026-04-21

### Fixed
- Added deterministic scheduler shutdown and closed a cancellation leak.
- Propagated previously ignored codec and administration errors.

## [0.4.0] - 2026-04-20

### Changed
- Aligned manifest implementation version with the server OJS version.
- Aligned GitHub Actions Go toolchain selection with `go.mod`.
- Corrected README job examples so `args` payloads match server validation.

### Added
- Runtime confidence tests for admin placeholders, server routing, and worker directive behavior.
- Project governance files (`CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`).
- Release, dependency update, and vulnerability scan automation workflows.

## [1.0.0-rc.1] - 2026-02-14

### Added
- Initial Redis-backed OpenJobSpec server release candidate with OJS conformance, retries, scheduling, cron, workflows, and dead-letter support.
