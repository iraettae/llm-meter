# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Repository skeleton: MIT license, `.gitignore`, `.dockerignore`, `WORKLOG.md`.
- ADR 0002: readiness probe treats PostgreSQL as hard and Redis as soft.
- ADR 0003: budget enforcement degrades to PostgreSQL when Redis is unavailable.
