# CHANGELOG
All notable changes to this project are documented in this file.

Inspired from [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)

## [Unreleased 3.x](https://github.com/opensearch-project/flow-framework/compare/3.10...HEAD)
### Features
### Enhancements
- Use ml-commons built-in pre/post-process functions instead of Painless in Bedrock Titan default use cases (the multimodal use cases keep a Painless pre-process) ([#1551](https://github.com/opensearch-project/flow-framework/pull/1551))
### Bug Fixes
- Report a parse failure that is not an `IOException` to the listener instead of leaving the request unanswered ([#1524](https://github.com/opensearch-project/flow-framework/pull/1524))
### Infrastructure
### Documentation
### Maintenance
- Bump org.json:json from 20251224 to 20260814 to address CVE-2026-59171 ([#1549](https://github.com/opensearch-project/flow-framework/pull/1549))
### Refactoring
