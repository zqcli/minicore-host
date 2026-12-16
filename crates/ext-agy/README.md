# minicore-ext-agy

> **Baseline**: `0.17.10` · **Updated**: `2026-12-16`

`AgyPackage` registers the Antigravity adapter for the [ACP driver](../ext-acp/README.md)
and its on-demand quota reader. This crate owns profile isolation, bridge plugin
setup, permission classification and peer-specific metadata. The
[Host](../host/README.md) assembles it with the `ext-agy` feature.
