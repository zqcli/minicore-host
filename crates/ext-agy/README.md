# minicore-ext-agy

> - **Purpose**: Overview of the Antigravity extension package.
> - **Baseline**: `0.22.0` · **Updated**: `2026-12-16`
> - **Update when**: Package registration or profile responsibilities change.

`AgyPackage` registers the Antigravity adapter for the [ACP driver](../ext-acp/README.md)
and its on-demand quota reader. Each quota query evicts cached entries aged
60 seconds or more. This crate owns profile isolation, bridge plugin
setup, permission classification and peer-specific metadata. The
[Host](../host/README.md) assembles it with the `ext-agy` feature.
