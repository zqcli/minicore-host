# minicore-ext-agy

> - **Purpose**: Overview of the Antigravity extension package.
> - **Baseline**: `0.24.0` · **Updated**: `2026-12-18`
> - **Update when**: Package registration or profile responsibilities change.

`AgyPackage` registers the Antigravity adapter for the [ACP driver](../ext-acp/README.md).
This crate owns profile isolation, bridge plugin setup, permission classification
and peer-specific metadata. Account inspection belongs to a separate
[frontend plugin](../../docs/guide.md#configure-packages). The
[Host](../host/README.md) assembles it with the `ext-agy` feature.
