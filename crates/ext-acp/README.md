# minicore-ext-acp

> **Baseline**: `0.17.10` · **Updated**: `2026-12-16`

`AcpDriver` implements the [Host extension contract](../host-core/README.md)
for stdio ACP peers. It owns session pooling, turn projection, compaction and
the loopback MCP bridge. Supply an `AcpAdapter` for peer-specific launch,
configuration and permissions. No adapter is registered automatically.

See the [workspace overview](../../README.md).
