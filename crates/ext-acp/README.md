# minicore-ext-acp

> - **Purpose**: Overview of the reusable ACP driver.
> - **Baseline**: `0.21.0` · **Updated**: `2026-12-16`
> - **Update when**: Driver responsibilities or adapter registration change.

`AcpDriver` implements the [Host extension contract](../host-core/README.md)
for stdio ACP peers. It owns session pooling, turn projection, compaction and
the loopback MCP bridge. Supply an `AcpAdapter` for peer-specific launch,
configuration and permissions. No adapter is registered automatically.

See the [workspace overview](../../README.md).
