---
title: Arpeio MCP
emoji: 🛠️
colorFrom: blue
colorTo: indigo
sdk: docker
pinned: false
---

# arpeio-mcp

<!-- mcp-name: io.github.arpe-io/arpeio-mcp -->

[![PyPI version](https://img.shields.io/pypi/v/arpeio-mcp)](https://pypi.org/project/arpeio-mcp/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Unified MCP server for [Arpe.io](https://arpe.io) data tools — build, preview, and execute high-performance data commands through AI assistants.

| Tool | Description |
|------|-------------|
| **FastBCP** | High-performance parallel database export to files and cloud |
| **FastTransfer** | High-performance parallel data transfer between databases |
| **LakeXpress** | Automated database-to-cloud data pipeline as Parquet |
| **MigratorXpress** | Cross-platform database migration with parallel transfer |
| **Arpe ADBC drivers** | ArpeMSSQL, ArpePGSQL, ArpeOracle, ArpeNetezza, ArpeTeradata, ArpeDb2, ArpeInformix: native ADBC drivers returning Apache Arrow (reference info, docs search, release notes) |

> **No binaries required.** All tools work in **command builder mode** out of the box — command building, preview, and informational tools work without any Arpe.io binary installed. To enable execution, download the binaries from [arpe.io](https://arpe.io) and set the corresponding `*_PATH` environment variables.

## Connect your AI assistant

A hosted instance is available at `https://arpe-io-arpeio-mcp.hf.space/sse` — no installation required. For local installation with execution support, use the stdio transport via `pip install arpeio-mcp`.

[ChatGPT](#chatgpt) | [Claude Code](#claude-code) | [Claude Desktop](#claude-desktop) | [Cursor](#cursor) | [Gemini CLI](#gemini-cli) | [HuggingChat](#huggingchat) | [Kiro IDE](#kiro-ide) | [Le Chat (Mistral)](#le-chat-mistral) | [VS Code](#vs-code-github-copilot) | [Windsurf](#windsurf)

### ChatGPT

*Available for paid plans only (Plus, Pro, Team, and Enterprise).*

1. Open ChatGPT in your browser, go to **Settings** > **Apps and connectors**.
2. Open **Advanced settings** and enable **Developer mode**.
3. Go to **Connectors** > **Browse connectors** > **Add a new connector**.
4. Set the URL to `https://arpe-io-arpeio-mcp.hf.space/sse` and save.

### Claude Code

```shell
claude mcp add --transport sse arpeio https://arpe-io-arpeio-mcp.hf.space/sse
```

Or for local installation with execution support:

```shell
pip install arpeio-mcp
claude mcp add arpeio arpeio-mcp
```

### Claude Desktop

Add the following to your Claude Desktop configuration file:
- **Linux**: `~/.config/Claude/claude_desktop_config.json`
- **macOS**: `~/Library/Application Support/Claude/claude_desktop_config.json`
- **Windows**: `%APPDATA%\Claude\claude_desktop_config.json`

#### Remote (no installation)

```json
{
  "mcpServers": {
    "arpeio": {
      "command": "npx",
      "args": [
        "mcp-remote",
        "https://arpe-io-arpeio-mcp.hf.space/sse"
      ]
    }
  }
}
```

#### Local (with execution support)

```json
{
  "mcpServers": {
    "arpeio": {
      "command": "arpeio-mcp",
      "env": {
        "FASTBCP_PATH": "/path/to/FastBCP",
        "FASTTRANSFER_PATH": "/path/to/FastTransfer",
        "LAKEXPRESS_PATH": "/path/to/LakeXpress",
        "MIGRATORXPRESS_PATH": "/path/to/MigratorXpress"
      }
    }
  }
}
```

### Cursor

1. Open Cursor Settings and search for "MCP".
2. Add a new MCP server with the following configuration:

```json
{
  "mcpServers": {
    "arpeio": {
      "url": "https://arpe-io-arpeio-mcp.hf.space/sse"
    }
  }
}
```

### Gemini CLI

Add the following to your `~/.gemini/settings.json` file:

```json
{
  "mcpServers": {
    "arpeio": {
      "uri": "https://arpe-io-arpeio-mcp.hf.space/sse"
    }
  }
}
```

### HuggingChat

1. In the chat interface, click the **+** icon, select **MCP Servers**, then **Manage MCP Servers**.
2. Click **Add Server**.
3. Set the **Server Name** to `Arpe.io` and the **Server URL** to `https://arpe-io-arpeio-mcp.hf.space/sse`.
4. Click **Add Server** and verify the health check shows **Connected**.

### Kiro IDE

Add the following to your Kiro MCP configuration file (`.kiro/settings/mcp.json` in your workspace):

```json
{
  "mcpServers": {
    "arpeio": {
      "url": "https://arpe-io-arpeio-mcp.hf.space/sse"
    }
  }
}
```

### Le Chat (Mistral)

*Available on all plans, including free.*

1. Go to **Intelligence** > **Connectors**.
2. Click **Add connector** > **Custom MCP Connector**.
3. Set the name to `Arpe.io` and the URL to `https://arpe-io-arpeio-mcp.hf.space/sse`.
4. Leave authentication disabled and click **Create**.

### VS Code (GitHub Copilot)

Add the following to your VS Code MCP configuration. Run **MCP: Open User Configuration** from the Command Palette to open it.
- **Linux**: `~/.config/Code/User/mcp.json`
- **macOS**: `~/Library/Application Support/Code/User/mcp.json`
- **Windows**: `%APPDATA%\Code\User\mcp.json`

```json
{
  "servers": {
    "arpeio": {
      "url": "https://arpe-io-arpeio-mcp.hf.space/sse",
      "type": "sse"
    }
  }
}
```

### Windsurf

Add the following to your Windsurf configuration file:
- **Linux**: `~/.codeium/windsurf/mcp_config.json`
- **macOS**: `~/.codeium/windsurf/mcp_config.json`
- **Windows**: `%USERPROFILE%\.codeium\windsurf\mcp_config.json`

```json
{
  "mcpServers": {
    "arpeio": {
      "command": "npx",
      "args": [
        "-y",
        "mcp-remote",
        "https://arpe-io-arpeio-mcp.hf.space/sse"
      ]
    }
  }
}
```

## Local Installation

For full execution support (not just command building), install locally:

```bash
pip install arpeio-mcp
```

Then configure your AI assistant to use the `arpeio-mcp` command (stdio transport) with optional binary paths — see the [Claude Desktop local configuration](#local-with-execution-support) for an example.

## Environment Variables

| Variable | Description | Required |
|----------|-------------|----------|
| `FASTBCP_PATH` | Path to FastBCP binary | No |
| `FASTTRANSFER_PATH` | Path to FastTransfer binary | No |
| `LAKEXPRESS_PATH` | Path to LakeXpress binary | No |
| `MIGRATORXPRESS_PATH` | Path to MigratorXpress binary | No |
| `FASTBCP_DIR_PATH` | FastBCP directory for LakeXpress | No |
| `FASTTRANSFER_DIR_PATH` | FastTransfer directory for MigratorXpress | No |
| `*_TIMEOUT` | Per-tool execution timeout (seconds) | No |
| `*_LOG_DIR` | Per-tool log directory | No |
| `LOG_LEVEL` | Logging level (DEBUG/INFO/WARNING/ERROR) | No |

## Available Tools (18)

Read-only advisory tools were consolidated into one `*_info` tool per product (with an `action` enum) and per-product release-notes tools were merged into a single `arpe_release_notes`. Auto-parallelism is now suggested inside `preview` so the typical workflow is **2 calls** (`preview` → `execute`) instead of 4.

### FastBCP (3 tools)
- `fastbcp_info` — Read-only advisory: `action="formats" | "parallelism" | "workflow" | "version"`
- `fastbcp_preview_export` — Validate parameters and render the command (auto-suggests parallelism when `method` is omitted). Supports FastBCP up to 1.9.0: SQL Server log backups (`.trn` files in the `backup_mssql` `database`), the changes of a table (`adbc.arpemsbackup.read_mode`), a table at a point in time (`ASOF(...)`), the log events with a `WHERE` (`arpemsbackup.log_events`), secret references (`{secret:<store>:<path>}`) in place of passwords, and IBM Informix (`adbc_informix`)
- `fastbcp_execute_export` — Run the export

### FastTransfer (3 tools)
- `fasttransfer_info` — Read-only advisory: `action="combinations" | "parallelism" | "workflow" | "version"`
- `fasttransfer_preview_transfer` — Validate parameters and render the command (auto-suggests parallelism). Supports FastTransfer up to 1.5.0: the `adbc_*` connection types (SQL Server, PostgreSQL, Oracle, Netezza, Db2 for LUW, Teradata, IBM Informix; ADBC on both ends, or DuckDB on one of them), the `Physical` parallel method, the `Create` load mode with `infer_data_type`, the `Merge` load mode (upsert) with `key_columns`, the `backup_mssql` / `backup_rman` sources (SQL Server and Oracle RMAN backup files, to an `adbc_*` or `duckdb` target; `backup_mssql` log backups and point-in-time reads with `ASOF(...)`, the changes of a table with `CHANGES(...)`), and secret references (`{secret:<store>:<path>}`, `bao` and `keyring` stores included) in place of passwords
- `fasttransfer_execute_transfer` — Run the transfer

### LakeXpress (3 tools)
- `lakexpress_info` — Read-only advisory: `action="capabilities" | "workflow" | "version"`
- `lakexpress_preview_command` — Build any LakeXpress command (`lxdb_*`, `config_*`, `sync`, `sync[export]`, `sync[publish]`, `sync[reset_partition]`, `run`, `status`, `cleanup`). On v0.4.0+ binaries, warns when `-a` / `--lxdb_auth_id` / `--sync_id` are missing on sync-family calls. Supports LakeXpress up to 0.7.1 (`unbounded_number_type`, `license_file`; Db2 for LUW and Netezza sources, `Lz4Raw` compression, `fastbcp_p` 0 and negative degrees; `publish_n_jobs`, `parquet_row_group_size` and `sync` `resume` with `force` from 0.7.0)
- `lakexpress_execute_command` — Run the command

### MigratorXpress (4 tools)
- `migratorxpress_info` — Read-only advisory: `action="capabilities" | "workflow" | "version"`
- `migratorxpress_validate_auth_file` — Validate the JSON auth file (only file-I/O advisory tool kept separate)
- `migratorxpress_preview_command` — Build the migrate command. Accepts the new `project` tag (v0.6.30+); warns on `migration_db_type="postgres"` against pre-0.6.32 binaries
- `migratorxpress_execute_command` — Run the migration

### Arpe ADBC drivers (1 tool)
- `adbc_info` — The driver family with current versions (ArpeMSSQL 0.8.11, ArpePGSQL 0.6.2, ArpeOracle 0.5.6, ArpeNetezza 0.4.2, ArpeTeradata 0.4.2, ArpeDb2 0.4.10, ArpeInformix 0.3.1), or one driver's load name, connection URI, authentication, install command, licence setup and FastBCP `adbc_*` connection type. The drivers are libraries, so there is no preview/execute step

### Meta (4 tools)
- `arpe_get_status` — Status of all four CLIs (installed / command-builder-only)
- `arpe_quick_start` — Detect the right tool from a plain-English use case and return a workflow guide
- `arpe_release_notes` — Return release-notes chunks for any product (`product="fastbcp" | "fasttransfer" | "lakexpress" | "migratorxpress"`, or an ADBC driver load name `"arpemssql" | "arpepgsql" | "arpeoracle" | "arpenz" | "arpeteradata"`; optional `version`). MigratorXpress publishes no release-notes pages: its "What's new in 0.7" summary from [migratorxpress-docs.arpe.io](https://migratorxpress-docs.arpe.io/) is returned instead
- `search_docs` — BM25 full-text search over arpe.io docs sites (including [migratorxpress-docs.arpe.io](https://migratorxpress-docs.arpe.io/) and [adbc-drivers-docs.arpe.io](https://adbc-drivers-docs.arpe.io/)) and blog

## Structured output

The command-building, execution, and discovery tools return **structured content**
(`outputSchema` + `structuredContent`) alongside the human-readable markdown, so
MCP clients can chain calls programmatically instead of parsing prose:

- **`*_preview_*`** → the built `command` (argv), `command_string`, masked `command_display`, `explanation`, and version `warnings`. The `command` list, or the `command_string` (quoted with POSIX shell rules), can be handed unchanged to the matching `*_execute_*` tool.
- **`*_execute_*`** → `success`, `return_code`, `stdout`, `stderr`, and parsed `diagnostics`.
- **`search_docs`** → ranked `results` records; **`arpe_get_status`** → per-product status; **`arpe_release_notes`** → release-notes `chunks`.

Each payload carries a `status` field (`ok` / `error`) so success and error responses are both machine-checkable.

## Prompts (5)

Conversation starters surfaced by clients that support MCP prompts (Claude Desktop, Cursor, etc.):
`export-table`, `transfer-data`, `lakehouse-pipeline`, `migrate-database`, `troubleshoot`.

## Resources (5)

Static capability matrices served as MCP resources so clients can prefetch them without a tool call:
`arpeio://capabilities/fastbcp-formats`, `fasttransfer-combinations`, `lakexpress-capabilities`, `migratorxpress-capabilities`, `adbc-drivers`.

## Evaluations

`evaluations/arpeio_eval.xml` holds 10 read-only, verifiable questions used to check
that an LLM can drive the server to correct answers (tool selection, parallelism
recommendations, capability lookups, version gating). A guard test re-derives every
answer from the capability registries so the answer key stays honest:

```bash
python -m pytest tests/test_evaluations.py -q
```

## License

MIT
