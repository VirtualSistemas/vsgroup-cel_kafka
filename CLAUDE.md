# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**cel_kafka** is an Asterisk CEL (Channel Event Logging) backend module written in C. It publishes telephone call events as JSON messages to Apache Kafka via the `res_kafka` resource module.

## Build Commands

```bash
make                # Build cel_kafka.so
make clean          # Remove compiled artifacts
make install        # Install module + docs to Asterisk directories
make samples        # Install cel_kafka.conf.sample to /etc/asterisk
make test           # Build test_cel_kafka.so
make install-test   # Install test module
```

Tests run inside a live Asterisk instance:
```bash
asterisk -rx "test execute category /cel/kafka/"
```

## Build Requirements

- The sibling directory `../vsgroup-res_kafka` must exist (provides `asterisk/kafka.h` and Kafka APIs)
- Asterisk 18+ development headers must be installed
- The Makefile reads `ASTLIBDIR` from `/etc/asterisk/asterisk.conf`

## Architecture

**Single-module design:** The entire module is `cel_kafka.c` (~500 lines). It registers as a CEL backend via `ast_cel_backend_register()`, meaning Asterisk calls `kafka_cel_log()` for every channel event.

**Flow:** CEL event → `kafka_cel_log()` → build JSON + headers → `ast_kafka_produce_hdrs()` (non-blocking)

**Key patterns used throughout:**
- **AO2 (Astobj2)** for thread-safe, reference-counted global objects (`confs`, `cached_producer`)
- **ACO (Asterisk Config Options)** framework for declarative config parsing from `cel_kafka.conf`
- **RAII_VAR** macros for automatic cleanup of references

**Configuration** is loaded from `cel_kafka.conf` with three options under `[global]`:
- `connection` (required) — maps to a connection defined in `kafka.conf` (managed by res_kafka)
- `topic` (default: `asterisk_cel`)
- `key` — CEL field used as Kafka partition key (uniqueid, linkedid, channel, accountcode, extension, context, tenantid)

**Test module** (`test_cel_kafka.c`) contains 11 unit tests covering key field extraction and backend registration. Tests use `build_test_record()` to create deterministic CEL records.

## Coding Conventions

- Follow Asterisk module conventions: `AST_MODULE_INFO`, `load_module`/`unload_module`/`reload_module` lifecycle
- Use `ast_strlen_zero()` instead of checking NULL/empty separately
- Use `ast_log()` for logging (never printf/fprintf)
- Use `strcasecmp()` for case-insensitive string comparisons
- Memory: AO2 reference counting for shared objects, `RAII_VAR` for scoped cleanup
- Compiler warnings are strict (`-Wall -Wextra -Wmissing-prototypes` etc.)
