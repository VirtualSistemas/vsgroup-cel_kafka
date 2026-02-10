# cel_kafka

Asterisk CEL (Channel Event Logging) backend that publishes events as JSON to Apache Kafka via `res_kafka`.

## Overview

Every channel event in Asterisk generates a CEL record. This module registers as a CEL backend and publishes each event as a JSON message to a configurable Kafka topic, replacing traditional file or database CEL storage with a real-time event stream.

Each CEL event is enriched with system identification fields (`EntityID` and `SystemName`) in the JSON payload, and also sends **Kafka message headers** with metadata that consumers can read without parsing the payload — useful for routing, filtering, and observability.

### JSON Output

```json
{
  "event_name": "CHAN_START",
  "account_code": "acct-100",
  "caller_id": {
    "num": "1001",
    "name": "Alice",
    "ani": "1001",
    "rdnis": "",
    "dnid": "2001"
  },
  "extension": "2001",
  "context": "from-internal",
  "channel": "PJSIP/1001-00000001",
  "application": "Dial",
  "app_data": "PJSIP/2001,30",
  "event_time": "2026-01-15T10:30:00.000-0300",
  "amaflags": "DOCUMENTATION",
  "unique_id": "1700000000.1",
  "linked_id": "1700000000.1",
  "user_field": "",
  "peer": "PJSIP/2001-00000002",
  "peer_account": "acct-200",
  "tenant_id": "tenant-01",
  "extra": null,
  "EntityID": "00:11:22:33:44:55",
  "SystemName": "pbx-01"
}
```

`EntityID` is always present (auto-detected from the network interface MAC address, or set via `entityid` in `asterisk.conf`). `SystemName` is only included when `systemname` is configured in `asterisk.conf`.

### Kafka Message Headers

Every published CEL message includes Kafka-native headers that can be read without deserializing the JSON payload:

| Header | Source | Example | Description |
|--------|--------|---------|-------------|
| `entity_id` | `ast_eid_default` | `"00:11:22:33:44:55"` | Identifies the Asterisk instance (multi-server). |
| `system_name` | `ast_config_AST_SYSTEM_NAME` | `"pbx-01"` | Human-readable name. Only sent if `systemname` is configured in `asterisk.conf`. |
| `asterisk_version` | `ast_get_version()` | `"22.2.0"` | Asterisk version string. |
| `timestamp` | `time(NULL)` | `"1738108800"` | Unix epoch of the CEL send moment. |
| `hostname` | `gethostname()` | `"asterisk-node-1"` | Machine hostname. Complements `system_name` in container/VM environments. |

These headers allow Kafka Streams, ksqlDB, and Connect SMTs to route and filter messages without parsing the body. The `EntityID` and `SystemName` fields remain **also** in the JSON payload for backward compatibility.

Verify headers with `kcat`:
```bash
kcat -C -b localhost:9092 -t asterisk_cel -f 'Headers: %h\nPayload: %s\n'
```

## Prerequisites

- Asterisk 18+
- [vsgroup-res_kafka](https://github.com/vsgroup/vsgroup-res_kafka) (`res_kafka.so`) loaded

## Building

Ensure `vsgroup-res_kafka` is checked out alongside this project:

```
parent/
├── vsgroup-res_kafka/
└── vsgroup-cel_kafka/
```

```bash
make
```

## Installation

```bash
make install
make samples
```

## Configuration

Edit `/etc/asterisk/cel_kafka.conf`:

```ini
[global]
connection = my-kafka          ; Connection name from kafka.conf (required)
topic = asterisk_cel           ; Kafka topic (default: asterisk_cel)
key = linkedid                 ; CEL field for Kafka key (default: empty/none)
```

### Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `connection` | *(empty)* | Name of the connection defined in `kafka.conf` for `res_kafka`. Required. |
| `topic` | `asterisk_cel` | Kafka topic to publish CEL events to. |
| `key` | *(empty)* | CEL field to use as Kafka message key for partitioning. Valid values: `uniqueid`, `linkedid`, `channel`, `accountcode`, `extension`, `context`, `tenantid`. Empty means no key. |

## Loading

```
asterisk -rx "module load res_kafka.so"
asterisk -rx "module load cel_kafka.so"
```

## Verifying

```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic asterisk_cel
```

Make a test call and verify that JSON CEL events appear in the consumer output.

## Architecture

The module registers itself as a CEL backend via `ast_cel_backend_register()`. When Asterisk generates a CEL event, it calls `kafka_cel_log()` which:

1. Packs all CEL fields into an `ast_json` object
2. Injects `EntityID` and `SystemName` for server identification
3. Serializes to a JSON string
4. Builds 5 Kafka message headers (entity_id, system_name, asterisk_version, timestamp, hostname)
5. Calls `ast_kafka_produce_hdrs()` to enqueue in librdkafka's internal buffer (non-blocking)

A cached producer (`AO2_GLOBAL_OBJ_STATIC`) avoids mutex contention on every CEL write.

## Project Structure

```
vsgroup-cel_kafka/
├── cel_kafka.c                Main module (CEL handler + ACO config)
├── asterisk/
│   └── kafka.h                Public API header from res_kafka
├── documentation/
│   └── cel_kafka_config-en_US.xml
├── cel_kafka.conf.sample      Sample configuration
├── Makefile
├── LICENSE                    GPLv2
└── AUTHORS
```

## License

GNU General Public License Version 2. See [LICENSE](LICENSE).
