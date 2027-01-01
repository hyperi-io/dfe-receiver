# dfe-receiver documentation

How dfe-receiver is built, hardened and tuned, and how to point a caller at it.

- [dfe-receiver architecture](architecture.md)
- [Protocol handlers](protocol-handlers.md)
- [Webhook intake](webhook-setup.md)
- [Relay from a remote site](relay.md) -- join a site to a central receiver: its credential, its settings, what it's told, and what central needs
- [NXLog](nxlog.md) -- CE and EE configs for the HTTP, syslog and GELF listeners
- [One-way UDP](one-way-udp.md) -- records from networks with no path back
- [Records from Kafka](kafka-in.md) -- topics on a cluster, read as a consumer group
- [Windows event collection](windows-events.md) -- Windows computers push their logs over HTTPS by Group Policy, with no agent
- [Running Windows event collection](windows-events-running.md) -- what to watch, renew and do when a computer goes quiet
- [Zeek](zeek.md) -- Filebeat to lumberjack, Fluent Bit to fluent
- [Suricata](suricata.md) -- Filebeat to lumberjack, Fluent Bit to fluent
- [SNMP](snmp.md) -- polling and traps through Telegraf to the HTTP listener
- [gNMI streaming telemetry](gnmi.md) -- Telegraf subscriptions to the HTTP listener
- [BGP over BMP](bmp.md) -- pmacct's pmbmpd to a landing topic, or through Fluent Bit to the HTTP listener
- [Siemens and industrial OT](ot.md) -- OPC UA, S7comm and Modbus TCP through Telegraf to the HTTP listener
- [Delivery](delivery.md)
- [dfe-receiver internals](internals.md)
- [Protocol parsing](protocols.md)
- [Internet-Facing Hardening & Fronting Architecture](hardening.md)
- [dfe-receiver metrics](metrics.md)
- [Keeping failure logs bounded](log-spamming.md)
- [Performance Optimisation Guide](performance.md)
- [Resources](resources.md) -- the pod's requests and limits, what fits in them, and what a sender sees when memory runs out
- [Sidecar Transport Pattern](sidecar-transports.md)
- [Testing](testing.md) -- the core and full tiers, and the containers a run shares
- [config-schema.yaml](config-schema.yaml) -- the configuration as a JSON Schema (YAML)
- [config-schema.json](config-schema.json) -- the configuration as a JSON Schema (JSON)
- [capability-catalog.yaml](capability-catalog.yaml) -- what the app can do, as a catalogue (YAML)
- [capability-catalog.json](capability-catalog.json) -- what the app can do, as a catalogue (JSON)
