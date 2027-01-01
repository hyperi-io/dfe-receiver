# benches/instr fixtures

The records the `instr` bench feeds the receiver, and the records each arm must make from them.

| File | What it holds |
|---|---|
| `w1/events.ndjson` | 4 Elastic records: Elastic Agent `cisco_ios.log` and `cylance.protect`, a Filebeat `panw.panos` module record, and a bare line with no dataset. A copy of `tests/fixtures/pgo/beats-events.ndjson`, from dfe-transform-elastic's fixtures. |
| `w1/routed.ndjson` | Each W1 record as the router writes it: `_timestamp_received`, `_source` from the rule matching its dataset (`main` for the bare line), and `_org_id` `acme` from the HTTP listener's binding. |
| `w2/lines.txt` | 8 syslog lines: each W1 record's device log line as RFC 3164 with PRI 189, then the same line as the MSG of an RFC 5424 header. |
| `w2/converted.ndjson` | Each W2 line as the syslog converter writes it. |
| `w2/routed.ndjson` | Each converted line as the router writes it, with `_org_id` `default`. |
| `w3/events.ndjson` | 4 records dfe-fetcher relayed, each clashing with a header field the receiver writes: a sender `_timestamp_received`, a sender `_source`, a sender `_org_id`, or two of them. Names and counts are invented. |
| `w3/routed.ndjson` | Each W3 record as the receiver writes it: `_timestamp_received` the fixed arrival time with the sender's kept as `_timestamp_received_original`, `_source` `main` with the sender's kept as `_source_original`, and `_org_id` `acme`. Key order isn't checked, because the splice and the byte swap write members in different places. |
| `w4/logs.txtpb` | An OTLP logs export in protobuf text format: 4 records under one resource and scope. They cover each kind of attribute value, a map body, a record with no severity text, one with only an observed time and two with no trace. |
| `w4/logs.binpb` | The same export as sent, encoded from the text. |
| `w4/converted.ndjson` | Each W4 record as a row of the OTel logs table. |
| `w4/routed.ndjson` | Each converted row as the router writes it, with `_org_id` `default`. |

After a change to `w4/logs.txtpb`, encode it again from the repo root, with `PROTO` a checkout of open-telemetry/opentelemetry-proto:

```bash
protoc -I "$PROTO" --encode opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest \
  opentelemetry/proto/collector/logs/v1/logs_service.proto \
  < benches/instr/fixtures/w4/logs.txtpb > benches/instr/fixtures/w4/logs.binpb
```

The RFC 3164 lines carry a year (`Nov 30 2018`, `Feb  8 2026`) where the W1 originals have none, because the converter fills a missing year from the clock and the expected output would change with the date.

The expected files are written by hand from the converter's and the router's rules, never from bench output, so a run that changes the result fails rather than resetting what it is checked against.
