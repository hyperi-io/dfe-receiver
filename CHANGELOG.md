# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [1.15.74](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.73...v1.15.74) (2026-12-22)

### What's Changed
* fix: read a --config file through scalo's cascade by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/340
* fix(ci): grant id-token write for release signing by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/336
* fix(build): add pclmulqdq to the local x86_64 CPU floor by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/338
* fix: use the same severity names for GELF and syslog by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/337
* fix: add TLS to the gRPC destination sink by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/339
* fix(deps): move to scalo 2.14.68 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/341
* fix(test): wait for pipeline readiness in test_http_to_kafka by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/343
* fix(flow): list the flow listener as stable and drop flow.experimental by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/345
* fix(kafka): add allow_insecure_transport opt-in by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/346
* fix(docs): document nested env keys under --config by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/347
* fix(tls): move to scalo 2.14.73 and cnsa2 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/348
* fix(deps): move to scalo 2.14.74 and grippo 0.4.0 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/349
* fix(syslog): frame RFC 6587 with grippo's scanner by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/350
* fix(otlp): fall back to the observed time for a log's Timestamp by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/351
* fix(dlq): cap a dead letter before the size check by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/352
* perf(http): share the body buffer on batch splits by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/355
* perf(flow): count buckets only for a new source by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/356
* fix(raw): use std's str::floor_char_boundary by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/357
* fix(security): limit receiver resource use by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/358
* fix(security): check UTF-8 before sonic-rs reads JSON by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/359
* test(fuzz): add receiver fuzz targets and a seed smoke test by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/360
* fix(fuzz): commit the fuzz crate lockfile by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/361
* fix: parse XML on /ingest and add syslog message_xml by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/362
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.8 by @renovate[bot] in https://github.com/hyperi-io/dfe-receiver/pull/364
* test(bench): add the instr bench target by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/354
* fix: autoparse and move to scalo 2.14.81 and grippo 0.5.0 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/365
* fix(deps): move to grippo 0.5.1 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/366
* fix(server): match IP filter and trusted proxies on grippo IpSet by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/367
* fix(fuzz): refresh the fuzz crate's Cargo.lock by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/369
* fix(deps): move to grippo 0.5.4 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/370
* fix(deps): update Rust crate chrono to 0.4.46 by @renovate[bot] in https://github.com/hyperi-io/dfe-receiver/pull/344
* fix(grpc): apply ip_filter on both gRPC ports by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/371
* fix: close five receiver defects by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/372
* fix(test): retry a receiver start on a lost port by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/374
* fix: drop dead code and read modes as enums by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/373
* fix(docs): redraw four diagrams to the standard by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/375
* fix(bench): move to bench-harness 8dcd5f6 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/376
* fix: move to scalo 2.14.83 and grippo 0.5.7 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/377
* fix(docs): say what receiver validation checks by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/378
* fix(docs): clarify config doc comments by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/379
* fix(docs): link CEL to cel.dev on the pages that name it by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/380
* fix(deps): update Rust crate aws-lc-rs to 1.20.0 by @renovate[bot] in https://github.com/hyperi-io/dfe-receiver/pull/381
* fix(deps): move to scalo 2.14.84 and grippo 0.5.10 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/382

## [1.15.73](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.72...v1.15.73) (2026-12-01)

### What's Changed
* fix(docs): set the house diagram frontmatter and name caption elements by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/327
* fix: rebuild on scalo 2.14.48 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/329
* fix: rebuild on scalo 2.14.52 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/330

## [1.15.72](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.71...v1.15.72) (2026-11-27)

### What's Changed
* docs(sidecar): document Fluent Bit HTTP ingest formats by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/296
* fix(deps): use jiff and std for time handling by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/298
* fix(tests): build a cascade per config test by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/300
* fix(pgo): use the contract's shutdown timeout by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/301
* fix(pgo): drop the script's profraw check by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/302
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.7 by @renovate[bot] in https://github.com/hyperi-io/dfe-receiver/pull/297
* fix(deps): update Rust crate pcap-file to v3 by @renovate[bot] in https://github.com/hyperi-io/dfe-receiver/pull/299
* fix(deps): update rust-dependencies by @renovate[bot] in https://github.com/hyperi-io/dfe-receiver/pull/272
* docs: add the NXLog shipping guide by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/303
* fix: rebuild on scalo 2.14.34 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/304
* docs(nxlog): add EE intake and fix the hidden-field note by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/305
* fix: rebuild on scalo 2.14.36 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/306
* fix: rebuild on scalo 2.14.37 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/307
* fix(spool): keep running in memory when the spool won't open by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/308
* fix: rebuild on scalo 2.14.39 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/309
* docs: link CEL to its language definition by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/311
* docs: add Zeek and Suricata shipping pages by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/310
* docs: add SNMP, gNMI and BGP over BMP collector pages by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/312
* fix(fluent): keep the record timestamp, tag and source by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/313
* docs: add Siemens and industrial OT page by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/314
* fix(sink): reject held records for missing topics by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/315
* fix(docs): name the Telegraf meta schema on the OT page by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/317
* fix(tls): move TLS keys to scalo's tls section by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/318
* fix(docs): cite the rewritten dfe-transform-elastic commit by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/319
* fix: correct listener limits, parsing and error handling by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/326

## [1.15.71](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.70...v1.15.71) (2026-11-23)

### What's Changed
* fix(receiver): batch flow packets and reject records for down sinks by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/287
* docs(flow): document flow.enabled and fix links by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/289
* fix(pipeline): reject requests that would go over the memory limit by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/290
* fix(ci): default main releases to candidates by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/291
* fix: rebuild on scalo 2.14.33 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/294
* fix(deps): url 2.5.9 for RUSTSEC-2026-0592 by @catinspace-au in https://github.com/hyperi-io/dfe-receiver/pull/295

## [1.15.70](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.69...v1.15.70) (2026-11-19)

### Bug Fixes

* **catalog:** list the flow ingest as alpha ([0274f69](https://github.com/hyperi-io/dfe-receiver/commit/0274f6918195b9959d1ee49067688403ab9df3b6)), closes [#254](https://github.com/hyperi-io/dfe-receiver/issues/254)
* **pgo:** create Kafka topics before the receiver writes ([acfeae4](https://github.com/hyperi-io/dfe-receiver/commit/acfeae4b4da353ca122763b63afd0388d7f53662))
* **pgo:** create the workload's topics from the host network ([ba35d98](https://github.com/hyperi-io/dfe-receiver/commit/ba35d98ca33d8b845b6066792db7f1c7c3b3b667))
* **receiver:** rebuild on scalo 2.14.32 ([8f5920d](https://github.com/hyperi-io/dfe-receiver/commit/8f5920d52e4380e7ac631af37e390551064bd514)), closes [#253](https://github.com/hyperi-io/dfe-receiver/issues/253)
* **security:** bump libz-sys to 1.1.33 ([98113a8](https://github.com/hyperi-io/dfe-receiver/commit/98113a836d8fee65e8b09d8c3ed27fd894215c8f))
* **tests:** create e2e Kafka topics before the receiver writes ([22e1b45](https://github.com/hyperi-io/dfe-receiver/commit/22e1b45c59b98ed40410f631c7c1c8e319f46bde))
* **tls:** use scalo ServerTls for every listener ([f2cdbac](https://github.com/hyperi-io/dfe-receiver/commit/f2cdbacfb52a5e260fc942af232e537a8393e4ae)), closes [#270](https://github.com/hyperi-io/dfe-receiver/issues/270)

## [1.15.69](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.68...v1.15.69) (2026-11-15)

### Bug Fixes

* **security:** refuse auth reloads the running TLS cannot enforce ([#269](https://github.com/hyperi-io/dfe-receiver/issues/269)) ([7397a88](https://github.com/hyperi-io/dfe-receiver/commit/7397a8817cf86b058f1c100a9da43ddb89ef723e))

## [1.15.68](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.67...v1.15.68) (2026-11-15)

### Bug Fixes

* **scalo:** rebuild on 2.14.30 ([#267](https://github.com/hyperi-io/dfe-receiver/issues/267)) ([308f248](https://github.com/hyperi-io/dfe-receiver/commit/308f2483b6868e405aab146066abfafe793997a4))

## [1.15.67](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.66...v1.15.67) (2026-11-11)

### Bug Fixes

* **scalo:** rebuild on 2.14.29 ([faff75c](https://github.com/hyperi-io/dfe-receiver/commit/faff75c2259e892b401ece4fd1252f403f4b77b4))
* **tests:** read until the server closes in the mTLS refusal checks ([a6415aa](https://github.com/hyperi-io/dfe-receiver/commit/a6415aa4b795edbe6dc52caf9f477b4a354c2725))

## [1.15.66](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.65...v1.15.66) (2026-11-10)

### Bug Fixes

* **ci:** drop Namespace runners, add test-tier ([a6e7ff2](https://github.com/hyperi-io/dfe-receiver/commit/a6e7ff2733947a7cf5e9758536c3a4007083b896))
* **docs:** call the search component dfe-hyperdx ([fb32d9b](https://github.com/hyperi-io/dfe-receiver/commit/fb32d9b6eabbceeabb1188347974dbe46fa0203f))
* **receiver:** use scalo 2.14.28 DLQ events ([#250](https://github.com/hyperi-io/dfe-receiver/issues/250)) ([d77d835](https://github.com/hyperi-io/dfe-receiver/commit/d77d83512627774af688e55f0333000ef273fc56))

## [1.15.65](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.64...v1.15.65) (2026-11-09)

### Bug Fixes

* **deps:** update rust-dependencies ([#244](https://github.com/hyperi-io/dfe-receiver/issues/244)) ([aa8295f](https://github.com/hyperi-io/dfe-receiver/commit/aa8295fce3cda9b4753b33db2457e2df5af9a19f))
* **scalo:** rebuild on scalo 2.14.27 ([2c41549](https://github.com/hyperi-io/dfe-receiver/commit/2c41549c8f143612f3fa9164f48e226072a0f776))

## [1.15.64](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.63...v1.15.64) (2026-11-03)

### Bug Fixes

* **gelf:** skip oversize TCP messages, keep the connection ([#242](https://github.com/hyperi-io/dfe-receiver/issues/242)) ([fc2edd7](https://github.com/hyperi-io/dfe-receiver/commit/fc2edd77305b6d6b2c22fdc1f0f045d7a8780e62))

## [1.15.63](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.62...v1.15.63) (2026-11-03)

### Bug Fixes

* **receiver:** decode syslog, strip originals, fix Fluent Forward chunks ([847324d](https://github.com/hyperi-io/dfe-receiver/commit/847324d53af6a3cdcd5a37a730b11c5e23922652))
* **receiver:** stop acknowledging records the receiver never stored ([3270b95](https://github.com/hyperi-io/dfe-receiver/commit/3270b95f180c72eb5ee01e084f5f50d5615729e8))
* **syslog:** skip oversize frames, batch reads, close idle peers ([#241](https://github.com/hyperi-io/dfe-receiver/issues/241)) ([9c8098b](https://github.com/hyperi-io/dfe-receiver/commit/9c8098bca0c6e594d134e5dd82689a6bcae0ddc6))

## [1.15.62](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.61...v1.15.62) (2026-11-02)

### Bug Fixes

* **deps:** update pulldown-cmark to 0.13.6 ([5b80dca](https://github.com/hyperi-io/dfe-receiver/commit/5b80dca96bf246e741965e1c8883c802116c6b19))
* **image:** restore curl for wait-for-engine ([e73d04f](https://github.com/hyperi-io/dfe-receiver/commit/e73d04f65fdb206aadb8cde5deeee5b11bda5fcb))
* **tests:** vary the starting port offset by pid ([0e5047d](https://github.com/hyperi-io/dfe-receiver/commit/0e5047d8280b0477d2e831f10023787b93e6bb01))

## [1.15.61](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.60...v1.15.61) (2026-11-02)

### Bug Fixes

* bound ingest decodes and close silent, idle and surplus connections ([#230](https://github.com/hyperi-io/dfe-receiver/issues/230)) ([a9e792d](https://github.com/hyperi-io/dfe-receiver/commit/a9e792d9bd0782afe65fa438b5961d7620778a1a))
* close a raw TCP connection whose frame stops arriving part way ([#231](https://github.com/hyperi-io/dfe-receiver/issues/231)) ([fde614c](https://github.com/hyperi-io/dfe-receiver/commit/fde614c406cfb534bfa6994d31b02aa20dcc23fd))
* **kafka:** hold spooled records until broker delivery ([#233](https://github.com/hyperi-io/dfe-receiver/issues/233)) ([b52839c](https://github.com/hyperi-io/dfe-receiver/commit/b52839c23d3981837218bcd1ce5f41d9efec2323))
* take libz-sys 1.1.31 for RUSTSEC-2026-0418 ([#229](https://github.com/hyperi-io/dfe-receiver/issues/229)) ([5ced27c](https://github.com/hyperi-io/dfe-receiver/commit/5ced27c49ee78708d7ebae7bb1123aa75369fa4a))

## [1.15.60](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.59...v1.15.60) (2026-10-29)

### Bug Fixes

* 2.2.2 round on scalo 2.14.22 ([#227](https://github.com/hyperi-io/dfe-receiver/issues/227)) ([d55ffcb](https://github.com/hyperi-io/dfe-receiver/commit/d55ffcbc74cfa7a98ef0a08d9f7600faf5cafe46))
* bring the clippy config to the baseline ([#226](https://github.com/hyperi-io/dfe-receiver/issues/226)) ([869f77d](https://github.com/hyperi-io/dfe-receiver/commit/869f77d2de6e95823bc359ef6177a620acbf3629))
* build the PGO driver before the workload clock starts ([#228](https://github.com/hyperi-io/dfe-receiver/issues/228)) ([5a3ac81](https://github.com/hyperi-io/dfe-receiver/commit/5a3ac8114b771b4ec2dd4daf7d560f4c5b9eb618)), closes [#227](https://github.com/hyperi-io/dfe-receiver/issues/227)
* retry a test receiver whose port was taken before it bound ([#225](https://github.com/hyperi-io/dfe-receiver/issues/225)) ([eea392d](https://github.com/hyperi-io/dfe-receiver/commit/eea392d47bedf5bf307472f3a6558cb05137620b))

## [1.15.59](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.58...v1.15.59) (2026-10-28)

### Bug Fixes

* accept the block-buffer advisory, unreachable here ([#220](https://github.com/hyperi-io/dfe-receiver/issues/220)) ([6e3fb8a](https://github.com/hyperi-io/dfe-receiver/commit/6e3fb8ac13a3e3cc4efd2fe1e1cc6862f7dae3e4))
* declare the repo classification as product ([#218](https://github.com/hyperi-io/dfe-receiver/issues/218)) ([40f29f1](https://github.com/hyperi-io/dfe-receiver/commit/40f29f15875869ecb23d5b5ac87c2076fabac9cb))
* **deps:** update redpandadata/redpanda Docker tag to v26.2.6 ([#209](https://github.com/hyperi-io/dfe-receiver/issues/209)) ([cb3cb38](https://github.com/hyperi-io/dfe-receiver/commit/cb3cb38159df453dafc5826c1246251f85276334))
* **deps:** update Rust crate arc-swap to 1.9.3 ([#210](https://github.com/hyperi-io/dfe-receiver/issues/210)) ([a4d4f1b](https://github.com/hyperi-io/dfe-receiver/commit/a4d4f1b4841902a29bc033b8c9b51c13eb927f22))
* **deps:** update rust-dependencies ([#211](https://github.com/hyperi-io/dfe-receiver/issues/211)) ([489f5b7](https://github.com/hyperi-io/dfe-receiver/commit/489f5b76ac18d892ae30fbb4fe86fee2dc3cc9a4))
* install the rustls provider for TLS ([#217](https://github.com/hyperi-io/dfe-receiver/issues/217)) ([1f4b804](https://github.com/hyperi-io/dfe-receiver/commit/1f4b80455161a65f762f356cb671590cf503a8e8)), closes [#216](https://github.com/hyperi-io/dfe-receiver/issues/216)
* keep the part-token time in the flow rate limiter ([#222](https://github.com/hyperi-io/dfe-receiver/issues/222)) ([e3d25e7](https://github.com/hyperi-io/dfe-receiver/commit/e3d25e72c41d2c9027b55aedf317036525399652))
* name the failed listener in the ingest readyz 503 ([#221](https://github.com/hyperi-io/dfe-receiver/issues/221)) ([acb1b18](https://github.com/hyperi-io/dfe-receiver/commit/acb1b18b45761d1533475def5bf76cd88066c366))
* rebuild on scalo 2.14.21 ([6da81bf](https://github.com/hyperi-io/dfe-receiver/commit/6da81bf1b71c3daf321026b47c01ae370af614bf))
* take a syslog token as the tag only when it reads name: or name[pid]: ([#215](https://github.com/hyperi-io/dfe-receiver/issues/215)) ([3e005fb](https://github.com/hyperi-io/dfe-receiver/commit/3e005fb90c075889f77e9d55b060276d8132287c)), closes [#212](https://github.com/hyperi-io/dfe-receiver/issues/212)
* update the lockfile to the newest compatible releases ([#223](https://github.com/hyperi-io/dfe-receiver/issues/223)) ([8746441](https://github.com/hyperi-io/dfe-receiver/commit/8746441908fd3bf2ae6fb70e717982b130d589b6))
* validate TLS listeners with real peers ([#219](https://github.com/hyperi-io/dfe-receiver/issues/219)) ([94836ef](https://github.com/hyperi-io/dfe-receiver/commit/94836efebb1f14dfd345f471ec112089ddec3ae5))

## [1.15.58](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.57...v1.15.58) (2026-10-24)

### Bug Fixes

* take scalo 2.14.20 and ctutils 0.4.5 ([#207](https://github.com/hyperi-io/dfe-receiver/issues/207)) ([e8cb070](https://github.com/hyperi-io/dfe-receiver/commit/e8cb070f38d666cf2bf522cf75404fc2ad2d35b8))

## [1.15.57](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.56...v1.15.57) (2026-10-23)

### Bug Fixes

* **config:** pick Kafka or gRPC with one transport key ([#206](https://github.com/hyperi-io/dfe-receiver/issues/206)) ([86132e7](https://github.com/hyperi-io/dfe-receiver/commit/86132e7a7feb9bd2bcd934b66802b25c1c61cd1a))

## [1.15.56](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.55...v1.15.56) (2026-10-22)

### Bug Fixes

* drop the DFE_RECEIVER_BEARER_TOKENS env and its secret group ([#204](https://github.com/hyperi-io/dfe-receiver/issues/204)) ([772833a](https://github.com/hyperi-io/dfe-receiver/commit/772833ada669f9ad5f45d3b0319ada5324553a6c))

## [1.15.55](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.54...v1.15.55) (2026-10-22)

### Bug Fixes

* **auth:** build scalo secrets-aws for aws: specs ([#203](https://github.com/hyperi-io/dfe-receiver/issues/203)) ([1a1cef9](https://github.com/hyperi-io/dfe-receiver/commit/1a1cef959522c173db814cb046b074622ad071df))

## [1.15.54](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.53...v1.15.54) (2026-10-21)

### Bug Fixes

* **deps:** update redpandadata/redpanda Docker tag to v26.2.4 ([#197](https://github.com/hyperi-io/dfe-receiver/issues/197)) ([366a447](https://github.com/hyperi-io/dfe-receiver/commit/366a44746d3cb40e5e0072c2280544bb89758639))
* **routing:** bind _org_id to the sender's orgs ([#202](https://github.com/hyperi-io/dfe-receiver/issues/202)) ([9af6cd6](https://github.com/hyperi-io/dfe-receiver/commit/9af6cd6681249777c207da7ff450245e845cdff2))

## [1.15.53](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.52...v1.15.53) (2026-10-21)

### Bug Fixes

* rebuild on scalo 2.14.18 ([#201](https://github.com/hyperi-io/dfe-receiver/issues/201)) ([a83a2e9](https://github.com/hyperi-io/dfe-receiver/commit/a83a2e969500c140191d616eec708e2b853c1668))

## [1.15.52](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.51...v1.15.52) (2026-10-20)

### Bug Fixes

* refuse non-object records so a nested _org_id cannot pass the strip ([#200](https://github.com/hyperi-io/dfe-receiver/issues/200)) ([53d1721](https://github.com/hyperi-io/dfe-receiver/commit/53d172102df79119e5e89766bbe9c2c25ced687f))

## [1.15.51](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.50...v1.15.51) (2026-10-19)

### Bug Fixes

* drop a sender-supplied _org_id unless routing.source_org_id allows it ([#199](https://github.com/hyperi-io/dfe-receiver/issues/199)) ([05cbeaa](https://github.com/hyperi-io/dfe-receiver/commit/05cbeaafdc1fb0d48b2cb2967c4fb7a9ae00d7bf))

## [1.15.50](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.49...v1.15.50) (2026-10-17)

### Bug Fixes

* rebuild on scalo 2.14.17 ([ac0e274](https://github.com/hyperi-io/dfe-receiver/commit/ac0e274208df94b0b9221b40087159e94f5037dd))

## [1.15.49](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.48...v1.15.49) (2026-10-14)

### Bug Fixes

* rebuild on scalo 2.14.15 and rustls 0.23.46 ([1afdd15](https://github.com/hyperi-io/dfe-receiver/commit/1afdd1593c585e601bb7333c4619d539e3cef563))

## [1.15.48](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.47...v1.15.48) (2026-10-14)

### Bug Fixes

* rebuild on scalo 2.14.13 and fail startup on a config that does not fit ([#194](https://github.com/hyperi-io/dfe-receiver/issues/194)) ([03410e9](https://github.com/hyperi-io/dfe-receiver/commit/03410e9df0e5601f98c1b93042071b193c9ce3c9))

## [1.15.47](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.46...v1.15.47) (2026-10-13)

### Bug Fixes

* rebuild on scalo 2.14.11 ([#192](https://github.com/hyperi-io/dfe-receiver/issues/192)) ([a7004d6](https://github.com/hyperi-io/dfe-receiver/commit/a7004d6f3ba88e33512afc3866c8f8b7f5cc0402))

## [1.15.46](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.45...v1.15.46) (2026-10-13)

### Bug Fixes

* build and retire gRPC senders on reload ([#190](https://github.com/hyperi-io/dfe-receiver/issues/190)) ([fbd03bb](https://github.com/hyperi-io/dfe-receiver/commit/fbd03bb669ae920122fe772741d4aaad5484ce23))
* readdress spooling destinations on reload ([#191](https://github.com/hyperi-io/dfe-receiver/issues/191)) ([f79fad5](https://github.com/hyperi-io/dfe-receiver/commit/f79fad5dcac151ce159399855f898217e278f384))

## [1.15.45](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.44...v1.15.45) (2026-10-12)

### Bug Fixes

* rebuild on scalo 2.14.9 ([0f3fac3](https://github.com/hyperi-io/dfe-receiver/commit/0f3fac3bbfcecd657cab13e03305a75ad71a2318))

## [1.15.44](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.43...v1.15.44) (2026-10-11)

### Bug Fixes

* move to scalo 2.14.6, drop --emit-helm ([bb22c3a](https://github.com/hyperi-io/dfe-receiver/commit/bb22c3ad1284273d7edc6995644fcc33e5f2d126))

## [1.15.43](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.42...v1.15.43) (2026-10-09)

### Bug Fixes

* emit deployment contract v4 ([#182](https://github.com/hyperi-io/dfe-receiver/issues/182)) ([72baec6](https://github.com/hyperi-io/dfe-receiver/commit/72baec6c4cbbf922ec710ba88276945975a9fd94))
* give the file DLQ a writable path under the read-only root ([#184](https://github.com/hyperi-io/dfe-receiver/issues/184)) ([f0da60a](https://github.com/hyperi-io/dfe-receiver/commit/f0da60a6168a5479de806aae5b78f3879958f045))
* move to scalo 2.14.4 so the UDP public Service takes its own address ([#183](https://github.com/hyperi-io/dfe-receiver/issues/183)) ([9e9f829](https://github.com/hyperi-io/dfe-receiver/commit/9e9f829b52e4c9f02baaf6401c2b619f8ba64607))

## [1.15.42](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.41...v1.15.42) (2026-10-06)

### Bug Fixes

* bound the receiver's edge and make its security signals real ([#169](https://github.com/hyperi-io/dfe-receiver/issues/169)) ([347ffc4](https://github.com/hyperi-io/dfe-receiver/commit/347ffc480abbcd2c869982c09f5410a843e74adb))
* **ci:** pass optimize-tier through to rust-ci ([#165](https://github.com/hyperi-io/dfe-receiver/issues/165)) ([cc07306](https://github.com/hyperi-io/dfe-receiver/commit/cc07306cf042f5a6538b981657d5e31ed41a4c40)), closes [hyperi-io/hyperi-ci#262](https://github.com/hyperi-io/hyperi-ci/issues/262)
* clear clippy 1.99 lints and rename fetch_update ([#176](https://github.com/hyperi-io/dfe-receiver/issues/176)) ([c1d1f0b](https://github.com/hyperi-io/dfe-receiver/commit/c1d1f0b176e3ac0412f838e56c60ca4c550e4cc9))
* close the receiver's fail-open auth paths ([#173](https://github.com/hyperi-io/dfe-receiver/issues/173)) ([d07a1e2](https://github.com/hyperi-io/dfe-receiver/commit/d07a1e2957eabae529daee76e34b82df575c10cd)), closes [#126](https://github.com/hyperi-io/dfe-receiver/issues/126) [#127](https://github.com/hyperi-io/dfe-receiver/issues/127)
* **deps:** update dependencies for GA ([#178](https://github.com/hyperi-io/dfe-receiver/issues/178)) ([73c2f2e](https://github.com/hyperi-io/dfe-receiver/commit/73c2f2ea4b4744ee6b16905a99635e8e4817456f))
* drop a stale publishing spec and internal refs ([#159](https://github.com/hyperi-io/dfe-receiver/issues/159)) ([0c9af4b](https://github.com/hyperi-io/dfe-receiver/commit/0c9af4bb5020006b2531cbb7ee5f72f4bb6ceb81))
* drop the JFrog registry from the cargo config ([#158](https://github.com/hyperi-io/dfe-receiver/issues/158)) ([b0e6a08](https://github.com/hyperi-io/dfe-receiver/commit/b0e6a081af43cf991a18851422e4ade68c68e190))
* honour the version-check opt-out ([#164](https://github.com/hyperi-io/dfe-receiver/issues/164)) ([4e5794e](https://github.com/hyperi-io/dfe-receiver/commit/4e5794e4f625bc6869d564b24670c237707dd893)), closes [#163](https://github.com/hyperi-io/dfe-receiver/issues/163)
* **metrics:** count records, list every series ([#167](https://github.com/hyperi-io/dfe-receiver/issues/167)) ([0828dec](https://github.com/hyperi-io/dfe-receiver/commit/0828dec5b83419d4bdd96cdab4492d71cbc9cc15))
* move to scalo 2.14.0 and turn PGO and BOLT on for GA ([#177](https://github.com/hyperi-io/dfe-receiver/issues/177)) ([b831189](https://github.com/hyperi-io/dfe-receiver/commit/b831189f1689bcb2626754edaeef9e993aaea1ec))
* pgo workload drives real ingest to kafka ([#172](https://github.com/hyperi-io/dfe-receiver/issues/172)) ([c65d6ac](https://github.com/hyperi-io/dfe-receiver/commit/c65d6ac5761b9f5007317f81c5a5a8858314b331))
* run the test broker on the kafka dfe deploys ([#170](https://github.com/hyperi-io/dfe-receiver/issues/170)) ([46dc838](https://github.com/hyperi-io/dfe-receiver/commit/46dc8383c34e3eafbe24dc7fb82df26004584637))
* **test:** run the Kafka test broker on the JVM image ([#166](https://github.com/hyperi-io/dfe-receiver/issues/166)) ([7ee1d47](https://github.com/hyperi-io/dfe-receiver/commit/7ee1d47e356ccdcd0cb31e58c02fd54f3eb9086a))
* throttle validation logs and count 429s ([#171](https://github.com/hyperi-io/dfe-receiver/issues/171)) ([4440e2d](https://github.com/hyperi-io/dfe-receiver/commit/4440e2d0632f0c1d8b415cac0c7aef4a849cf010))
* validate the kafka config before building the producer ([#174](https://github.com/hyperi-io/dfe-receiver/issues/174)) ([cad24a1](https://github.com/hyperi-io/dfe-receiver/commit/cad24a13aa10732b324ec8f582189dedc9e3df0a))

## [1.15.41](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.40...v1.15.41) (2026-09-27)

### Bug Fixes

* clear the warn-tier findings and reap only dead-run test containers ([#152](https://github.com/hyperi-io/dfe-receiver/issues/152)) ([58152db](https://github.com/hyperi-io/dfe-receiver/commit/58152db04856f26b8659321d70ea7565f8d8ecbc))
* flow no-port readiness, Kafka flush count, DLQ ack wait ([#151](https://github.com/hyperi-io/dfe-receiver/issues/151)) ([01981d0](https://github.com/hyperi-io/dfe-receiver/commit/01981d07ab14cc41ede9e9e54e1d43cfc0525627)), closes [#195](https://github.com/hyperi-io/dfe-receiver/issues/195)
* hold each answer until delivery is confirmed ([#155](https://github.com/hyperi-io/dfe-receiver/issues/155)) ([0a3823f](https://github.com/hyperi-io/dfe-receiver/commit/0a3823fed97da0b4d6fc580337dd0f48e5c2199d))
* **metrics:** count each received record once ([#153](https://github.com/hyperi-io/dfe-receiver/issues/153)) ([40ca5aa](https://github.com/hyperi-io/dfe-receiver/commit/40ca5aa62114ff68275183c582584c1065769f9a))
* never answer success for a record not taken ([#154](https://github.com/hyperi-io/dfe-receiver/issues/154)) ([d7d2fb6](https://github.com/hyperi-io/dfe-receiver/commit/d7d2fb6dd127f6611a812c65377b41f380e23559))
* refuse JSON nested past 64 levels, JSON is the only payload format ([56472a7](https://github.com/hyperi-io/dfe-receiver/commit/56472a72c57e9b2ebc88722b1bff1437c4108d41))

### Performance Improvements

* faster JSON depth guard, same verdicts ([#157](https://github.com/hyperi-io/dfe-receiver/issues/157)) ([3aac688](https://github.com/hyperi-io/dfe-receiver/commit/3aac6889981cc7efe981f31c56da992da3bcf907))

## [1.15.40](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.39...v1.15.40) (2026-09-24)

### Bug Fixes

* rebuild on scalo 2.12.10 ([8c0851a](https://github.com/hyperi-io/dfe-receiver/commit/8c0851a70ad6f589b318a56d6b334ba3331683bc))
* **server:** surface listener bind failures and gate readiness on every listener ([#149](https://github.com/hyperi-io/dfe-receiver/issues/149)) ([a1f9eb4](https://github.com/hyperi-io/dfe-receiver/commit/a1f9eb4ca09d4e4a74b397253d3b71321d8248f6))
* **tests:** stop racing for listener ports ([#148](https://github.com/hyperi-io/dfe-receiver/issues/148)) ([a4f73ff](https://github.com/hyperi-io/dfe-receiver/commit/a4f73ff352b2c7063cfef8c7eb617fb674ec49ef))

## [1.15.39](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.38...v1.15.39) (2026-09-24)

### Bug Fixes

* **deps:** sha2 0.11, netgauze 0.13, rust deps ([#143](https://github.com/hyperi-io/dfe-receiver/issues/143)) ([8ee4981](https://github.com/hyperi-io/dfe-receiver/commit/8ee498165fd8ca4fa85819bf55b8945a4454abd7))
* **pipeline:** start the orchestrator before the listeners, not at shutdown ([#144](https://github.com/hyperi-io/dfe-receiver/issues/144)) ([602a5b4](https://github.com/hyperi-io/dfe-receiver/commit/602a5b41aa77fecfd2fad8f7de1b2a7937575c36)), closes [#132](https://github.com/hyperi-io/dfe-receiver/issues/132)
* prove a 202 survives a gRPC outage ([#142](https://github.com/hyperi-io/dfe-receiver/issues/142)) ([dd0cd97](https://github.com/hyperi-io/dfe-receiver/commit/dd0cd976217c51c61b9b9ddf3d10696918a28ec3))
* rebuild on scalo 2.12.9 ([#147](https://github.com/hyperi-io/dfe-receiver/issues/147)) ([90204b4](https://github.com/hyperi-io/dfe-receiver/commit/90204b4921f399b5a1cbb8064716873481a5456c))
* stop one oversized record blocking the drain ([#146](https://github.com/hyperi-io/dfe-receiver/issues/146)) ([72d9624](https://github.com/hyperi-io/dfe-receiver/commit/72d96242f0c40c31c62fc5a88f9c4423761df38f))

## [1.15.37](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.36...v1.15.37) (2026-09-24)

### Bug Fixes

* **auth:** read credential specs through scalo's resolver ([17a832b](https://github.com/hyperi-io/dfe-receiver/commit/17a832b4c43eb924211ec65d7868f5b6cd90d542))
* **ci:** skip PGO and BOLT for the rc.14 workstream ([#136](https://github.com/hyperi-io/dfe-receiver/issues/136)) ([bcc74d6](https://github.com/hyperi-io/dfe-receiver/commit/bcc74d6a18b8424e4167ca21f126581bd6ac36ea))
* dead-letter to dfe_receiver_dlq by default ([19718d9](https://github.com/hyperi-io/dfe-receiver/commit/19718d98e185f7044dbc5fb46a9365636b499760))
* **docs:** add the README `## Context` section and docs/architecture.md ([#133](https://github.com/hyperi-io/dfe-receiver/issues/133)) ([640b65b](https://github.com/hyperi-io/dfe-receiver/commit/640b65b323fafe39e6ab7ab0c2ec8fd8d817ec4c))
* **docs:** name scalo, not rustlib ([#135](https://github.com/hyperi-io/dfe-receiver/issues/135)) ([b2176aa](https://github.com/hyperi-io/dfe-receiver/commit/b2176aa426dfa24a1de1d7eeb6d98bdb5508eca1))
* **server:** apply the configured IP filter and rate limit on every listener ([57a7018](https://github.com/hyperi-io/dfe-receiver/commit/57a70181a48fa3fdc1c90ce455542d424afeaf15))
* **sink:** observe Kafka delivery reports, and flush off the runtime worker ([4bd38d7](https://github.com/hyperi-io/dfe-receiver/commit/4bd38d7a2490c4100900eabeb0248c66cd86b39c)), closes [scalo-rs#26](https://github.com/hyperi-io/scalo-rs/issues/26) [#117](https://github.com/hyperi-io/dfe-receiver/issues/117)

## [1.15.36](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.35...v1.15.36) (2026-09-15)

### Bug Fixes

* **webhook:** accept signed webhooks on a generic intake ([374561e](https://github.com/hyperi-io/dfe-receiver/commit/374561e34278bdfb9843bb99507e958694c39ac9))

## [1.15.35](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.34...v1.15.35) (2026-09-12)

### Bug Fixes

* **deps:** update dependency vectordotdev/vector to v0.58.0 ([#89](https://github.com/hyperi-io/dfe-receiver/issues/89)) ([1e4d892](https://github.com/hyperi-io/dfe-receiver/commit/1e4d8922408d3573c8adba4b1c57b1972516fff3))
* **docs:** buffer.memory_limit auto-detects 85% of the cgroup limit, not 67% ([#100](https://github.com/hyperi-io/dfe-receiver/issues/100)) ([23f48b0](https://github.com/hyperi-io/dfe-receiver/commit/23f48b0e40008528df0d0b07d238250f87fddd71))
* rebuild on scalo 2.12.2 ([ba47330](https://github.com/hyperi-io/dfe-receiver/commit/ba47330354c7773a2e919951e97aa3f9863e1bd3))

## [1.15.34](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.33...v1.15.34) (2026-09-10)

### Bug Fixes

* **auth:** close six settings that parse cleanly and enforce nothing ([ea7edf2](https://github.com/hyperi-io/dfe-receiver/commit/ea7edf206845eaa25ef3e09bee34a1db26d09e80)), closes [#74](https://github.com/hyperi-io/dfe-receiver/issues/74) [#74](https://github.com/hyperi-io/dfe-receiver/issues/74)
* **config:** drop a comment describing a setting that is not there ([fa5fd70](https://github.com/hyperi-io/dfe-receiver/commit/fa5fd7052205dd9e36c0be81cd1bc6f25795b302))
* **deployment:** declare the Kafka SASL env names the receiver actually reads ([be46260](https://github.com/hyperi-io/dfe-receiver/commit/be462606b743dc99309124e29264d85c1eb06451))
* **deps:** raise the scalo floor to 2.12.1 ([2f45899](https://github.com/hyperi-io/dfe-receiver/commit/2f45899d1319b3dc46f2ffb658a547bc30b50e6f)), closes [#74](https://github.com/hyperi-io/dfe-receiver/issues/74) [#75](https://github.com/hyperi-io/dfe-receiver/issues/75) [#76](https://github.com/hyperi-io/dfe-receiver/issues/76) [#77](https://github.com/hyperi-io/dfe-receiver/issues/77) [#79](https://github.com/hyperi-io/dfe-receiver/issues/79) [#81](https://github.com/hyperi-io/dfe-receiver/issues/81)
* **health:** stop a shared sink outage emptying the Service ([261aa4e](https://github.com/hyperi-io/dfe-receiver/commit/261aa4e2a4db058f3554e17ec793531e12f726cc))
* **pipeline:** release tracked bytes when a request is cancelled ([8363c3a](https://github.com/hyperi-io/dfe-receiver/commit/8363c3a9c43fc9064f0a58f3ee37c4146fd6d1bb))

## [1.15.33](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.32...v1.15.33) (2026-09-10)

### Bug Fixes

* **http:** split a batched ingest body into one event per element ([ab37eb9](https://github.com/hyperi-io/dfe-receiver/commit/ab37eb947ecbd002c45d15660197794dd9ec6d1f))
* **test:** batched-ingest test names DestinationRef::One ([4ec613f](https://github.com/hyperi-io/dfe-receiver/commit/4ec613f84d233b1b58f775ef09e1f5ad8c4ce351))

## [1.15.32](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.31...v1.15.32) (2026-09-09)

### Bug Fixes

* wire, refuse or remove the four unwired loader keys ([#95](https://github.com/hyperi-io/dfe-receiver/issues/95)) ([5df1a00](https://github.com/hyperi-io/dfe-receiver/commit/5df1a00c1a37a8f9fef4d60522d271a60f685917))

## [1.15.31](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.30...v1.15.31) (2026-09-09)

### Bug Fixes

* an unmatched record is stamped _source main ([642ff80](https://github.com/hyperi-io/dfe-receiver/commit/642ff80adeaff6cb639c7f0f78bc34b67b889a35))

## [1.15.30](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.29...v1.15.30) (2026-09-09)

### Bug Fixes

* named destinations with fan-out and hold-and-backpressure on direct ([06ed3e4](https://github.com/hyperi-io/dfe-receiver/commit/06ed3e4940d504431895c97ee56cf3c5947f3b2d))
* rebuild on scalo 2.12.1 ([de72e17](https://github.com/hyperi-io/dfe-receiver/commit/de72e17c4774e4c7da4290420b2cacaf2f8182b0))

## [1.15.29](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.28...v1.15.29) (2026-09-08)

### Bug Fixes

* **routing:** write the matched source into the record ([d3ba48d](https://github.com/hyperi-io/dfe-receiver/commit/d3ba48d2005046853207c21b7c2bbe7a0db25577))

## [1.15.28](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.27...v1.15.28) (2026-09-08)

### Bug Fixes

* **grpc:** accept gzip on the vector ingest, and pin _source routing ([1c3c3ba](https://github.com/hyperi-io/dfe-receiver/commit/1c3c3ba00f7c76cadb5afe960641ac7a23589101))

## [1.15.27](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.26...v1.15.27) (2026-08-28)

### Bug Fixes

* version check on by default via the releases endpoint ([a30e6c4](https://github.com/hyperi-io/dfe-receiver/commit/a30e6c4cc5d19ad81341cffb9cb19bcafac1e8e9))

## [1.15.26](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.25...v1.15.26) (2026-08-27)

### Bug Fixes

* scalo 2.10.14 + startup version check ([9adaabe](https://github.com/hyperi-io/dfe-receiver/commit/9adaabe8d12eed65a011456606abb762ad01e918))

## [1.15.25](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.24...v1.15.25) (2026-08-23)

### Bug Fixes

* **deps:** clear the h2 and rkyv advisories, drop mimalloc, modernise the deny config ([7d842d0](https://github.com/hyperi-io/dfe-receiver/commit/7d842d0aab4f04de718b1655ee8c5b972b883d84))

## [1.15.24](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.23...v1.15.24) (2026-08-23)

### Bug Fixes

* **deps:** adopt scalo 2.10.13 ([#68](https://github.com/hyperi-io/dfe-receiver/issues/68)) ([bf84ddc](https://github.com/hyperi-io/dfe-receiver/commit/bf84ddc7b9b43c92b6c0e19ba3a4f8a22513a318))

## [1.15.23](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.22...v1.15.23) (2026-08-18)

## [1.15.22](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.21...v1.15.22) (2026-08-18)

## [1.15.21](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.20...v1.15.21) (2026-08-18)

## [1.15.20](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.19...v1.15.20) (2026-08-17)

## [1.15.19](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.18...v1.15.19) (2026-08-04)

## [1.15.18](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.17...v1.15.18) (2026-08-03)

# 1.0.0 (2026-06-01)


### Bug Fixes

* add 3-mode envelope renderer (canonical, canonical_with_raw, exploded) ([84e0a26](https://github.com/hyperi-io/dfe-receiver/commit/84e0a26e120cfb7e73d372292dfaeb0d8924e506))
* add base_image field to DeploymentContract ([c58b25a](https://github.com/hyperi-io/dfe-receiver/commit/c58b25a5f392a9c02dc23553ab8593592f69ae9c))
* add build.type app, remove legacy publish workflow ([40ff337](https://github.com/hyperi-io/dfe-receiver/commit/40ff3376b9be33968368554562cc8bd2ea225f91))
* add canonical flow + counter record schema (incl NSEL and NAT44 fields) ([a288008](https://github.com/hyperi-io/dfe-receiver/commit/a28800838d8cca680d59bae8497a59ca9cce02e7))
* add criterion benches for flow decode + envelope ([c6ef5f0](https://github.com/hyperi-io/dfe-receiver/commit/c6ef5f025edb4646ee07ac2b407276f951377fc4))
* add debug and trace logging for request handling, routing, and sinks ([bc177eb](https://github.com/hyperi-io/dfe-receiver/commit/bc177eb70d7345b99886ec5f9d0d20e1f501541e))
* add end-to-end integration tests for NetFlow + sFlow via testcontainers ([b4bee62](https://github.com/hyperi-io/dfe-receiver/commit/b4bee6258d794569c921e4c0b412113e710add51))
* add flow config types (unified + split modes, experimental marker) ([8d463a7](https://github.com/hyperi-io/dfe-receiver/commit/8d463a7e0283bc36426891c10abb6b397d58eb78))
* add flow protocol-kind dispatch + length sanity checks ([d4cdf7f](https://github.com/hyperi-io/dfe-receiver/commit/d4cdf7f2a41349571a7636ff5377c2af2a7b6e0c))
* add FlowDecoder trait + DecodedPacket struct ([2f66930](https://github.com/hyperi-io/dfe-receiver/commit/2f669303687cfd7f5a999798f230da36886bca98))
* add FlowHandler (unified + split modes) impl ProtocolHandler ([eec75e6](https://github.com/hyperi-io/dfe-receiver/commit/eec75e6f68bb9be32d14ac97a19b2ce8f62b8cbe))
* add Fluent Forward, GELF handlers and integration tests [skip ci] ([125dcbd](https://github.com/hyperi-io/dfe-receiver/commit/125dcbd4dab8d73f120357da77379f9ce96d9251))
* add gitignore entry to trigger CI for semantic-release ([415cbdd](https://github.com/hyperi-io/dfe-receiver/commit/415cbddcb563fc3780fa17fc80676118870f010e))
* add NetflowDecoder with hand-rolled v5 + netgauze v9/IPFIX wiring ([818d948](https://github.com/hyperi-io/dfe-receiver/commit/818d94813cda128481b57ede6d1eb52d4dd2199b))
* add netgauze, nom, socket2, dashmap deps for flow handler ([147fa9c](https://github.com/hyperi-io/dfe-receiver/commit/147fa9c9c7fd89f2e37b3c36c077838b1ad10c9e))
* add otel/hyperdx output modes to prometheus remote write ([463d9fa](https://github.com/hyperi-io/dfe-receiver/commit/463d9fa2cc096db4506c4c141e328336899b07e6))
* add per-source-IP rate limiter (DashMap + atomic bucket) ([27409fd](https://github.com/hyperi-io/dfe-receiver/commit/27409fd1174d60a4f6a7fc1f82b68975847561ca))
* add process_batch() for multi-message handler batching ([0fe4047](https://github.com/hyperi-io/dfe-receiver/commit/0fe40474862e5e0039f1a6dc7b85d36bd4a5efa9))
* add proptest fuzz harness for NetflowDecoder + SflowDecoder ([cf4972f](https://github.com/hyperi-io/dfe-receiver/commit/cf4972f7356b8dffd355e5d39aabbad5ad849ed7))
* add real-world PCAP corpus + integration tests for flow decoders ([3cb2b1c](https://github.com/hyperi-io/dfe-receiver/commit/3cb2b1c78b8c5a65fa9c145eaebbbfb5a2f34ec6))
* add request duration histogram, active connections gauge, hot path optimisations ([9aea116](https://github.com/hyperi-io/dfe-receiver/commit/9aea116580058fcbfc14aca736b32a41dde9901c))
* add sFlow v5 decoder (nom parser + canonical mapping + sampled-IP walker) ([269fdf7](https://github.com/hyperi-io/dfe-receiver/commit/269fdf731e733a3552014c38cbc8e364f31550ba))
* add template_miss test documenting netgauze 0.12 limitation ([2817d59](https://github.com/hyperi-io/dfe-receiver/commit/2817d5910ce9128e58bfd3e8a3201cc0fc7aae6a))
* add typos.toml to configure spell checker ([ccf689d](https://github.com/hyperi-io/dfe-receiver/commit/ccf689d88d11f81c83b26ee6b61c09d9ef220954))
* add UDP flow listener with gates, recvmmsg fallback, kernel-drop polling ([5292b9b](https://github.com/hyperi-io/dfe-receiver/commit/5292b9b0f77bcda8d8cf7a4bea9ab9c66c6f355b))
* add version check on startup, document crates.io-only rustlib rule ([df5fddf](https://github.com/hyperi-io/dfe-receiver/commit/df5fddf44d3c63698422dd8fd863743cb3cf3bd2))
* add worker feature for future parallel batch validation ([0733076](https://github.com/hyperi-io/dfe-receiver/commit/0733076721d4a6cdd0dc07e093f27802b6417069))
* adopt v2.7.1 DLQ API (Dlq::spawn + queue-admission send semantics) ([bf3d39d](https://github.com/hyperi-io/dfe-receiver/commit/bf3d39dde55c0572b52bf37e0248f508c3e44c57))
* align VERSION file with latest release tag ([4677649](https://github.com/hyperi-io/dfe-receiver/commit/46776498eb707a7b90671d5262972a5e06e33396))
* allow clippy format lints in test modules ([96165f3](https://github.com/hyperi-io/dfe-receiver/commit/96165f347b3d012ae1dd59628cbcc4a61b139289))
* allow clippy lints in test modules for unwrap and format helpers ([dcbbbe4](https://github.com/hyperi-io/dfe-receiver/commit/dcbbbe47f3c5e04dbd55296174f6117e8aa557ff))
* Allow explicit config file specification for config ([075da34](https://github.com/hyperi-io/dfe-receiver/commit/075da34642c97943a7871d1eb0676f83e80513b8))
* allow unwrap/expect in test code ([5548b74](https://github.com/hyperi-io/dfe-receiver/commit/5548b747f06b2582a238654b6f6a40ef1444f129))
* auto-download vector binary for integration tests ([540a3e4](https://github.com/hyperi-io/dfe-receiver/commit/540a3e4efa50299a16335f6922ebd6c35718deef))
* bump hyperi-rustlib to >=2.4.3 and add DeploymentContract fields ([8ed1456](https://github.com/hyperi-io/dfe-receiver/commit/8ed14567d3e17803bbeb4588ba8f979ad2ee7e7a))
* bump hyperi-rustlib to >=2.5.4, handle FilteredDlq variant ([00392c4](https://github.com/hyperi-io/dfe-receiver/commit/00392c46c4c4a1d93d6717174314f6986a3e37f1))
* canary release through BOLT + R2 on ARC runner v1.12.1 ([1ae5a9d](https://github.com/hyperi-io/dfe-receiver/commit/1ae5a9d62ef05eabc38d5ca06d63a50894102a2d))
* cargo fmt formatting ([63fe3d1](https://github.com/hyperi-io/dfe-receiver/commit/63fe3d126944fb1cfc0659143b1d6956a2b969c2))
* change default_source from "dfe" to "default" [skip ci] ([faf406b](https://github.com/hyperi-io/dfe-receiver/commit/faf406b9f99f3edc31d88140a2838cf5604240a8))
* Checkout the proper repos instead of stubs ([61d8742](https://github.com/hyperi-io/dfe-receiver/commit/61d87421e284ee3b45c9351a3d9596ce14e4893e))
* **ci:** add --allow-dirty flag for cargo publish ([5bb0ef2](https://github.com/hyperi-io/dfe-receiver/commit/5bb0ef2be91161206be7826fb6a498b333d0e26d))
* **ci:** add GitHub App token for private repo access in release workflow ([fc0939e](https://github.com/hyperi-io/dfe-receiver/commit/fc0939ead5556f0a88426aef5ec943b6c32f6d14))
* **ci:** add libcurl-dev for rdkafka build in release workflow ([35ec7fb](https://github.com/hyperi-io/dfe-receiver/commit/35ec7fbe23b91d22eeac176ff9cc8acf1f3460f1))
* **ci:** bump hyperi-ci reusable workflow pin to v2.6.4 ([1132feb](https://github.com/hyperi-io/dfe-receiver/commit/1132febcfa5c1e18536fad076fb69171ecbd5526))
* **ci:** exclude non-source directories from cargo package ([08ff37d](https://github.com/hyperi-io/dfe-receiver/commit/08ff37d971aa89dea48a6bb3f2aafe69bc49a096))
* **ci:** swap PGO workload Kafka JVM for Redpanda (closes [#34](https://github.com/hyperi-io/dfe-receiver/issues/34)) ([8e6704a](https://github.com/hyperi-io/dfe-receiver/commit/8e6704a0ecf9e54abb896d5820a869028bbfb256))
* **ci:** unpin hyperi-ci workflow from v1.5.0 digest to [@main](https://github.com/main) ([27da481](https://github.com/hyperi-io/dfe-receiver/commit/27da481acc97ded8b3c7b7c0c1ffe51400b1c582)), closes [#27](https://github.com/hyperi-io/dfe-receiver/issues/27)
* cleanup pre-existing expect()-on-Option + rustfmt ([f0d3bc4](https://github.com/hyperi-io/dfe-receiver/commit/f0d3bc4943714105f90153a2c12412ecde003eb8))
* **cli:** align with dfe-loader StandardCommand pattern ([2b8b69d](https://github.com/hyperi-io/dfe-receiver/commit/2b8b69d2b29fdc03164692e12c89c66ebdfcf811))
* clippy explicit_iter_loop in slowloris test ([62ab346](https://github.com/hyperi-io/dfe-receiver/commit/62ab346a068b2a72a641f69e1ac048dbdbb831c6))
* clippy field_reassign_with_default and expect_used in tests ([40feaaf](https://github.com/hyperi-io/dfe-receiver/commit/40feaafc023e318e41eefefcfeb11ffca5367460))
* clippy lints introduced in Rust 1.95 ([6676805](https://github.com/hyperi-io/dfe-receiver/commit/6676805784550f150aa24c3d40bc5f40244a6b64))
* clippy pedantic + rust 1.95 lints across flow modules and tests ([16773b2](https://github.com/hyperi-io/dfe-receiver/commit/16773b285cbdf13e5fe69fb508431897cef0c2bd))
* code review remediations ([74cf826](https://github.com/hyperi-io/dfe-receiver/commit/74cf826c131a9e0179f939522ad120f7b2c6efe2))
* complete v2.7.1 DLQ API migration in test files ([d35b03a](https://github.com/hyperi-io/dfe-receiver/commit/d35b03ad24469a30a106920ee4277282f76e7bdc))
* complete v2.7.1 DLQ migration — runtime + fmt fixups ([0b73f3c](https://github.com/hyperi-io/dfe-receiver/commit/0b73f3c13adfefacb68607af1a1058477fef8f0c))
* configure clippy to allow more pedantic lints during development ([7e91107](https://github.com/hyperi-io/dfe-receiver/commit/7e9110704df6b28d6ac5f9747dba8f09a216227f))
* consume hyperi-rustlib 1.16.0 dynamic linking ([4cdd75c](https://github.com/hyperi-io/dfe-receiver/commit/4cdd75cce378b079aab68f8e7f6ce4d53b131793))
* correct port conflicts and add missing protocol ports ([e649037](https://github.com/hyperi-io/dfe-receiver/commit/e649037f3f61141cfc75fb76e39baafe4939629a))
* Create stub crates for Cargo to work ([047a467](https://github.com/hyperi-io/dfe-receiver/commit/047a467b6068cd6602baa69a780180cdfcf926ea))
* deployment contract -- expose UDP 2055/4739/6343 + Helm chart flow section ([f32710b](https://github.com/hyperi-io/dfe-receiver/commit/f32710b4ee93e365f007be173c76e8a0ad3a2a23))
* **deployment:** wire DfeApp::deployment_contract trait hook + bump rustlib to >=2.7.0 ([6b883e3](https://github.com/hyperi-io/dfe-receiver/commit/6b883e3c187e030c1a054dcee57ec8f5e3f3bc13))
* **deps:** bump hyperi-rustlib to >=2.7.1 ([d7f2329](https://github.com/hyperi-io/dfe-receiver/commit/d7f23297bdbf31af1859c859dca6531ce46e45fc))
* **deps:** bump hyperi-rustlib to >=2.8.0 ([74700db](https://github.com/hyperi-io/dfe-receiver/commit/74700dbcb86c083c6e84ea213c83011cdc787da3))
* **deps:** bump hyperi-rustlib to >=2.8.3 ([cddec4f](https://github.com/hyperi-io/dfe-receiver/commit/cddec4f1ff9eca77a0c0052e2583927d887b4bf0))
* **deps:** patch 5 Dependabot advisories in transitive deps ([ca2e515](https://github.com/hyperi-io/dfe-receiver/commit/ca2e515b0fb962276aebb695978a58ee1d4035a6))
* **deps:** track rustlib 2.6.1 (cli→cli-service, worker→worker-pool) ([340e3a8](https://github.com/hyperi-io/dfe-receiver/commit/340e3a8841d7544a559fe5eabaf9a26fd8f04720))
* disable rdkafka stats spam by default (closes [#3](https://github.com/hyperi-io/dfe-receiver/issues/3)) ([3ffc0dc](https://github.com/hyperi-io/dfe-receiver/commit/3ffc0dc416fafea2d14d7acf46b19e0098ecb59c))
* emit config_changed security event on pipeline config reload ([caca38b](https://github.com/hyperi-io/dfe-receiver/commit/caca38b87927d07a1434dce83969e68dd8b02e24))
* emit template metrics + Helm split mode + e2e coverage (review [#3](https://github.com/hyperi-io/dfe-receiver/issues/3)-9) ([3fea460](https://github.com/hyperi-io/dfe-receiver/commit/3fea460d7abee39e911bbee4e8a6183ff9c6ef18)), closes [#3-9](https://github.com/hyperi-io/dfe-receiver/issues/3-9) [#4](https://github.com/hyperi-io/dfe-receiver/issues/4) [#5](https://github.com/hyperi-io/dfe-receiver/issues/5) [#7](https://github.com/hyperi-io/dfe-receiver/issues/7) [#8](https://github.com/hyperi-io/dfe-receiver/issues/8) [#9](https://github.com/hyperi-io/dfe-receiver/issues/9)
* exclude chart, scripts dirs from cargo publish package [skip ci] ([9489035](https://github.com/hyperi-io/dfe-receiver/commit/94890359fb505e338c0ff157afec75a3069ba6a6))
* exploded mode all-or-nothing emission (review [#2](https://github.com/hyperi-io/dfe-receiver/issues/2)) ([6d75820](https://github.com/hyperi-io/dfe-receiver/commit/6d758207a9decc2c9a1e12efa4a7ea91beb0e23b))
* extend PGO workload with NetFlow + sFlow traffic generators ([bd300f1](https://github.com/hyperi-io/dfe-receiver/commit/bd300f169d7116ff38ac7f8580916e0175afcddd))
* fmt and clippy fixes for Rust 1.94, update for crates.io rustlib [skip ci] ([1534632](https://github.com/hyperi-io/dfe-receiver/commit/15346320d68c3c60d591fb2e9f49e9899c2efda8))
* force CI for semantic-release — process_batch integration ([204f1e4](https://github.com/hyperi-io/dfe-receiver/commit/204f1e423afd8c58eaabaa6c669bc83b6107730b))
* inline Renovate config (preset resolution broken) ([cce128c](https://github.com/hyperi-io/dfe-receiver/commit/cce128c4958e7ddffbd1f4f6f0b5d03b7512687d))
* integrate DfeMetrics from rustlib (dual-emit dfe_* alongside receiver_*) ([fb187f0](https://github.com/hyperi-io/dfe-receiver/commit/fb187f0b971fbc0e403a1197e5923a1ee6754cfe))
* internet-facing hardening — slowloris, connection limits, rate limiting, IP filter ([8676c79](https://github.com/hyperi-io/dfe-receiver/commit/8676c7964186511db49d01c95527dadd58bf714c))
* **license:** finish BUSL migration in releaserc + ci.yml headers ([503bcb1](https://github.com/hyperi-io/dfe-receiver/commit/503bcb1d0115583f61d04b02dc0dcb7db37e3fcf)), closes [#36](https://github.com/hyperi-io/dfe-receiver/issues/36)
* **license:** relicense FSL-1.1-ALv2 -> BUSL-1.1 ([337f398](https://github.com/hyperi-io/dfe-receiver/commit/337f398847be800754f473a9d1d8e03830027bb2)), closes [#36](https://github.com/hyperi-io/dfe-receiver/issues/36)
* **license:** update .hyperi-ci.yaml licence header to BUSL-1.1 ([0b32828](https://github.com/hyperi-io/dfe-receiver/commit/0b328282d3f097d6c209f6e5ab136b3126039b12))
* migrate scaling metric to rustlib ScalingPressure engine ([8736032](https://github.com/hyperi-io/dfe-receiver/commit/87360322bff71337f330978216d67dc77160dbf6))
* migrate to hyperi-rustlib v1.20.0 transport trait split ([f0248c8](https://github.com/hyperi-io/dfe-receiver/commit/f0248c80e8665a5938f68da91e2694641321c00e))
* migrate to single versioning on main ([b970a0a](https://github.com/hyperi-io/dfe-receiver/commit/b970a0a8808105b5de416dcded45e7751a3660ca))
* minor GA readiness items ([04453d1](https://github.com/hyperi-io/dfe-receiver/commit/04453d126b1fbe9a82410400e531d1a1ce88b3b2))
* Mismatched type error ([80ffb39](https://github.com/hyperi-io/dfe-receiver/commit/80ffb39dc89feef6539741318391d70140596ac6))
* More stub crates needed ([4772649](https://github.com/hyperi-io/dfe-receiver/commit/477264997d742f7f8537a2633e6a212439c13996))
* NetFlow v9/IPFIX canonical mapping with NSEL + NAT44 discriminators ([5a6700b](https://github.com/hyperi-io/dfe-receiver/commit/5a6700bde85d979812381b736819d6475ebd7bf9))
* opt in to hyperi-ci Tier 2 PGO + BOLT on release channel ([07b5d91](https://github.com/hyperi-io/dfe-receiver/commit/07b5d91fd2b989e156c763a8e4fecad925767ee7))
* **pgo:** build pgo-driver on-demand during workload orchestration ([c26a7fd](https://github.com/hyperi-io/dfe-receiver/commit/c26a7fd4a5a16585e6bf5a8c39b93872fc523640))
* **pgo:** split bind_address from u16 ports in flow section of PGO workload config ([c6ca6f2](https://github.com/hyperi-io/dfe-receiver/commit/c6ca6f23ecc1eaf06e7c41848b62302a6513f5ce))
* prevent double MetricsManager init panic, restructure tests ([fc73caf](https://github.com/hyperi-io/dfe-receiver/commit/fc73cafc4bbbfa50ff0eb9573adc694980c0fa32)), closes [#19](https://github.com/hyperi-io/dfe-receiver/issues/19)
* re-trigger semantic-release for process_batch changes ([b832d7b](https://github.com/hyperi-io/dfe-receiver/commit/b832d7b26eac2cbf60cc39fc38eb8e7e10236300))
* **release:** force patch bump v1.15.10 ([dacc55e](https://github.com/hyperi-io/dfe-receiver/commit/dacc55e287d36ad1db7850ba8152eef470ca29c6))
* **release:** force patch bump v1.15.11 ([778b483](https://github.com/hyperi-io/dfe-receiver/commit/778b4839dd9a1d5b2b44c7c4cc94962e9ca03fe6))
* remove [patch.crates-io], bump rustlib to >=1.16.3 (published) ([86b2b7d](https://github.com/hyperi-io/dfe-receiver/commit/86b2b7d26f926803b75ef9cdccbf3708b75c145d))
* remove duplicate schema_version and oci_labels fields ([8eacd53](https://github.com/hyperi-io/dfe-receiver/commit/8eacd53e8dba86514d513a661df79c9860ba152b))
* remove MSRV pin and fix tautological test assertion ([89d09ee](https://github.com/hyperi-io/dfe-receiver/commit/89d09ee43290afd26b8b66b604e0184dc53a2606))
* remove orphan ci submodule reference — breaks checkout on CI ([b84c09e](https://github.com/hyperi-io/dfe-receiver/commit/b84c09e267eaed367c8b5a2525be6bc3a296d555))
* remove plugin system, document sidecar transport pattern ([6fd8ea4](https://github.com/hyperi-io/dfe-receiver/commit/6fd8ea464845738e1f5576fd4524e138110ebf05))
* remove tracked target symlink — breaks CI runners ([582e627](https://github.com/hyperi-io/dfe-receiver/commit/582e6273c3287f7b67fc38d083724762efb65ec8))
* remove unknown cross build strategy from config ([603a8a8](https://github.com/hyperi-io/dfe-receiver/commit/603a8a881e6f4dcd52eec5e3ec035682265e51ba))
* replace hard-coded DLQ routing with unified rustlib dlq module ([f75f252](https://github.com/hyperi-io/dfe-receiver/commit/f75f2520b2b2be17d4af943f56eb9832724bfbc8))
* replace invalid Renovate preset :pinActionsToFullSha with helpers:pinGitHubActionDigestsToSemver ([fb3befa](https://github.com/hyperi-io/dfe-receiver/commit/fb3befa7e274e59a7b2e750be1fba19028e9f21a))
* resolve all cargo clippy and fmt errors for hyperi-ci pipeline ([70c27a8](https://github.com/hyperi-io/dfe-receiver/commit/70c27a803f3c33365b5ac2999ab8dbdc427f117c))
* resolve allocator conflict when both jemalloc and mimalloc features enabled ([697b55f](https://github.com/hyperi-io/dfe-receiver/commit/697b55f7ccf5eb08252ea3fb2c577d4591003493))
* resolve clippy approx_constant and cargo fmt issues ([3bc6ae1](https://github.com/hyperi-io/dfe-receiver/commit/3bc6ae19fc96404b9c825be7e19cc4057579fceb))
* resolve clippy errors in lumberjack codec and splunk hec handler ([f38696a](https://github.com/hyperi-io/dfe-receiver/commit/f38696a684341a244c2d566916e5abe9f4355452))
* resolve gitleaks false positive on README example token ([87b05eb](https://github.com/hyperi-io/dfe-receiver/commit/87b05ebf63333b35bb097355d12011fca4ec9a35))
* resolve Rust 2024 collapsible_if and feature flag errors ([1a3a28c](https://github.com/hyperi-io/dfe-receiver/commit/1a3a28cf534c5960a70805100c0fd81c4cb4ac1f))
* retrigger CI after runner reset ([9426d63](https://github.com/hyperi-io/dfe-receiver/commit/9426d634601115c2a80a082036f3adb75a52346a))
* retrigger Tier 2 canary on hyperi-ci v1.9.4 channel resolver ([7321d1f](https://github.com/hyperi-io/dfe-receiver/commit/7321d1f5e010b73dba3c268aea1dc476ed2d0cf9))
* retry grpc_sink test sends on transient backpressure ([c53f5f5](https://github.com/hyperi-io/dfe-receiver/commit/c53f5f57bedf8e7b2b11e5c53e4e26520e5578c2))
* scaffold FlowMetrics trait surface + mock impls for tests ([4b74ed7](https://github.com/hyperi-io/dfe-receiver/commit/4b74ed7989086c683301e22fac47c90f4d476670))
* schedule periodic rate-limiter LRU eviction (review [#1](https://github.com/hyperi-io/dfe-receiver/issues/1)) ([cf44a94](https://github.com/hyperi-io/dfe-receiver/commit/cf44a94735afe9f4ee048e95232c6a3ca2327f9b))
* security hardening and dependency updates ([789a4d3](https://github.com/hyperi-io/dfe-receiver/commit/789a4d3444755a55418b58d47f26a3f4e8ca7848))
* skip empty-record envelope emission for flow template packets ([67ba33b](https://github.com/hyperi-io/dfe-receiver/commit/67ba33b6b18ebef1a702b609b08d8e7db78db171))
* stabilise grpc tls test, enable r2 publishing ([df7c8ad](https://github.com/hyperi-io/dfe-receiver/commit/df7c8ad2caf1975184f00fbd97cb407192a72833))
* suppress dead_code warnings on shared test helpers ([f501bf4](https://github.com/hyperi-io/dfe-receiver/commit/f501bf4626c07839e668ac0467a2304b690373c1))
* suppress remaining pedantic clippy lints for hyperi-ci pipeline ([6f9728c](https://github.com/hyperi-io/dfe-receiver/commit/6f9728c5befe3c9a4f8119015310f03e432f2e95))
* switch hyperi-rustlib to crates.io, add base_image to DeploymentContract [skip ci] ([51d4d13](https://github.com/hyperi-io/dfe-receiver/commit/51d4d1369c4cc44a764384fcee3bffe7594a18d7))
* **test:** include binary name in mock --help so contract test asserts pass ([39b58f3](https://github.com/hyperi-io/dfe-receiver/commit/39b58f373ca9ba9905290cb2a0d27cb8489acd30))
* **tests:** grpc_sink large-payload retry + start_server port poll ([fa16c7a](https://github.com/hyperi-io/dfe-receiver/commit/fa16c7a9a38c8e196de78a22e5fff388645ba596))
* **tests:** poll port readiness in protocol→kafka integration tests ([e8bbdf6](https://github.com/hyperi-io/dfe-receiver/commit/e8bbdf63931244a50baad5d8fe88bc2a3d35fb34))
* **test:** write mock binary fallback in contract_artefacts e2e test ([6657048](https://github.com/hyperi-io/dfe-receiver/commit/66570484f47ef2d766371d7cb56196652252c966)), closes [hi#fidelity](https://github.com/hi/issues/fidelity)
* Tier 2 canary — BOLT fix via hyperi-ci v1.10.2 ([910a1c7](https://github.com/hyperi-io/dfe-receiver/commit/910a1c7f5c4924b8f263ab9aac0da739a6c054ad))
* Tier 2 canary on hyperi-ci v1.10.0 (universal tool install) ([366eb89](https://github.com/hyperi-io/dfe-receiver/commit/366eb89134be4cd9e73b39e34e5501d4f2d5656e))
* Tier 2 canary on hyperi-ci v1.10.1 (extended workload grace) ([ee557f1](https://github.com/hyperi-io/dfe-receiver/commit/ee557f1c0a1e78317d15650d4d3382966a05c67e))
* Tier 2 canary on hyperi-ci v1.9.6 workload-arg contract ([9147202](https://github.com/hyperi-io/dfe-receiver/commit/9147202adb6d5d947327526c5c5fedce704b6618))
* Tier 2 canary retrigger on hyperi-ci v1.9.5 ([b84471c](https://github.com/hyperi-io/dfe-receiver/commit/b84471ceb8e91a5000a7d4115141ce12f52281e5))
* trigger CI release after dep upgrades and crates.io migration ([2c6fdd8](https://github.com/hyperi-io/dfe-receiver/commit/2c6fdd851fe905a61be4775c6f2d5e3b57326abd))
* trigger release for metrics migration ([02f7985](https://github.com/hyperi-io/dfe-receiver/commit/02f7985a0470eb7d025ae027a74f40e0febefd43))
* update benchmark to use sonic_rs::from_slice API ([a495f31](https://github.com/hyperi-io/dfe-receiver/commit/a495f313fd32f7467bfda158ddbf1509a475ebab))
* update ci submodule for Cargo.toml lint support ([52eb796](https://github.com/hyperi-io/dfe-receiver/commit/52eb7962a1c8c8fd1bde969898479e7b7af7455d))
* update ci submodule to latest ([769b51b](https://github.com/hyperi-io/dfe-receiver/commit/769b51bdeb322f965f6c848ab9538f793a5015d3))
* update ci submodule with aarch64 cross-compile linker fix ([6602997](https://github.com/hyperi-io/dfe-receiver/commit/66029976d09d5e879ab07249789e2d4f1d14c50e))
* update ci submodule with helm_package_chart stdout fix [skip ci] ([dcba7ab](https://github.com/hyperi-io/dfe-receiver/commit/dcba7ab64445cd48ef36ad22fb032f6b3726e686))
* update ci submodule with libcurl fix ([9855352](https://github.com/hyperi-io/dfe-receiver/commit/98553520b602f9469976743eed0840901849818b))
* update ci submodule with publish-binary source order fix ([7ef80f3](https://github.com/hyperi-io/dfe-receiver/commit/7ef80f382a6b7a08a233f6f520d7f7824c33b5f5))
* update ci submodule with test parallelism fix [skip ci] ([abfd22a](https://github.com/hyperi-io/dfe-receiver/commit/abfd22aa427be3b336fd3c898e6d4caadab91c4a))
* update DfeMetrics::register() to pass &MetricsManager for manifest ([9e051cd](https://github.com/hyperi-io/dfe-receiver/commit/9e051cdd6b31d18f715fe14d1d1ddc3be3cb51ff))
* update Dockerfile header and fix UID 1000 conflict [skip ci] ([2d721fe](https://github.com/hyperi-io/dfe-receiver/commit/2d721fe7b5ad37394944d74eea37245e77192006))
* update docs for plugin removal and CI migration ([ab75d80](https://github.com/hyperi-io/dfe-receiver/commit/ab75d803028d0951cddc97e2c3a8b06644e171a3))
* update hyperi-rustlib 1.20.0 to 1.20.1 ([6b16ecf](https://github.com/hyperi-io/dfe-receiver/commit/6b16ecfe9773e8d38316ee7643e862ef875ed586))
* update KEDA PromQL to dfe_scaling_pressure ([9eac1ae](https://github.com/hyperi-io/dfe-receiver/commit/9eac1aea2bd1eaa1baed2c007e319b0e2135b3bf))
* update rustlib to v1.8.1, fix RwLock access ([1c264c7](https://github.com/hyperi-io/dfe-receiver/commit/1c264c77212553ddec46211b69df8650b6f3f5af))
* update rustls-webpki 0.103.9 → 0.103.10 (GHSA-pwjx-qhcg-rvj4) ([a175f8e](https://github.com/hyperi-io/dfe-receiver/commit/a175f8e4f2de0c02eb01c2e7031bfc9103289d42))
* Update the version constraint ([4677e9b](https://github.com/hyperi-io/dfe-receiver/commit/4677e9bed64eb31068349e25262742b2e2411d9c))
* update to rustlib v2.x ServiceRuntime + releaserc breaking rule ([5fac7ed](https://github.com/hyperi-io/dfe-receiver/commit/5fac7ed0cefde6cabadee5761a81bb9f4574afac))
* upgrade deps to latest, edition 2024, migrate Kafka sinks to rustlib [skip ci] ([8389f40](https://github.com/hyperi-io/dfe-receiver/commit/8389f40e6baf96c2311d4710c73617788c1432f9))
* use GITHUB_TOKEN for GHCR container publish [skip ci] ([303acdc](https://github.com/hyperi-io/dfe-receiver/commit/303acdc443a77034e27acf2c7ba4c4a2a4cdd56f))
* use MemoryGuardConfig::from_env for standard env var overrides ([554036b](https://github.com/hyperi-io/dfe-receiver/commit/554036b2653bfcf4fa351c5ce1fa7586132cb592))
* Use new version of plugin loader and no need for deps dir ([61f4bcf](https://github.com/hyperi-io/dfe-receiver/commit/61f4bcfe1e817563debbd8aebf0e2c6440b67681))
* use non-approx-constant float in test to satisfy clippy ([4dc4297](https://github.com/hyperi-io/dfe-receiver/commit/4dc4297ac634e079f3570058a56ecd61888749ff))
* use ServiceRuntime metrics manager to avoid double recorder panic ([bb32ee4](https://github.com/hyperi-io/dfe-receiver/commit/bb32ee4e9d51b628cfbc44b42d9641770096f67b))
* use standard runner for release workflow instead of buildjet ([9bdd883](https://github.com/hyperi-io/dfe-receiver/commit/9bdd883ec883eee4bb66f6bfe0b799089148baf4))
* use uid 10001 for appuser to avoid collision with ubuntu user in base image ([cce2aa2](https://github.com/hyperi-io/dfe-receiver/commit/cce2aa25fcdae611bfa41b04a7078e56cffb12fb))
* Using symlinks for dependency repos ([07c62dd](https://github.com/hyperi-io/dfe-receiver/commit/07c62ddccbbf868ecdaf3045d4ff570b9f2bdde4))
* vendor google/protobuf/timestamp.proto for CI protoc compatibility ([6e6f5f0](https://github.com/hyperi-io/dfe-receiver/commit/6e6f5f0959406ac71066e0dbbad0c009c232f8ad))
* wire FlowHandler into server orchestration + flat-env + config.example ([c21bb5f](https://github.com/hyperi-io/dfe-receiver/commit/c21bb5f13b4c39ce2699720a0ed72e43dae2ae8a))
* wire log spam helpers into identified hot spots ([fc1b9a5](https://github.com/hyperi-io/dfe-receiver/commit/fc1b9a50c62b271a56f070adaf9389f440389990))
* wire rustlib cli/deployment module and generate artefacts ([c37d3b0](https://github.com/hyperi-io/dfe-receiver/commit/c37d3b08c43cfc6350fa81e9bbf28d09f4399fa1))
* wire security event logging into auth, TLS, and config reload ([47ec9f7](https://github.com/hyperi-io/dfe-receiver/commit/47ec9f769f417dd7ed6a4033d795c05168f94565))
* wire up KEDA scaling metric with gated composite logic ([d6e7333](https://github.com/hyperi-io/dfe-receiver/commit/d6e73339a22fc6a1b20d00705c3a4a2b3530424a))


### Features

* add dynamic plugin system with C ABI loader ([73ec348](https://github.com/hyperi-io/dfe-receiver/commit/73ec348daf634bf6c31a024807955cc2a9b1841b))
* add gRPC loader transport and file debug sink ([69b3110](https://github.com/hyperi-io/dfe-receiver/commit/69b3110158dc935a2814bdea8780af000672a98d))
* add grpc vector protocol, tls hot-reload, bearer auth tests and rebrand fixes ([775c492](https://github.com/hyperi-io/dfe-receiver/commit/775c492e7b7ef8e9972d284d7cc0fb890be0a018))
* add Lumberjack v2 (Beats) protocol handler with Filebeat integration tests ([adbd33f](https://github.com/hyperi-io/dfe-receiver/commit/adbd33faa6d75821a2ec70aebe9e5655d8124cda))
* add opt-in disk spillover via rustlib TieredSink ([dd3a674](https://github.com/hyperi-io/dfe-receiver/commit/dd3a674c1a96bf5231974ee7f5da0440b2167128))
* add optional Prometheus scaling trigger to KEDA ScaledObject ([3696316](https://github.com/hyperi-io/dfe-receiver/commit/36963162c26085a6fa1d335c42ce65fe9a0cdfa2))
* add OTLP protocol support with dual-mode conversion ([8e3eac2](https://github.com/hyperi-io/dfe-receiver/commit/8e3eac26e023de309e848faaff103912a1e9f30e))
* add PGO workload driver + performance docs ([2c580e9](https://github.com/hyperi-io/dfe-receiver/commit/2c580e95a60ebfb1e99f6764fce0a5ff9153ec23))
* add prometheus remote write v1 receiver ([bacca52](https://github.com/hyperi-io/dfe-receiver/commit/bacca524d80c48a360f014669794324356d371bb))
* add RustlibSinkAdapter for bridging sink traits ([746555f](https://github.com/hyperi-io/dfe-receiver/commit/746555f1aba0badd9292c809276d15b7a13db3dc))
* add Splunk HEC protocol handler with integration tests ([d56d077](https://github.com/hyperi-io/dfe-receiver/commit/d56d0772f8c51d4b8a4d9f21c0fa76b72529ed3f))
* add syslog protocol handler (UDP + TCP + TLS) ([82c49a1](https://github.com/hyperi-io/dfe-receiver/commit/82c49a13dbdb6b7794c9ab6b88a539c06c110c2b))
* **auth:** add bearer token authentication with secret manager support ([f1692fb](https://github.com/hyperi-io/dfe-receiver/commit/f1692fbc67a2a4cf9b36fb01ebe61906e944d45a))
* configure rust feature sets for CI testing ([7252a70](https://github.com/hyperi-io/dfe-receiver/commit/7252a70e3337487f2311036ae4dd6792280d8dfb))
* **deps:** switch hs-rustlib from git to JFrog Cargo registry ([b268ff3](https://github.com/hyperi-io/dfe-receiver/commit/b268ff3387a16363df84d7e00c50b2e4777c4f28))
* enable container and Helm publishing with multi-arch Dockerfile ([226f90c](https://github.com/hyperi-io/dfe-receiver/commit/226f90cba3a763e2fe5ca26f491b10a30d15a88a))
* initial dfe-receiver implementation ([14cc2c0](https://github.com/hyperi-io/dfe-receiver/commit/14cc2c05e0ccefb4af55bc2b8805a24743a9e2f1)), closes [Hi#performance](https://github.com/Hi/issues/performance)
* **security:** add HTTP security hardening and Rust CI ([f05b8f4](https://github.com/hyperi-io/dfe-receiver/commit/f05b8f4a45904ff581979fc1e619d2a15b9f6293))
* SharedConfig, env overrides, config reload, serde_yaml_ng migration ([60f838c](https://github.com/hyperi-io/dfe-receiver/commit/60f838cf012f2ceea94289e55f34a270d7d3e96d))
* source-rule routing, timestamp enrichment, config refresh ([c9aefd6](https://github.com/hyperi-io/dfe-receiver/commit/c9aefd63117802d3310e5123198545f7e9f3fc01))
* TLS from secrets + remove disk spillover ([c7671c0](https://github.com/hyperi-io/dfe-receiver/commit/c7671c03ae8e8bb38a5d3ecd254a87781593ab09))
* wire SharedConfig hot-reload to auth state ([fa85a72](https://github.com/hyperi-io/dfe-receiver/commit/fa85a72b0d3ccea8d416a86877e1eeea6771189a))


### Performance Improvements

* expand benchmark suite with router and metrics render groups ([87ba7e7](https://github.com/hyperi-io/dfe-receiver/commit/87ba7e73c817e9146655efc0a637eeb4852f288a))

## [1.15.10](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.9...v1.15.10) (2026-05-06)


### Bug Fixes

* **cli:** align with dfe-loader StandardCommand pattern ([0b06511](https://github.com/hyperi-io/dfe-receiver/commit/0b06511c6e89c5b9b80d425eb6bf339e0d304ee5))
* **release:** force patch bump v1.15.10 ([0979e8a](https://github.com/hyperi-io/dfe-receiver/commit/0979e8aabaf6f3a47e2840f8bc2d3c3e6b343e25))

## [1.15.9](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.8...v1.15.9) (2026-05-02)


### Bug Fixes

* **deployment:** wire DfeApp::deployment_contract trait hook + bump rustlib to >=2.7.0 ([70aa9c3](https://github.com/hyperi-io/dfe-receiver/commit/70aa9c3435b9b27b7f117fb3bbf5d46c40e915a3))
* **deps:** track rustlib 2.6.1 (cli→cli-service, worker→worker-pool) ([7160fbc](https://github.com/hyperi-io/dfe-receiver/commit/7160fbc3780b4f4bc6f240cb31bbb950873b1d33))

## [1.15.8](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.7...v1.15.8) (2026-04-22)


### Bug Fixes

* canary release through BOLT + R2 on ARC runner v1.12.1 ([06858ac](https://github.com/hyperi-io/dfe-receiver/commit/06858acf84ea1254e658e49c6829cb986f9931cd))
* **tests:** grpc_sink large-payload retry + start_server port poll ([030ce51](https://github.com/hyperi-io/dfe-receiver/commit/030ce5146141aae825a23a09b28b986562d0a1f1))
* **tests:** poll port readiness in protocol→kafka integration tests ([f80d851](https://github.com/hyperi-io/dfe-receiver/commit/f80d8519626b9f88593f1f5c799793fa0929d780))
* Tier 2 canary — BOLT fix via hyperi-ci v1.10.2 ([3bafba7](https://github.com/hyperi-io/dfe-receiver/commit/3bafba72bdf40a5ed544d9ddd82ec9a0ef43e8a1))

## [1.15.7](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.6...v1.15.7) (2026-04-19)


### Bug Fixes

* retry grpc_sink test sends on transient backpressure ([1e44441](https://github.com/hyperi-io/dfe-receiver/commit/1e4444149356e098deaea0dc7766c34095daf071))

## [1.15.6](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.5...v1.15.6) (2026-04-19)


### Bug Fixes

* Tier 2 canary on hyperi-ci v1.10.1 (extended workload grace) ([8ecd308](https://github.com/hyperi-io/dfe-receiver/commit/8ecd30831873a7f00917ec7eb181e58c07b7ca1c))

## [1.15.5](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.4...v1.15.5) (2026-04-19)


### Bug Fixes

* Tier 2 canary on hyperi-ci v1.10.0 (universal tool install) ([37b60cc](https://github.com/hyperi-io/dfe-receiver/commit/37b60cc89ed5f99bb69e28487a41d0cafb51606e))

## [1.15.4](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.3...v1.15.4) (2026-04-19)


### Bug Fixes

* **pgo:** build pgo-driver on-demand during workload orchestration ([f9108d2](https://github.com/hyperi-io/dfe-receiver/commit/f9108d25a9d79ffa6f612196debe113825e2c67f))

## [1.15.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.2...v1.15.3) (2026-04-18)


### Bug Fixes

* Tier 2 canary on hyperi-ci v1.9.6 workload-arg contract ([a3bd00b](https://github.com/hyperi-io/dfe-receiver/commit/a3bd00bf416e9fca75af6c1506f3a15996677519))

## [1.15.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.1...v1.15.2) (2026-04-18)


### Bug Fixes

* Tier 2 canary retrigger on hyperi-ci v1.9.5 ([b25762f](https://github.com/hyperi-io/dfe-receiver/commit/b25762fa4e7ceec8ca5ada2360703106e0ccf3af))

## [1.15.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.15.0...v1.15.1) (2026-04-18)


### Bug Fixes

* retrigger Tier 2 canary on hyperi-ci v1.9.4 channel resolver ([9e36479](https://github.com/hyperi-io/dfe-receiver/commit/9e36479dd56b34992e7291007aa304ba45cfddf3))

# [1.15.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.10...v1.15.0) (2026-04-18)


### Bug Fixes

* **ci:** unpin hyperi-ci workflow from v1.5.0 digest to [@main](https://github.com/main) ([068a92a](https://github.com/hyperi-io/dfe-receiver/commit/068a92af900fd2f0525ee2170d308c911dbb1f9e)), closes [#27](https://github.com/hyperi-io/dfe-receiver/issues/27)
* clippy lints introduced in Rust 1.95 ([74515db](https://github.com/hyperi-io/dfe-receiver/commit/74515dbf107c873801d648c6624404681e70b772))
* opt in to hyperi-ci Tier 2 PGO + BOLT on release channel ([89b5941](https://github.com/hyperi-io/dfe-receiver/commit/89b5941cd896cbf561cacf5a145e0b71035d0803))


### Features

* add PGO workload driver + performance docs ([a31d9b2](https://github.com/hyperi-io/dfe-receiver/commit/a31d9b2aed8bc954318e88041b1de37ee77c8773))

## [1.14.10](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.9...v1.14.10) (2026-04-16)


### Bug Fixes

* bump hyperi-rustlib to >=2.5.4, handle FilteredDlq variant ([e11f834](https://github.com/hyperi-io/dfe-receiver/commit/e11f834d2d7b7ac6bcddc0be3a426aee78270cda))
* security hardening and dependency updates ([763ab97](https://github.com/hyperi-io/dfe-receiver/commit/763ab9706e4a3b84e7a3528475dc4367bcb55c9d))

## [1.14.9](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.8...v1.14.9) (2026-04-03)


### Bug Fixes

* add gitignore entry to trigger CI for semantic-release ([6cb0b39](https://github.com/hyperi-io/dfe-receiver/commit/6cb0b39eb40e49b82723e25d156e99dd2f85ba38))
* add process_batch() for multi-message handler batching ([0ee57df](https://github.com/hyperi-io/dfe-receiver/commit/0ee57df098f04f1751eb62490025fa81d636abe6))
* force CI for semantic-release — process_batch integration ([333d515](https://github.com/hyperi-io/dfe-receiver/commit/333d515c696f95c825c0ad0dc13a34276cf5c244))
* re-trigger semantic-release for process_batch changes ([08c0806](https://github.com/hyperi-io/dfe-receiver/commit/08c0806f38ad85e1cc445f49a1bc6fc8c68fdc9d))

## [1.14.8](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.7...v1.14.8) (2026-04-02)


### Bug Fixes

* remove duplicate schema_version and oci_labels fields ([10b5541](https://github.com/hyperi-io/dfe-receiver/commit/10b55410099e1fd3b601ac84edcb198766fa297c))
* remove orphan ci submodule reference — breaks checkout on CI ([3dddaf3](https://github.com/hyperi-io/dfe-receiver/commit/3dddaf3fa0f13d412d4c0bfa32fee1f676d49f78))
* remove tracked target symlink — breaks CI runners ([bc46a99](https://github.com/hyperi-io/dfe-receiver/commit/bc46a99fadd62481b6e48f2dbe3ad0d60899ab82))
* retrigger CI after runner reset ([3fb275d](https://github.com/hyperi-io/dfe-receiver/commit/3fb275ddcf0cdbf04ab01079b020eaaca476d476))

## [1.14.7](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.6...v1.14.7) (2026-04-02)


### Bug Fixes

* add debug and trace logging for request handling, routing, and sinks ([9dc8d2a](https://github.com/hyperi-io/dfe-receiver/commit/9dc8d2a06cfcb36b1fa5ff41ea7cadab3c7e3c14))
* add receiver batching design spec for Phase 2 ([5983766](https://github.com/hyperi-io/dfe-receiver/commit/598376647bdb120a53627c5fad71777fef863297))
* add worker feature for future parallel batch validation ([0e5c607](https://github.com/hyperi-io/dfe-receiver/commit/0e5c6076b7261a715ff411dd8d680c7fcca09d27))
* bump hyperi-rustlib to >=2.4.3 and add DeploymentContract fields ([9f84f29](https://github.com/hyperi-io/dfe-receiver/commit/9f84f29754ed20a99d9bf0391050e97c7a415773))
* Mismatched type error ([1d1ad8e](https://github.com/hyperi-io/dfe-receiver/commit/1d1ad8e6d2a1701b072b552582d09929d27ecefa))
* update DfeMetrics::register() to pass &MetricsManager for manifest ([b1def36](https://github.com/hyperi-io/dfe-receiver/commit/b1def36341915b098374847d002fd5198c8bde40))
* update to rustlib v2.x ServiceRuntime + releaserc breaking rule ([6db440c](https://github.com/hyperi-io/dfe-receiver/commit/6db440cf73c3415c9ed8c2d9346aacedcf57c4ef))
* use ServiceRuntime metrics manager to avoid double recorder panic ([b50755d](https://github.com/hyperi-io/dfe-receiver/commit/b50755d3ef7a26d20d174000356e995b6036d70e))

## [1.14.6](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.5...v1.14.6) (2026-03-29)


### Bug Fixes

* add request duration histogram, active connections gauge, hot path optimisations ([04eae99](https://github.com/hyperi-io/dfe-receiver/commit/04eae9993b9280900aeb50fb195ad3a8181e0ba6))

## [1.14.5](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.4...v1.14.5) (2026-03-27)


### Bug Fixes

* drop stray submodule pin

# [1.14.0-dev.8](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.7...v1.14.0-dev.8) (2026-03-25)


### Bug Fixes

* add version check on startup, document crates.io-only rustlib rule ([7021222](https://github.com/hyperi-io/dfe-receiver/commit/70212224338907a7f3701bb8cc5f92a9ad54783f))

# [1.14.0-dev.7](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.6...v1.14.0-dev.7) (2026-03-24)


### Bug Fixes

* clippy field_reassign_with_default and expect_used in tests ([06bfd0b](https://github.com/hyperi-io/dfe-receiver/commit/06bfd0b76b8b800fb9d34223689c46c9aec59d39))
* prevent double MetricsManager init panic, restructure tests ([e9b02f4](https://github.com/hyperi-io/dfe-receiver/commit/e9b02f4fc8e70e2f776c3067584bbbd9f8dbe6de)), closes [#19](https://github.com/hyperi-io/dfe-receiver/issues/19)
* suppress dead_code warnings on shared test helpers ([88fdde0](https://github.com/hyperi-io/dfe-receiver/commit/88fdde059c67eb0890a411487a1ae90e0e0a6fa4))
* update rustls-webpki 0.103.9 → 0.103.10 (GHSA-pwjx-qhcg-rvj4) ([3e92bc6](https://github.com/hyperi-io/dfe-receiver/commit/3e92bc6519d43451ec0f9149616518dad4f7ff46))

# [1.14.0-dev.6](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.5...v1.14.0-dev.6) (2026-03-23)


### Bug Fixes

* replace invalid Renovate preset :pinActionsToFullSha with helpers:pinGitHubActionDigestsToSemver ([92b00bc](https://github.com/hyperi-io/dfe-receiver/commit/92b00bc4665d83e7e7af422ce2935afc32e6b198))

# [1.14.0-dev.5](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.4...v1.14.0-dev.5) (2026-03-22)


### Bug Fixes

* inline Renovate config (preset resolution broken) ([a94c02c](https://github.com/hyperi-io/dfe-receiver/commit/a94c02cb1990fad73ab3121964dd32f8cc165bcb))

# [1.14.0-dev.4](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.3...v1.14.0-dev.4) (2026-03-21)


### Bug Fixes

* align VERSION file with latest release tag ([2f831f7](https://github.com/hyperi-io/dfe-receiver/commit/2f831f7335d2f310a60b67776670cf2561563c98))
* trigger release for metrics migration ([fabe429](https://github.com/hyperi-io/dfe-receiver/commit/fabe429117b9381f509c68487505890725959d85))

# [1.14.0-dev.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.2...v1.14.0-dev.3) (2026-03-19)


### Bug Fixes

* use MemoryGuardConfig::from_env for standard env var overrides ([4a0b302](https://github.com/hyperi-io/dfe-receiver/commit/4a0b30281aca56df7e0bb626f92157d9c07c6d61))

# [1.14.0-dev.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.14.0-dev.1...v1.14.0-dev.2) (2026-03-19)


### Bug Fixes

* clippy explicit_iter_loop in slowloris test ([c592019](https://github.com/hyperi-io/dfe-receiver/commit/c59201926160368fb8e3e1e46a4879320631922f))
* minor GA readiness items ([44840ec](https://github.com/hyperi-io/dfe-receiver/commit/44840ec5d62c10e682a016940a97af9d6c6bd602))

# [1.14.0-dev.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.13.2-dev.3...v1.14.0-dev.1) (2026-03-19)


### Bug Fixes

* code review remediations ([94ca17c](https://github.com/hyperi-io/dfe-receiver/commit/94ca17c9cb2b086447398d8d1c1c3f1f4091a4ec))
* emit config_changed security event on pipeline config reload ([7133437](https://github.com/hyperi-io/dfe-receiver/commit/7133437d811b82e90f769556bab920a71545a8a4))
* integrate DfeMetrics from rustlib (dual-emit dfe_* alongside receiver_*) ([561e170](https://github.com/hyperi-io/dfe-receiver/commit/561e170902ef46257b9c5cc5dc75d20bc1771c3d))
* internet-facing hardening — slowloris, connection limits, rate limiting, IP filter ([ef7e8df](https://github.com/hyperi-io/dfe-receiver/commit/ef7e8df58b1738da39d0d782ba3159e6e59c51ed))
* remove [patch.crates-io], bump rustlib to >=1.16.3 (published) ([a5992eb](https://github.com/hyperi-io/dfe-receiver/commit/a5992eb6bdb263d1edabe0e964ca7bc3e8ef96ca))
* update KEDA PromQL to dfe_scaling_pressure ([631fd25](https://github.com/hyperi-io/dfe-receiver/commit/631fd2554f3974db2373a4d5ef6eb47cfcec9e3c))
* wire log spam helpers into identified hot spots ([fbea6f4](https://github.com/hyperi-io/dfe-receiver/commit/fbea6f42273c247e2e20eaf215e8af18ae30d2cf))
* wire security event logging into auth, TLS, and config reload ([2526c04](https://github.com/hyperi-io/dfe-receiver/commit/2526c04058f061b80a7adb7f8cc691444859ab72))


### Features

* add opt-in disk spillover via rustlib TieredSink ([5d798f6](https://github.com/hyperi-io/dfe-receiver/commit/5d798f620d82db85656950453bd3bc9570452e5a))
* add optional Prometheus scaling trigger to KEDA ScaledObject ([d3df594](https://github.com/hyperi-io/dfe-receiver/commit/d3df59449b41a5e4b3d58c2bc49aad12c76595fe))
* add RustlibSinkAdapter for bridging sink traits ([c71cb2f](https://github.com/hyperi-io/dfe-receiver/commit/c71cb2f3e183ecc7b6f79555cf9af1983ecabfad))
* wire SharedConfig hot-reload to auth state ([9f57c6e](https://github.com/hyperi-io/dfe-receiver/commit/9f57c6efdd261c61a39e99dbb8d525697e05cb2f))


### Performance Improvements

* expand benchmark suite with router and metrics render groups ([18c1705](https://github.com/hyperi-io/dfe-receiver/commit/18c1705ffe2ff1960721912d5d1eb0904b98478a))

## [1.13.2-dev.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.13.2-dev.2...v1.13.2-dev.3) (2026-03-16)


### Bug Fixes

* disable rdkafka stats spam by default (closes [#3](https://github.com/hyperi-io/dfe-receiver/issues/3)) ([3654677](https://github.com/hyperi-io/dfe-receiver/commit/3654677f9fff782e6d19d3de90d820bbdb98c4e8))

## [1.13.2-dev.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.13.2-dev.1...v1.13.2-dev.2) (2026-03-16)


### Bug Fixes

* correct port conflicts and add missing protocol ports ([7596bf0](https://github.com/hyperi-io/dfe-receiver/commit/7596bf0400f4161c7a4caeac0650742f874960dd))
* remove plugin system, document sidecar transport pattern ([4a453fb](https://github.com/hyperi-io/dfe-receiver/commit/4a453fba0d40eccc09a91998913dabe5ad4ed8e3))
* stabilise grpc tls test, enable r2 publishing ([ddbca53](https://github.com/hyperi-io/dfe-receiver/commit/ddbca53b6265dba53fc95dd3029e29c3c803946e))
* update docs for plugin removal and CI migration ([0173908](https://github.com/hyperi-io/dfe-receiver/commit/01739082ac31bfdbecd066cd4169f667109951d8))

## [1.13.2-dev.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.13.1...v1.13.2-dev.1) (2026-03-12)


### Bug Fixes

* add build.type app, remove legacy publish workflow ([30e03df](https://github.com/hyperi-io/dfe-receiver/commit/30e03df5b16d0e367c5d774bc7deb8c54e8a64b8))
* consume hyperi-rustlib 1.16.0 dynamic linking ([6bb8ebd](https://github.com/hyperi-io/dfe-receiver/commit/6bb8ebda08308465687a8265601bd8a432c3e88d))
* update Dockerfile header and fix UID 1000 conflict [skip ci] ([434ce5c](https://github.com/hyperi-io/dfe-receiver/commit/434ce5ce546fdbbe9d34946b877557e7c3ba6250))

## [1.13.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.13.0...v1.13.1) (2026-03-10)


### Bug Fixes

* add base_image field to DeploymentContract ([058201a](https://github.com/hyperi-io/dfe-receiver/commit/058201a33027482b4004da35e1f07a4da88b2b13))
* add Fluent Forward, GELF handlers and integration tests [skip ci] ([ab85ad2](https://github.com/hyperi-io/dfe-receiver/commit/ab85ad296dc91a6de4dc7e659f1ce37b612d1160))
* change default_source from "dfe" to "default" [skip ci] ([e3894cc](https://github.com/hyperi-io/dfe-receiver/commit/e3894cca7b8898adfd4fbdf128da241a1d57ff93))
* fmt and clippy fixes for Rust 1.94, update STATE.md for crates.io rustlib [skip ci] ([fc8326d](https://github.com/hyperi-io/dfe-receiver/commit/fc8326d040f61854acdf70631da45e968ab78fff))
* remove unknown cross build strategy from config ([294cff1](https://github.com/hyperi-io/dfe-receiver/commit/294cff1a1c3ce0579565d123578c22d168b98997))
* resolve all cargo clippy and fmt errors for hyperi-ci pipeline ([ce1aa40](https://github.com/hyperi-io/dfe-receiver/commit/ce1aa408b890d4161f6fff91d4d6837288970bcb))
* resolve Rust 2024 collapsible_if and feature flag errors ([89a762d](https://github.com/hyperi-io/dfe-receiver/commit/89a762d48c0121817d357dadaa4dbd71ef9580cd))
* suppress remaining pedantic clippy lints for hyperi-ci pipeline ([7ef2ce1](https://github.com/hyperi-io/dfe-receiver/commit/7ef2ce119cba99016391bfedc935ba69d239ff5f))
* switch hyperi-rustlib to crates.io, add base_image to DeploymentContract [skip ci] ([8b05762](https://github.com/hyperi-io/dfe-receiver/commit/8b05762f0e04ed3a9bb373abbfd347ece91acaa0))
* trigger CI release after dep upgrades and crates.io migration ([3cfdf97](https://github.com/hyperi-io/dfe-receiver/commit/3cfdf97459d1b501c0b86bad1ceabb345463c56a))
* upgrade deps to latest, edition 2024, migrate Kafka sinks to rustlib [skip ci] ([9d88ffc](https://github.com/hyperi-io/dfe-receiver/commit/9d88ffcb4281ef82efdfaf7412e89309ca584cb0))
* vendor google/protobuf/timestamp.proto for CI protoc compatibility ([cf08fca](https://github.com/hyperi-io/dfe-receiver/commit/cf08fca0023630ae4c5394b40a9a0c8c2ba6b2e8))

# [1.13.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.12.1...v1.13.0) (2026-03-04)


### Bug Fixes

* exclude chart, scripts dirs from cargo publish package [skip ci] ([686b57b](https://github.com/hyperi-io/dfe-receiver/commit/686b57b219b4df5a84359f9d322b2854911e0c7f))


### Features

* add gRPC loader transport and file debug sink ([5279839](https://github.com/hyperi-io/dfe-receiver/commit/5279839f4bffb7ef023e31153a662db51654bd13))

## [1.12.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.12.0...v1.12.1) (2026-03-04)


### Bug Fixes

* update ci submodule with test parallelism fix [skip ci] ([c9a785d](https://github.com/hyperi-io/dfe-receiver/commit/c9a785dee526715ef9958b0889ae9eaba987062c))
* use uid 10001 for appuser to avoid collision with ubuntu user in base image ([83d8040](https://github.com/hyperi-io/dfe-receiver/commit/83d8040af8e88fab732cd6ccde8e3a4e9b4b69b2))

# [1.12.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.11.0...v1.12.0) (2026-03-04)


### Features

* enable container and Helm publishing with multi-arch Dockerfile ([5456936](https://github.com/hyperi-io/dfe-receiver/commit/54569364a7ab793d4db832f38ea2a4db2b141156))

# [1.11.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.10.3...v1.11.0) (2026-03-03)


### Bug Fixes

* add otel/hyperdx output modes to prometheus remote write ([72fb5de](https://github.com/hyperi-io/dfe-receiver/commit/72fb5de5352ce038941fc8db0ea7cdcaf1e4beb1))
* wire rustlib cli/deployment module and generate artefacts ([1108f47](https://github.com/hyperi-io/dfe-receiver/commit/1108f4717dbfb79df96a354ff36052a4131958bf))


### Features

* add prometheus remote write v1 receiver ([645844f](https://github.com/hyperi-io/dfe-receiver/commit/645844f657e18b396935829d95504dcc74163bf4))
* add syslog protocol handler (UDP + TCP + TLS) ([b6f1651](https://github.com/hyperi-io/dfe-receiver/commit/b6f165113b8f679b6188d49a8c72c694550477f9))

## [1.10.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.10.2...v1.10.3) (2026-03-03)


### Bug Fixes

* update ci submodule with publish-binary source order fix ([57d23ae](https://github.com/hyperi-io/dfe-receiver/commit/57d23ae4c1ae6f0dda6c37fd86dc7994fbd7e007))

## [1.10.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.10.1...v1.10.2) (2026-03-03)


### Bug Fixes

* update ci submodule with aarch64 cross-compile linker fix ([c34018b](https://github.com/hyperi-io/dfe-receiver/commit/c34018b32e7ef4c958060f38da660b673eb0d2c5))

## [1.10.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.10.0...v1.10.1) (2026-03-03)


### Bug Fixes

* resolve clippy errors in lumberjack codec and splunk hec handler ([cdf1ca9](https://github.com/hyperi-io/dfe-receiver/commit/cdf1ca94b99b4ef814a6bcdaff443755cda9ba5e))

# [1.10.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.9.4...v1.10.0) (2026-03-03)


### Features

* add Lumberjack v2 (Beats) protocol handler with Filebeat integration tests ([7bdc9fb](https://github.com/hyperi-io/dfe-receiver/commit/7bdc9fb3604888c30a0ab9f3b122834d5347ccfe))
* add Splunk HEC protocol handler with integration tests ([a729f81](https://github.com/hyperi-io/dfe-receiver/commit/a729f81bd1dfaf304c4f379ca2edcd67223a856b))

## [1.9.4](https://github.com/hyperi-io/dfe-receiver/compare/v1.9.3...v1.9.4) (2026-03-02)


### Bug Fixes

* replace hard-coded DLQ routing with unified rustlib dlq module ([13c46a2](https://github.com/hyperi-io/dfe-receiver/commit/13c46a218855ba0f9c8070847ea99f1fff7e921e))

## [1.9.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.9.2...v1.9.3) (2026-03-02)


### Bug Fixes

* auto-download vector binary for integration tests ([8556d8f](https://github.com/hyperi-io/dfe-receiver/commit/8556d8fe0381360e646b84385da4a0593741d3df))
* migrate scaling metric to rustlib ScalingPressure engine ([786fa7c](https://github.com/hyperi-io/dfe-receiver/commit/786fa7c1ec70f5def75aafab2b338fe85f05ad11))
* wire up KEDA scaling metric with gated composite logic ([2e12d59](https://github.com/hyperi-io/dfe-receiver/commit/2e12d59019cbbe9cac7c6ec57d6a3d93d0f4e295))

## [1.9.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.9.1...v1.9.2) (2026-03-02)


### Bug Fixes

* cargo fmt formatting ([8d0c8ff](https://github.com/hyperi-io/dfe-receiver/commit/8d0c8ffb86ed2cab4a2a1ebfc300a8dbb195339e))

## [1.9.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.9.0...v1.9.1) (2026-03-02)


### Bug Fixes

* update rustlib to v1.8.1, update ci/ai submodules, fix RwLock access ([a338d25](https://github.com/hyperi-io/dfe-receiver/commit/a338d2561a8679de31923afc84e82bfba28bec90))

# [1.9.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.7...v1.9.0) (2026-02-25)


### Features

* SharedConfig, env overrides, config reload, serde_yaml_ng migration ([a9fbd8f](https://github.com/hyperi-io/dfe-receiver/commit/a9fbd8f74a040481140439d0fefc6f0d8615e65d))
* source-rule routing, timestamp enrichment, config refresh ([0fe325a](https://github.com/hyperi-io/dfe-receiver/commit/0fe325ab215570e5c5b63dacfe1611df01f9889d))

## [1.8.7](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.6...v1.8.7) (2026-02-25)


### Bug Fixes

* Use new version of plugin loader and no need for deps dir ([73ab50c](https://github.com/hyperi-io/dfe-receiver/commit/73ab50caed325e66198c0966ea66df00bbac80c4))

## [1.8.6](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.5...v1.8.6) (2026-02-24)


### Bug Fixes

* Update the version constraint ([5c456c7](https://github.com/hyperi-io/dfe-receiver/commit/5c456c79e86f326aea1b0446e6c5f00f5d421f6c))

## [1.8.5](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.4...v1.8.5) (2026-02-24)


### Bug Fixes

* Using symlinks for dependency repos ([9733c12](https://github.com/hyperi-io/dfe-receiver/commit/9733c12eb73472c5c332acbabaf7531fb118920e))

## [1.8.4](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.3...v1.8.4) (2026-02-24)


### Bug Fixes

* Checkout the proper repos instead of stubs ([f22608c](https://github.com/hyperi-io/dfe-receiver/commit/f22608c39abaa09e35903c84e73e90d096627186))

## [1.8.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.2...v1.8.3) (2026-02-24)


### Bug Fixes

* More stub crates needed ([01f345e](https://github.com/hyperi-io/dfe-receiver/commit/01f345e516c09bd5f21508c9405f37af1bc14013))

## [1.8.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.1...v1.8.2) (2026-02-24)


### Bug Fixes

* Create stub crates for Cargo to work ([213baff](https://github.com/hyperi-io/dfe-receiver/commit/213baffedbbb1b1dbd153541eda55cd12ca6e495))

## [1.8.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.8.0...v1.8.1) (2026-02-24)


### Bug Fixes

* Allow explicit config file specification for config ([2c68d5c](https://github.com/hyperi-io/dfe-receiver/commit/2c68d5ca3fc94c1fa61064b13e1f6af8b214d249))

# [1.8.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.7.0...v1.8.0) (2026-02-20)


### Features

* add dynamic plugin system with C ABI loader ([521849c](https://github.com/hyperi-io/dfe-receiver/commit/521849cdce12346712bf756f31772cbad9cbfd37))

# [1.7.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.6.3...v1.7.0) (2026-02-19)


### Features

* add OTLP protocol support with dual-mode conversion ([38d98cb](https://github.com/hyperi-io/dfe-receiver/commit/38d98cb90e66fdc11af4f363f905651fda9a3eb0))

## [1.6.3](https://github.com/hyperi-io/dfe-receiver/compare/v1.6.2...v1.6.3) (2026-02-17)


### Bug Fixes

* use standard runner for release workflow instead of buildjet ([ccdc924](https://github.com/hyperi-io/dfe-receiver/commit/ccdc9248d6c72cd46e51d04b854679127e96e311))

## [1.6.2](https://github.com/hyperi-io/dfe-receiver/compare/v1.6.1...v1.6.2) (2026-02-17)


### Bug Fixes

* resolve clippy approx_constant and cargo fmt issues ([03a6887](https://github.com/hyperi-io/dfe-receiver/commit/03a688778a70a5a548aba9512b1138eebec0ac5e))

## [1.6.1](https://github.com/hyperi-io/dfe-receiver/compare/v1.6.0...v1.6.1) (2026-02-17)


### Bug Fixes

* use non-approx-constant float in test to satisfy clippy ([d22cfcc](https://github.com/hyperi-io/dfe-receiver/commit/d22cfccca77cb2b6b3fd066683da31f5f73f925b))

# [1.6.0](https://github.com/hyperi-io/dfe-receiver/compare/v1.5.0...v1.6.0) (2026-02-17)


### Features

* add grpc vector protocol, tls hot-reload, bearer auth tests and rebrand fixes ([c668797](https://github.com/hyperi-io/dfe-receiver/commit/c66879702ff23bc65bd3df19d8c3602b4af774bf))

# [1.5.0](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.11...v1.5.0) (2026-02-03)


### Features

* configure rust feature sets for CI testing ([953248e](https://github.com/hypersec-io/dfe-receiver/commit/953248eaa5680c698fc1d307f027de2073be9840))

## [1.4.11](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.10...v1.4.11) (2026-02-03)


### Bug Fixes

* update benchmark to use sonic_rs::from_slice API ([b02ad26](https://github.com/hypersec-io/dfe-receiver/commit/b02ad261074a1446d5ba7e81e0c5ee02ec305632))

## [1.4.10](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.9...v1.4.10) (2026-02-03)


### Bug Fixes

* allow unwrap/expect in test code ([aeca759](https://github.com/hypersec-io/dfe-receiver/commit/aeca759ac98e4aea0f9bd264bc5d1ca2b51a5ae1))

## [1.4.9](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.8...v1.4.9) (2026-02-03)


### Bug Fixes

* update ci submodule for Cargo.toml lint support ([353488d](https://github.com/hypersec-io/dfe-receiver/commit/353488d445d80db6026025e1745d39dc0243df53))

## [1.4.8](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.7...v1.4.8) (2026-02-03)


### Bug Fixes

* configure clippy to allow more pedantic lints during development ([0cdcd12](https://github.com/hypersec-io/dfe-receiver/commit/0cdcd129d7a080d956e8b06e4b7e00c6d9a92541))

## [1.4.7](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.6...v1.4.7) (2026-02-03)


### Bug Fixes

* add typos.toml to configure spell checker ([f54e349](https://github.com/hypersec-io/dfe-receiver/commit/f54e3492c665f0018cdfd6eac60baa46278147ec))

## [1.4.6](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.5...v1.4.6) (2026-02-03)


### Bug Fixes

* allow clippy lints in test modules for unwrap and format helpers ([74db14e](https://github.com/hypersec-io/dfe-receiver/commit/74db14ee14cb2b7504361d2b8405ae5cc10ff537))

## [1.4.5](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.4...v1.4.5) (2026-02-03)


### Bug Fixes

* allow clippy format lints in test modules ([4795e62](https://github.com/hypersec-io/dfe-receiver/commit/4795e62d3dd037679251b757a67a6f85d659ee99))

## [1.4.4](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.3...v1.4.4) (2026-02-03)


### Bug Fixes

* update ci submodule with libcurl fix ([4512424](https://github.com/hypersec-io/dfe-receiver/commit/4512424df122e1d40d95122b19b040a555fc55ea))

## [1.4.3](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.2...v1.4.3) (2026-02-03)


### Bug Fixes

* update ci submodule to latest ([c649ae5](https://github.com/hypersec-io/dfe-receiver/commit/c649ae53f665efe91f120ff67416c4747b4b9fa1))

## [1.4.2](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.1...v1.4.2) (2026-02-03)


### Bug Fixes

* **ci:** exclude non-source directories from cargo package ([00d8447](https://github.com/hypersec-io/dfe-receiver/commit/00d84479f20bddf9795465282bb43813504b0d08))

## [1.4.1](https://github.com/hypersec-io/dfe-receiver/compare/v1.4.0...v1.4.1) (2026-02-03)


### Bug Fixes

* **ci:** add --allow-dirty flag for cargo publish ([130b4c9](https://github.com/hypersec-io/dfe-receiver/commit/130b4c9c2d87c9852fc9e6ffd5ea4d564731c514))

# [1.4.0](https://github.com/hypersec-io/dfe-receiver/compare/v1.3.4...v1.4.0) (2026-02-03)


### Features

* **deps:** switch hs-rustlib from git to JFrog Cargo registry ([c8c1c3e](https://github.com/hypersec-io/dfe-receiver/commit/c8c1c3e3abc9c43e6f1a268387c63bdc8785995e))

## [1.3.4](https://github.com/hypersec-io/dfe-receiver/compare/v1.3.3...v1.3.4) (2026-02-03)


### Bug Fixes

* resolve allocator conflict when both jemalloc and mimalloc features enabled ([5ce709d](https://github.com/hypersec-io/dfe-receiver/commit/5ce709dffed53581ab253748c7bad7be3240d913))

## [1.3.3](https://github.com/hypersec-io/dfe-receiver/compare/v1.3.2...v1.3.3) (2026-02-03)


### Bug Fixes

* **ci:** add libcurl-dev for rdkafka build in release workflow ([5af1cbe](https://github.com/hypersec-io/dfe-receiver/commit/5af1cbe43bc2046acee3f89b998037f399565117))

## [1.3.2](https://github.com/hypersec-io/dfe-receiver/compare/v1.3.1...v1.3.2) (2026-02-03)


### Bug Fixes

* **ci:** add GitHub App token for private repo access in release workflow ([81cfcda](https://github.com/hypersec-io/dfe-receiver/commit/81cfcda986b0b3e4844430aaf98d1e2cb6ff1e44))

## [1.3.1](https://github.com/hypersec-io/dfe-receiver/compare/v1.3.0...v1.3.1) (2026-02-03)


### Bug Fixes

* resolve gitleaks false positive on README example token ([c823246](https://github.com/hypersec-io/dfe-receiver/commit/c8232467f949aeeabbe7a3892296991703147b64))

# [1.3.0](https://github.com/hypersec-io/dfe-receiver/compare/v1.2.0...v1.3.0) (2026-02-03)


### Features

* **security:** add HTTP security hardening and Rust CI ([a4a08c7](https://github.com/hypersec-io/dfe-receiver/commit/a4a08c748e98b930f78c38b02d42ba35aa89564b))

# [1.2.0](https://github.com/hypersec-io/dfe-receiver/compare/v1.1.0...v1.2.0) (2026-02-03)


### Features

* TLS from secrets + remove disk spillover ([0045f98](https://github.com/hypersec-io/dfe-receiver/commit/0045f98e44eb9136613b6a555af779af0a0a78ee))

# [1.1.0](https://github.com/hypersec-io/dfe-receiver/compare/v1.0.0...v1.1.0) (2026-02-03)


### Features

* **auth:** add bearer token authentication with secret manager support ([cc65d2a](https://github.com/hypersec-io/dfe-receiver/commit/cc65d2ade219ef6d7996dcbc518091e1850940b7))

# 1.0.0 (2026-02-03)


### Features

* initial dfe-receiver implementation ([7ddd7a9](https://github.com/hypersec-io/dfe-receiver/commit/7ddd7a985ca2e74c997568c96997663ebb6f662e)), closes [Hi#performance](https://github.com/Hi/issues/performance)
