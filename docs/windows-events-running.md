# Running Windows event collection

What to watch, what to renew and what to do when a computer goes quiet. [Windows event collection](windows-events.md) has the setup.

## What to watch

| Signal | Means |
|---|---|
| `receiver_wec_hosts_silent` | a computer stopped calling. 4 days by default, and `wec.silent_after` sets less for servers |
| `receiver_wec_hosts_without_security` | a computer calls, but has sent no Security event for a day |
| `receiver_wec_sign_in_refused_total` | sign-ins turned away, by reason |
| `receiver_wec_store_ready` at 0 | places can't be stored, so batches wait |
| `receiver_wec_kerberos_passwords_loaded` at 2 for two days | a password change wasn't finished |
| `receiver_wec_host_certificates_expiring` | computers whose certificate ends within 14 days |
| `tls_certificate_expiry_timestamp_seconds` | when the server certificate and the first CA in `ca_files` end, as a Unix time |

Each one turned away has a log line with the computer's name or address and the reason, at most one an hour for each.

## What needs renewing

Until somebody acts, events wait in the Windows log.

| What | How often | Who acts |
|---|---|---|
| The server certificate | 1 to 2 years | you replace two files, with no restart. Warnings start 30 days out |
| The CA that signed it | 5 to 10 years | you add the new one to the computers' trusted roots before the switch |
| The service password | when somebody who saw it leaves | [change it](#change-the-password) |
| Computer certificates | a year | Windows |
| The computers' CA | 5 to 10 years | you add the new CA to `ca_files`, let every computer renew, then change the thumbprint in the policy |

Change the computers' CA in that order. A computer that gets the new thumbprint before its new certificate logs event 107 and stops, until its next policy refresh.

## Change the password

The new password joins the old one before Active Directory changes, so a computer's ticket always opens.

1. `New-HyperiCollectorIdentity.ps1 -Rotate -PasswordFile .\new.txt`. It prints the new check value and changes nothing else.
2. In the secret store, put the new line above the old one.
3. Wait until the log shows the new check value and `receiver_wec_kerberos_passwords_loaded` is 2, about 5 minutes.
4. Run step 1's command with `-Apply`, then delete the file.
5. Run the script with `-Check -CollectorFqdn wec.corp.acme.example`. Once every domain controller has the new password, it prints when the old line can go.
6. Take the old line out at that time. The old password works until you do.

Taking it out early locks computers out until their tickets end, 10 hours by default. Put the line back to let them in.

## Size the Windows log

The log has to hold what a computer writes during your longest outage:

`peak bytes a second x (outage + 900 s latency + 900 s refresh + time to catch up)`

At 5 KB/s, 20 MB holds about 70 minutes and 1 GB over two days. `Test-HyperiWefSetup.ps1 -Stage Host` prints the hours each log holds.

## Scaling

With the Kafka store any number of receivers can share the computers. Put them behind one name, on a load balancer that passes TLS through. Ending TLS there breaks both sign-ins.

Collection counts in the receiver's scaling pressure, which KEDA reads. A refusal for lack of room holds the pressure up for 3 minutes. Events turned away wait in the Windows log, and new pods get them as computers reconnect.

For a morning rush, add a floor for those hours:

```yaml
keda:
  extraTriggers:
    # Keep the metrics-api entry that's here. Helm replaces the whole list.
    - type: cron
      metadata: { timezone: Australia/Sydney, start: "30 7 * * 1-5", end: "30 10 * * 1-5", desiredReplicas: "6" }
```

With the default 512 MiB, plan on 5,000 computers. At that number a [load test](../tests/wec_load/main.rs) lost nothing through a morning rush and a restart, at about 1,700 events a second. At 7,500 it lost nothing either, but some answers took 19 s in the rush.

More pods take more traffic. They don't take more computers, because each pod holds every computer's place. More computers need a higher memory limit. Where systemd runs the receiver, set `DFE_RECEIVER_MEMORY_LIMIT_BYTES` beside `MemoryMax`, because the receiver doesn't read `MemoryMax`.

## TLS by Windows version

What each version agrees with this listener, with no policy of yours:

| Windows | TLS | Key exchange |
|---|---|---|
| Server 2012 R2, 8.1 | 1.2, with an ECDSA P-384 server certificate | P-384 |
| Server 2016, Server 2019, Windows 10 | 1.2 | P-384 |
| Server 2022, Windows 11 to 23H2 | 1.3 | P-384 |
| Server 2025, Windows 11 from 24H2 | 1.3 | P-384 |

`versions: tls12` in the listener's exception adds TLS 1.2 with two AES-256-GCM suites and nothing older. `receiver_wec_sign_ins_total` counts sign-ins by TLS version and key exchange. When its `tls="1.2"` count stops rising for a month, take the exception out.

### Post-quantum key exchange

Windows 11 26H2 and Server 2025 at build 26100.33438 agree on `SecP384r1MLKEM1024`, which this listener offers, when the "ECC Curve Order" policy puts `secp384r1_mlkem1024` first. On Server 2025 `gpupdate` is enough to bring that in.

### CNSA 2.0

The hop from a Windows computer into this listener doesn't meet CNSA 2.0, because of what Windows supports:

| Part | On Windows | Closed by |
|---|---|---|
| Key exchange | P-384, or the hybrid by policy | plain ML-KEM-1024 offered by event forwarding |
| Kerberos | AES-256 with HMAC-SHA1 | `aes256-cts-hmac-sha384-192` issued by default |
| Certificates | RSA 2048 by default | ML-DSA-87 on computers and their CA |

Kerberos runs inside TLS and signs computers in. It never protects the events. Encryption is AES-256-GCM with SHA-384 throughout.

## When events can be missed

DFE can't notice these three:

- A log is cleared before its last 15 minutes were sent, or during an outage. Windows records the clear itself as event 104 in System, or 1102 in Security.
- A computer is rebuilt under its old name, and the first event its new log sends is already at or past the last number DFE stored.
- Two computers run at the same time under one name.

Windows can also drop an event itself. It says so, and DFE counts it and logs the computer's name.

After you restore an older copy of the bookmarks, delete them all. Every computer then sends its whole log again. An older copy can skip events.

## When it doesn't work

The short names are the `reason` in the log line and in `receiver_wec_sign_in_refused_total`.

| You see | Likely cause | Do this |
|---|---|---|
| Nothing from a computer | the policy hasn't reached it | `gpresult /r /scope computer` |
| Event 105 on the computer | it can't reach the name, doesn't trust the certificate or has a WinHTTP proxy in the way | open `https://wec.corp.acme.example:5986/wsman` in its browser and look for a certificate warning, then run `netsh winhttp show proxy` |
| Event 105 with code 1311 or 2150859193 on a domain controller as it starts | it can't sign itself in yet | nothing, it connects by itself afterwards |
| Event 101 on the computer | it can't read one of the logs | restart it, if that log is Security |
| `no_ticket` | the account is disabled, or the name is missing, on two accounts or a CNAME | the account script with `-Check` |
| `key` | the password changed on one side | compare check values. If they match, follow the line about `salt` |
| `clock` | a clock is over 5 minutes out | fix the one the line names |
| `encryption` | the account isn't set to AES-256 | the account script with `-Check` |
| `binding` | something between ends TLS | pass TLS through |
| `realm` | the computer is in another domain | give that domain a row |
| `not_a_computer` | a person's account signed in | nothing, if one was testing |
| `org_unbound` | the org is disabled, or the row has no binding | enable it, or bind it |
| The same events again | something was renamed, a computer was rebuilt or the store was lost | nothing. It stops when the log has been sent |

A batch that can't be stored within 55 seconds is turned away, as in a Kafka outage or with the topic missing. Windows then waits for its next refresh before it starts again. That can take 45 minutes at a 15 minute latency. The events stay in its log, and it goes on from the last ones stored. `receiver_wec_faults_total` says why in its `fault` label: `not_confirmed` for the outage, then `old_version` until the computer starts again.

A computer can also ignore a new or changed row for two or three refreshes, and logs nothing about it. Give it 45 minutes before you look for a fault, or run `gpupdate /force` on it.
