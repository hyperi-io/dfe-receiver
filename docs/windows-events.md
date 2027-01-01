# Windows event collection

Windows computers push their event logs straight to dfe-receiver over HTTPS. Group Policy tells them where to send, so there's no agent to install and no Windows collector to run. The Windows side is the event forwarding that ships with the operating system.

It's off until you turn it on. [Running it](windows-events-running.md) covers passwords, renewals, scaling and faults.

## Choose a sign-in

| | Kerberos | Certificates |
|---|---|---|
| Use it for | computers in your Active Directory domain | a site whose policy asks for machine certificates |
| You need | one service account | a Microsoft CA that gives each computer a certificate |
| Port | 5986 | 5987 |
| Yearly work | renew one server certificate | the same, and watch the CA |

Start with Kerberos unless a policy rules it out. A listener takes one method, so a site with both runs two listeners. There's no guide yet for computers outside a domain.

The oldest Windows supported is Server 2012 R2, or 8.1.

## Before you start

- A dead-letter queue: `routing.dlq` turned on.
- Kafka, or a volume. Each computer's place in its logs has to outlive the receiver. See [where places are kept](#where-places-are-kept).
- The scripts in `wef/` from [edge-integration-windows](https://github.com/hyperi-io/edge-integration-windows), run by a domain administrator.

`wec.corp.acme.example` below stands for the name you choose.

## Set it up with Kerberos

1. **Choose the name** your computers will send to. It should last for years. If they forward events to another collector today, write its address down for step 7.
2. **Add a DNS A record** from that name to your server or load balancer. A CNAME breaks Kerberos.
3. **Get a server certificate** for that name with an ECDSA P-384 key, from a CA your computers trust. It can't be a wildcard. Make the key on DFE's server with the command below and take the request to the CA. Its template has to allow the name to come from the request.
4. **Make the service account:** `New-HyperiCollectorIdentity.ps1 -CollectorFqdn wec.corp.acme.example -PasswordFile .\wec.txt`, in Windows PowerShell 5.1 run as administrator. It prints the realm, the account and a check value. Keep the check value, because it isn't shown again. The account is called `hyperi-wec`, and where that name is taken give every run of the script the same `-AccountName`. The account never logs on, so exempt it from any job that disables unused accounts.
5. **Copy the line in `wec.txt`** to your secret store, then delete the file.
6. **Turn collection on** with the [config](#the-config) below. The check value in dfe-receiver's log has to match the script's. A different one means the password, realm or account is wrong.
7. **Make the policies:** `New-HyperiWefGpo.ps1 -SubscriptionManager 'Server=https://wec.corp.acme.example:5986/wsman/SubscriptionManager/WEC,Refresh=900' -SecurityLogSizeMB 1024`. It makes two and links neither. Give it any other collector's address as well, because two policies that each set an address can hide one another.
8. **Test one computer:** `Test-HyperiWefFlow.ps1 -PilotHost localhost -SkipCollectorCheck` with the same address. It waits up to 17 minutes for the computer to connect, writes an event with a marker, prints the marker and puts the computer back. Search DFE for the marker, because that is the proof. A Warn is normal on a second run or where the computer already sends to another collector.
9. **Link both policies** to an OU with two or three test computers. On each run `gpupdate /force`, then restart it. Without the restart you get no Security events.
10. **Check one of them:** `Test-HyperiWefSetup.ps1 -Stage Host`, then step 8 again. Look for the marker and a Security event within 15 minutes.
11. **Link the next OU** and repeat step 10. A new computer sends its whole held log, oldest first, so add a part of the company at a time.
12. **Do the domain controllers last:** `New-HyperiWefGpo.ps1 -DomainControllerReaders -AuditReplication -AuditDirectoryChanges`, with no address. Then link the policies to them.

> [!WARNING]
> Step 12 changes auditing on the whole domain straight away, whatever is linked. `-RemoveDomainAudit` with the same two `-Audit` switches takes it back. Don't use it where Microsoft Defender for Identity runs, which needs the same entries.

The key and request for step 3:

```shell
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-384 -noenc -keyout tls.key -out tls.csr \
  -subj '/CN=wec.corp.acme.example' -addext 'subjectAltName=DNS:wec.corp.acme.example' \
  -addext 'extendedKeyUsage=serverAuth'
```

`Test-HyperiWefSetup.ps1 -Stage Preflight` reads the finished certificate over the network and names a wrong name, key or trust.

**Every computer sends all its events to each address in the policy.** A second address is a second copy, never a share of the load. Adding ours can make computers start their subscriptions to the other collector again.

## The config

```yaml
wec:
  enabled: true
  acknowledgements: { enabled: true }
  listeners:
    - bind_address: "0.0.0.0:5986"
      tls:
        enabled: true
        cert_file: /etc/dfe-receiver/wec/tls.crt   # with its whole chain
        key_file: /etc/dfe-receiver/wec/tls.key
        exception: { name: older-windows, reason: "Windows 10 and Server 2019 or older have no TLS 1.3", versions: tls12 }
      identities:
        - credential: acme-windows
          kerberos: { realm: CORP.ACME.EXAMPLE, account: hyperi-wec, passwords_secret: "vault:secret/wec:passwords" }
          names: ["*.corp.acme.example"]
  bookmarks: { deployment: acme-prod }
ingest_bindings:
  credentials:
    acme-windows: { orgs: [acme], default_org: acme }
```

- `credential` ties the row to one org. A row with no binding turns its computers away.
- `names` has to be there. `denied` turns a computer away by name, or by the SHA-256 of its certificate.
- Drop `exception` when every computer is on Server 2022, Windows 11 or later.
- Passwords and certificates reload on their own. A changed row, address or store restarts the receiver, and computers send again whatever was open.

Through dfe-engine, an operator names the server certificate and adds each row for its org. An org's admin can see the rows and not change them.

## Set it up with certificates

1. Do steps 1 to 3 above.
2. Copy the CA's Computer template, version 3 or later. On the copy's Request Handling tab, authorise NETWORK SERVICE to read the private key. Choose ECDSA P-384 on the Cryptography tab if you can.
3. Add the old Computer template to the copy's Superseded Templates tab, so no computer offers a certificate whose key it can't read.
4. On the Security tab let Domain Computers **and Domain Controllers** Read, Enroll and Autoenroll. The first group doesn't include the second. Publish the template.
5. Turn on certificate autoenrolment for computers, with renewal, by a policy that reaches the domain controllers.
6. Export the certificate of the CA that signs them and note its thumbprint.
7. Turn collection on with a listener on 5987. Its rows have `ca_files` in place of `kerberos`, as below. Computer certificates on RSA need `signatures: public_pki` in the exception, and the log names it at start when it's missing.
8. Do step 7 above with port 5987 and `,IssuerCA=<thumbprint>` at the end of the address, then steps 8 to 12.

```yaml
identities:
  - credential: acme-windows
    ca_files: [/etc/dfe-receiver/wec/acme-issuing-ca.pem]
    names: ["*.corp.acme.example"]
```

## What's collected

With no `subscriptions` of your own, each computer gets two:

| Subscription | Query set | Sent within |
|---|---|---|
| `windows-urgent` | `windows-medium-urgent` | 5 minutes |
| `windows` | `windows-medium` | 15 minutes |

The query sets are the medium, domain controller and DNS server lists of edge-integration-windows, whose audit policy turns on what they read. A computer that runs Sysmon reports each program start twice, as Sysmon's event 1 and as 4688. Any subscription of yours replaces both. Use `query_file` for a `QueryList` you wrote, and `names` to send it to some computers alone.

An event that two subscriptions both ask for arrives twice. Renaming a subscription is a new start, and computers send their whole log for it.

## Where places are kept

| `bookmarks.store` | Receivers | Needs |
|---|---|---|
| `kafka`, the default with Kafka | any number | a compacted topic, `dfe_receiver_wec_bookmarks`, with `delete.retention.ms` at 86400000 or more. Redpanda's -1 is fine as well |
| `file` | one, with no spare for any protocol | a volume at `bookmarks.file.path` |

Lose the store and each computer sends its whole log again. Nothing is lost.

## What's promised

A computer moves on once every destination has stored its batch, so an outage or a restart repeats events and doesn't lose them. The Windows log is the only buffer meanwhile. When it fills, Windows overwrites the oldest events, which is why step 7 makes the Security log bigger.

These can still lose events:

- a log cleared by hand while events wait
- a log that fills during a long outage
- two computers under one name
