// Project:   dfe-receiver
// File:      src/server/wec/tests.rs
// Purpose:   Tests: hosts that send to a running WEC listener
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each test runs the handler on a port of its own and talks TLS to it.

#![allow(clippy::unwrap_used)]
#![expect(
    clippy::unused_async_trait_impl,
    reason = "the subscriptions here wait for nothing"
)]

use std::io;

use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use data_encoding::HEXUPPER;
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    PKCS_ECDSA_P256_SHA256, PKCS_ECDSA_P384_SHA384, PKCS_RSA_SHA256,
};
use scalo::rules::{RuleConfig, SetAction};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{self, RootCertStore};

use super::kerberos::maker::{self, password};
use super::reply::{DeliverySignIn, Later, Start};
use super::subscription::Subscribed;
use super::subscription::tests::{Memory, Share};
use super::*;
use crate::config::wec::{WecConfig, WecIdentity, WecKerberosRow};
use crate::config::{OrgBinding, SharedConfig, TlsConfig};
use crate::server::wec::envelope::{
    ADDRESSING, ENUMERATION, EVENTING, MACHINE_ID, SOAP, WSMAN, WSMAN_BASE,
};

const NAME: &str = "wec.corp.acme.example";
const HOST: &str = "srv1.corp.acme.example";
const POST: &str = "/wsman/subscriptions/SUB/R1";
const MANAGER: &str = "/wsman/SubscriptionManager/WEC";

/// Subscriptions that know one, and note what they are told.
struct Fake {
    offers: Mutex<std::result::Result<Vec<Offer>, &'static str>>,
    stored: Mutex<Vec<bool>>,
    said: Mutex<Vec<String>>,
}

impl Fake {
    fn say(&self, what: String) {
        self.said.lock().push(what);
    }

    fn said(&self) -> Vec<String> {
        std::mem::take(&mut self.said.lock())
    }
}

impl Subscriptions for Fake {
    async fn reload(&self, _: &WecConfig) -> std::result::Result<(), String> {
        Ok(())
    }

    fn is_ready(&self) -> bool {
        true
    }

    async fn expire(&self, _: &WecConfig) {}

    async fn missing(&self, _: &WecConfig) -> Option<Missing> {
        Some(Missing::default())
    }

    async fn offers(
        &self,
        _: &Sender,
        _: &DeliverySignIn,
        _: usize,
        _: usize,
    ) -> std::result::Result<Vec<Offer>, Fault<'static>> {
        let offers = self.offers.lock().clone();
        offers.map_err(|text| Fault::TimedOut(Later::new("store", text)))
    }

    fn find(&self, _: &Sender, _: &str, version: &str) -> Option<Arc<str>> {
        (version != "OLD").then(|| "windows".into())
    }

    async fn stored(&self, _: &Batch) -> Vec<bool> {
        self.stored.lock().clone()
    }

    async fn confirmed(&self, batch: Batch, late: bool) {
        self.say(format!("confirmed {} late {late}", batch.events.len()));
    }

    async fn refused(&self, batch: &Batch) {
        self.say(format!("refused {}", batch.events.len()));
    }

    async fn noted(&self, sender: &Sender, name: &str, _: &str, note: Note) {
        self.say(format!("{name} {} {note:?}", sender.host));
    }

    async fn rejected(&self, _: &Sender, message_id: &str) -> bool {
        self.say(format!("rejected {message_id}"));
        true
    }
}

/// A CA, or a certificate alone, with its key.
struct Pair {
    params: CertificateParams,
    key: KeyPair,
}

impl Pair {
    fn new(algorithm: &'static rcgen::SignatureAlgorithm, names: &[&str]) -> Self {
        let names: Vec<_> = names.iter().map(|&name| name.to_owned()).collect();
        let mut params = CertificateParams::new(names).unwrap();
        if params.subject_alt_names.is_empty() {
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        }
        Self {
            params,
            key: KeyPair::generate_for(algorithm).unwrap(),
        }
    }

    fn pem(&self) -> String {
        self.params.clone().self_signed(&self.key).unwrap().pem()
    }

    /// A host's certificate and key.
    fn host(&self, name: &str) -> Identity {
        let mut params = CertificateParams::new(vec![name.to_owned()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap();
        let issuer = Issuer::from_params(&self.params, &self.key);
        let certificate = params.signed_by(&key, &issuer).unwrap();
        let key = PrivateKeyDer::from_pem_slice(key.serialize_pem().as_bytes()).unwrap();
        (certificate.der().to_owned(), key)
    }
}

type Identity = (CertificateDer<'static>, PrivateKeyDer<'static>);

/// A running handler with one port, stopped on drop.
struct Site<S = Fake> {
    address: SocketAddr,
    pipeline: Arc<PipelineState>,
    fake: Arc<S>,
    leaving: CancellationToken,
    running: tokio::task::JoinHandle<Result<()>>,
    reloads: tokio::sync::watch::Receiver<u64>,
    server: CertificateDer<'static>,
    dir: tempfile::TempDir,
}

/// How a site signs hosts in.
#[derive(Clone, Copy)]
enum Rows<'a> {
    Kerberos,
    Certificate(&'a Pair),
}

/// The config of a site, with what it names in `dir`.
fn config_in(dir: &std::path::Path, own: &Pair, rows: Rows<'_>) -> Config {
    let file = |name: &str, content: &str| {
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let pem = own.pem();
    let mut row = WecIdentity {
        credential: "acme-windows".to_owned(),
        names: vec!["*.corp.acme.example".to_owned()],
        ..WecIdentity::default()
    };
    match rows {
        Rows::Kerberos => {
            let both = format!("{}\n{}\n", password('b'), password('a'));
            let secret = file("passwords", &both);
            row.kerberos = Some(WecKerberosRow {
                realm: maker::REALM.to_owned(),
                account: maker::ACCOUNT.to_owned(),
                passwords_secret: format!("file:{secret}"),
                salt: None,
            });
        }
        Rows::Certificate(ca) => row.ca_files = vec![file("ca.pem", &ca.pem())],
    }
    let mut config = crate::config::test_config();
    config.destinations.default = "loader".into();
    config.loader.transport = "memory".to_owned();
    config.wec.enabled = true;
    config.wec.listeners = vec![WecListener {
        bind_address: "127.0.0.1:0".to_owned(),
        tls: TlsConfig {
            enabled: true,
            cert_file: Some(file("tls.crt", &pem)),
            key_file: Some(file("tls.key", &own.key.serialize_pem())),
            ..TlsConfig::default()
        },
        identities: vec![row],
    }];
    let binding = OrgBinding {
        orgs: vec!["acme".to_owned()],
        default_org: None,
        relay: None,
    };
    let credentials = &mut config.ingest_bindings.credentials;
    credentials.insert("acme-windows".to_owned(), binding);
    config
}

impl<S> Drop for Site<S> {
    fn drop(&mut self) {
        self.leaving.cancel();
        self.running.abort();
    }
}

impl Site {
    async fn start(rows: Rows<'_>, change: impl FnOnce(&mut Config)) -> Self {
        let own = Pair::new(&PKCS_ECDSA_P384_SHA384, &[NAME]);
        Self::with(&own, rows, change).await.unwrap()
    }

    /// A site with the server certificate `own`, or why it doesn't start.
    async fn with(
        own: &Pair,
        rows: Rows<'_>,
        change: impl FnOnce(&mut Config),
    ) -> std::result::Result<Self, String> {
        let offer = Offer {
            name: "windows".into(),
            id: "SUB".to_owned(),
            version: "V1".to_owned(),
            run: "R1".to_owned(),
            message_id: "M1".to_owned(),
            query: "<QueryList/>".into(),
            max_latency: Duration::from_mins(15),
            start: Start::Earliest,
        };
        let fake = Fake {
            offers: Mutex::new(Ok(vec![offer])),
            stored: Mutex::default(),
            said: Mutex::default(),
        };
        Self::over(own, rows, change, fake).await
    }
}

impl<S: Subscriptions> Site<S> {
    /// The same with `subscriptions`.
    async fn over(
        own: &Pair,
        rows: Rows<'_>,
        change: impl FnOnce(&mut Config),
        subscriptions: S,
    ) -> std::result::Result<Self, String> {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config_in(dir.path(), own, rows);
        let pem = std::fs::read(dir.path().join("tls.crt")).unwrap();
        change(&mut config);

        let leaving = CancellationToken::new();
        let pipeline = PipelineState::new(SharedConfig::new(config), leaving.clone())
            .await
            .unwrap();
        let pipeline = Arc::new(pipeline);
        let fake = Arc::new(subscriptions);
        let metrics = Arc::new(Metrics::default());
        let handler = WecHandler::new(Arc::clone(&pipeline), metrics, Arc::clone(&fake));
        let bound = handler.listeners().remove(0);
        let reloads = handler.reloads.subscribe();
        let stop = leaving.clone();
        let mut running = tokio::spawn(async move { handler.start(stop).await });
        let address = tokio::select! {
            address = bound.wait() => address,
            ended = &mut running => return Err(ended.unwrap().unwrap_err().to_string()),
        };
        Ok(Self {
            address,
            pipeline,
            fake,
            leaving,
            running,
            reloads,
            server: CertificateDer::from_pem_slice(&pem).unwrap(),
            dir,
        })
    }

    /// Change the config as a reload does, and wait for the port to have it.
    async fn change(&self, change: impl FnOnce(&mut Config)) {
        let mut config = self.pipeline.config();
        change(&mut config);
        let mut reloads = self.reloads.clone();
        reloads.mark_unchanged();
        self.pipeline.reload_config(config).await.unwrap();
        let reloaded = timeout(Duration::from_secs(20), reloads.changed()).await;
        reloaded.expect("a reload").unwrap();
    }

    /// The sign-in a host has ready for this port.
    fn sign_in(&self) -> maker::SignIn {
        let connection = Connection::new(self.address.ip(), &self.server);
        // The maker cuts its time to the second, which can be before the start.
        let now = Timestamp::now() + SignedDuration::from_secs(1);
        maker::SignIn::new(now, connection.bindings[1])
    }

    async fn dial(&self, identity: Option<Identity>) -> Client {
        let mut roots = RootCertStore::empty();
        roots.add(self.server.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots);
        let client = match identity {
            Some((certificate, key)) => client.with_client_auth_cert(vec![certificate], key),
            None => Ok(client.with_no_client_auth()),
        };
        let stream = TcpStream::connect(self.address).await.unwrap();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client.unwrap()));
        let name = ServerName::try_from(NAME).unwrap();
        Client(connector.connect(name, stream).await.unwrap())
    }

    /// One post on a connection of its own, signed in with a good ticket.
    async fn post(&self, path: &str, body: &[u8]) -> Answer {
        let ticket = self.sign_in().header();
        let sent = format!("authorization: {}\r\n", ticket.to_str().unwrap());
        self.dial(None).await.post(path, &sent, body).await.unwrap()
    }
}

struct Client(TlsStream<TcpStream>);

#[derive(Debug)]
struct Answer {
    status: u16,
    head: String,
    body: String,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        let mut lines = self.head.lines();
        lines.find_map(|line| {
            let (own, value) = line.split_once(": ")?;
            own.eq_ignore_ascii_case(name).then_some(value)
        })
    }

    fn closes(&self) -> bool {
        self.header("connection") == Some("close")
    }

    fn ours(&self) -> maker::Answer {
        maker::read(&self.header("www-authenticate").unwrap().parse().unwrap())
    }
}

impl Client {
    async fn post(&mut self, path: &str, headers: &str, body: &[u8]) -> io::Result<Answer> {
        self.send("POST", path, headers, body).await
    }

    async fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &str,
        body: &[u8],
    ) -> io::Result<Answer> {
        let length = body.len();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nhost: {NAME}:5986\r\ncontent-type: application/soap+xml;charset=UTF-16\r\ncontent-length: {length}\r\n{headers}\r\n"
        );
        self.0.write_all(head.as_bytes()).await?;
        // One that's too long is refused by its length, and the port may have closed
        // before the body is out.
        if length <= reply::MAX_ENVELOPE {
            self.0.write_all(body).await?;
        }
        self.0.flush().await?;
        timeout(Duration::from_secs(20), self.read())
            .await
            .expect("an answer")
    }

    async fn read(&mut self) -> io::Result<Answer> {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(self.0.read_u8().await?);
        }
        let head = String::from_utf8(head).unwrap();
        let status = head[9..12].parse().unwrap();
        let mut answer = Answer {
            status,
            head,
            body: String::new(),
        };
        let length = answer.header("content-length").unwrap().parse().unwrap();
        let mut body = vec![0; length];
        self.0.read_exact(&mut body).await?;
        answer.body = if answer.header("content-type").unwrap_or("").contains("16") {
            let units = body.as_chunks::<2>().0.iter();
            let units: Vec<_> = units.map(|&unit| u16::from_le_bytes(unit)).collect();
            assert_eq!(units.first(), Some(&0xFEFF), "a byte order mark");
            String::from_utf16(&units[1..]).unwrap()
        } else {
            String::from_utf8(body).unwrap()
        };
        Ok(answer)
    }
}

/// A message as a host writes one, in UTF-16.
fn soap(action: &str, header: &str, body: &str) -> Vec<u8> {
    utf16(&soap_text(action, header, body))
}

fn soap_text(action: &str, header: &str, body: &str) -> String {
    format!(
        r#"<s:Envelope xmlns:s="{SOAP}" xmlns:a="{ADDRESSING}" xmlns:e="{EVENTING}" xmlns:n="{ENUMERATION}" xmlns:w="{WSMAN}"><s:Header><a:Action>{action}</a:Action><a:To>https://{NAME}:5986/wsman</a:To><a:MessageID>uuid:1</a:MessageID>{header}</s:Header><s:Body>{body}</s:Body></s:Envelope>"#
    )
}

fn utf16(text: &str) -> Vec<u8> {
    [0xFEFF]
        .into_iter()
        .chain(text.encode_utf16())
        .flat_map(u16::to_le_bytes)
        .collect()
}

fn event(message: &str) -> String {
    record(91, message)
}

fn record(number: u64, message: &str) -> String {
    format!(
        "<w:Event><![CDATA[<Event><System><EventRecordID>{number}</EventRecordID><Channel>Security</Channel><Computer>{HOST}</Computer></System><EventData>{message}</EventData></Event>]]></w:Event>"
    )
}

fn batch(header: &str, events: &str) -> Vec<u8> {
    soap(
        &format!("{WSMAN_BASE}/Events"),
        &format!("<e:Identifier>uuid:V1</e:Identifier>{header}"),
        &format!("<w:Events>{events}</w:Events>"),
    )
}

fn enumerate(header: &str, body: &str) -> Vec<u8> {
    let body = format!("<n:Enumerate>{body}</n:Enumerate>");
    soap(&format!("{ENUMERATION}/Enumerate"), header, &body)
}

const ALL: &str = "<w:OptimizeEnumeration/><w:MaxElements>32000</w:MaxElements>";

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table")]
async fn each_message_gets_its_answer() {
    let site = Site::start(Rows::Kerberos, |_| {}).await;
    let heartbeat = format!("{WSMAN_BASE}/Heartbeat");
    let version = "<e:Identifier>V1</e:Identifier>";
    let machine = |bytes| {
        let id = "a".repeat(bytes);
        format!(r#"<m:MachineID xmlns:m="{MACHINE_ID}">{id}</m:MachineID>"#)
    };
    let fault = r"<s:Fault><s:Code><s:Value>s:Sender</s:Value></s:Code><s:Reason><s:Text>no such bookmark</s:Text></s:Reason></s:Fault>";
    // (case, path, body, status, part of the answer, what the subscriptions hear)
    type Case<'a> = (&'a str, &'a str, Vec<u8>, u16, &'a str, &'a [&'a str]);
    let cases: Vec<Case<'_>> = vec![
        (
            "Identify",
            "/WSMAN",
            soap(
                "",
                "",
                r#"<i:Identify xmlns:i="http://schemas.dmtf.org/wbem/wsman/identity/1/wsmanidentity.xsd"/>"#,
            ),
            200,
            "<i:ProductVendor>HYPERI</i:ProductVendor>",
            &[],
        ),
        (
            "Enumerate, in any case",
            "/wsman/subscriptionmanager/wec/",
            enumerate("", ALL),
            200,
            "<a:Address>https://wec.corp.acme.example:5986/wsman/subscriptions/SUB/R1</a:Address>",
            &[],
        ),
        (
            "Enumerate that wants to pull",
            MANAGER,
            enumerate("", "<w:MaxElements>10</w:MaxElements>"),
            400,
            "w:UnsupportedFeature",
            &[],
        ),
        (
            "Enumerate with the longest MachineID",
            MANAGER,
            enumerate(&machine(255), ALL),
            200,
            "/wsman/subscriptions/SUB/R1",
            &[],
        ),
        (
            "Enumerate with a longer one",
            MANAGER,
            enumerate(&machine(256), ALL),
            403,
            "w:AccessDenied",
            &[],
        ),
        (
            "Enumerate where hosts deliver",
            POST,
            enumerate("", ALL),
            400,
            "a:ActionNotSupported",
            &[],
        ),
        (
            "a batch",
            POST,
            batch("", &(event("a") + &event("b"))),
            200,
            "/wsman/Ack",
            &["confirmed 2 late false"],
        ),
        (
            "a batch with one in it that was dropped",
            POST,
            batch(
                "",
                &(event("a")
                    + &format!(
                        r#"<w:Event Action="{WSMAN_BASE}/DroppedEvents"><w:DroppedEvents>7</w:DroppedEvents></w:Event>"#
                    )),
            ),
            200,
            "/wsman/Ack",
            &[
                "windows srv1.corp.acme.example Dropped(Some(7))",
                "confirmed 1 late false",
            ],
        ),
        (
            "a batch no answer could name",
            POST,
            utf16(
                &soap_text(
                    &format!("{WSMAN_BASE}/Events"),
                    version,
                    &format!("<w:Events>{}</w:Events>", event("a")),
                )
                .replace("<a:MessageID>uuid:1</a:MessageID>", ""),
            ),
            400,
            "w:SchemaValidationError",
            &[],
        ),
        (
            "a heartbeat",
            POST,
            soap(&heartbeat, version, ""),
            200,
            "/wsman/Ack",
            &["windows srv1.corp.acme.example Heartbeat"],
        ),
        (
            "a heartbeat of a version from before",
            POST,
            soap(&heartbeat, "<e:Identifier>OLD</e:Identifier>", ""),
            500,
            "This version of the subscription is not known here.",
            &[],
        ),
        (
            "a heartbeat where hosts ask",
            MANAGER,
            soap(&heartbeat, version, ""),
            400,
            "a:ActionNotSupported",
            &[],
        ),
        (
            "dropped events",
            POST,
            soap(
                &format!("{WSMAN_BASE}/DroppedEvents"),
                version,
                "<w:DroppedEvents>3</w:DroppedEvents>",
            ),
            200,
            "/wsman/Ack",
            &["windows srv1.corp.acme.example Dropped(Some(3))"],
        ),
        (
            "the end of a subscription",
            POST,
            soap(
                &format!("{EVENTING}/SubscriptionEnd"),
                version,
                "<e:SubscriptionEnd><e:Status>x</e:Status></e:SubscriptionEnd>",
            ),
            200,
            "/wsman/Ack",
            &["windows srv1.corp.acme.example Ended"],
        ),
        (
            "the end of one it no longer has",
            POST,
            soap(
                &format!("{EVENTING}/SubscriptionEnd"),
                "<e:Identifier>OLD</e:Identifier>",
                "<e:SubscriptionEnd/>",
            ),
            200,
            "/wsman/Ack",
            &[],
        ),
        (
            "a fault",
            MANAGER,
            soap("", "<a:RelatesTo>uuid:M1</a:RelatesTo>", fault),
            202,
            "",
            &["rejected uuid:M1"],
        ),
        (
            "a header block we don't know",
            POST,
            soap(
                &heartbeat,
                r#"<w:FragmentTransfer s:mustUnderstand="true"/>"#,
                "",
            ),
            500,
            "s:MustUnderstand",
            &[],
        ),
        (
            "an action we don't have",
            "/wsman",
            soap("urn:x&amp;y", "", ""),
            400,
            "<a:Action>urn:x&amp;y</a:Action>",
            &[],
        ),
        (
            "no SOAP",
            POST,
            b"\xFF\xFE<\0".to_vec(),
            400,
            "w:SchemaValidationError",
            &[],
        ),
        ("nothing at all", MANAGER, Vec::new(), 200, "", &[]),
        ("a path we don't have", "/ingest", Vec::new(), 404, "", &[]),
    ];
    for (case, path, body, status, holds, heard) in cases {
        let answer = site.post(path, &body).await;
        assert_eq!(answer.status, status, "{case}: {answer:?}");
        assert!(answer.body.contains(holds), "{case}: {answer:?}");
        assert_eq!(answer.closes(), status == 404, "{case}: {answer:?}");
        assert_eq!(site.fake.said(), heard, "{case}");
        // Ours stands on a fault as on an ack.
        if status != 404 {
            assert!(matches!(answer.ours(), maker::Answer::Half(_)), "{case}");
        }
    }

    // Every event is stored already, so there is nothing to send and all to confirm.
    *site.fake.stored.lock() = vec![true, true];
    let answer = site
        .post(POST, &batch("", &(event("a") + &event("b"))))
        .await;
    assert_eq!(answer.status, 200, "{answer:?}");
    assert_eq!(site.fake.said(), ["confirmed 2 late false"]);

    *site.fake.offers.lock() = Err("The bookmarks are not ready.");
    let answer = site.post(MANAGER, &enumerate("", ALL)).await;
    assert_eq!(answer.status, 500);
    assert!(answer.body.contains("The bookmarks are not ready."));
}

/// The certificate and the callback name what the host dialled.
#[tokio::test]
async fn a_name_the_certificate_does_not_have_is_no_callback() {
    let own = Pair::new(&PKCS_ECDSA_P384_SHA384, &[NAME, "*.lab.acme.example"]);
    let der = own.params.clone().self_signed(&own.key).unwrap();
    let key = PrivateKeyDer::from_pem_slice(own.key.serialize_pem().as_bytes()).unwrap();
    let key = rustls::crypto::aws_lc_rs::sign::any_supported_type(&key).unwrap();
    let given = CertifiedKey::new(vec![der.der().to_owned()], key);
    // (what the host dialled, the start of our URLs)
    let cases = [
        (
            "https://wec.corp.acme.example:5986/wsman/x",
            Some("https://wec.corp.acme.example:5986"),
        ),
        (
            "https://wec.corp.acme.example/wsman",
            Some("https://wec.corp.acme.example"),
        ),
        (
            "https://a.lab.acme.example:443/",
            Some("https://a.lab.acme.example:443"),
        ),
        ("http://wec.corp.acme.example:5985/wsman", None),
        ("https://x@evil.example:5986/wsman", None),
        ("https://wec.corp.acme.example@evil.example/", None),
        ("https://192.0.2.7:5986/wsman", None),
        ("https://[::1]:5986/wsman", None),
        ("/wsman", None),
        ("", None),
    ];
    for (to, want) in cases {
        assert_eq!(post::callback(to, &given).as_deref(), want, "{to}");
    }
}

/// The messages of a real host, and the replies it goes on after.
#[tokio::test]
async fn a_real_hosts_recorded_messages_are_answered() {
    macro_rules! sent {
        ($name:literal) => {
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/wec/",
                $name,
                ".request.bin"
            ))
        };
    }
    let site = Site::start(Rows::Kerberos, |_| {}).await;
    let cases: [(&str, &[u8], &str); 14] = [
        (MANAGER, sent!("kerberos/enumerate"), "/EnumerateResponse"),
        (POST, sent!("kerberos/events"), "/wsman/Ack"),
        (POST, sent!("kerberos/heartbeat"), "/wsman/Ack"),
        (POST, sent!("kerberos/subscription-end"), "/wsman/Ack"),
        (
            MANAGER,
            sent!("certificate/enumerate"),
            "/EnumerateResponse",
        ),
        (POST, sent!("certificate/events"), "/wsman/Ack"),
        (POST, sent!("certificate/heartbeat"), "/wsman/Ack"),
        (POST, sent!("certificate/subscription-end"), "/wsman/Ack"),
        (
            POST,
            sent!("certificate/dropped-events-alone"),
            "/wsman/Ack",
        ),
        (
            POST,
            sent!("certificate/dropped-events-and-an-event"),
            "/wsman/Ack",
        ),
        (
            POST,
            sent!("certificate/events-bookmark-goes-back"),
            "/wsman/Ack",
        ),
        (POST, sent!("certificate/events-empty-first"), "/wsman/Ack"),
        (
            POST,
            sent!("certificate/subscription-end-missing-log"),
            "/wsman/Ack",
        ),
        (
            POST,
            sent!("certificate/subscription-end-read-failed"),
            "/wsman/Ack",
        ),
    ];
    // One connection, as the host keeps one.
    let mut client = site.dial(None).await;
    for (path, body, action) in cases {
        let ticket = site.sign_in().header();
        let ticket = format!("Authorization: {}\r\n", ticket.to_str().unwrap());
        let answer = client.post(path, &ticket, body).await.unwrap();
        assert_eq!(answer.status, 200, "{answer:?}");
        assert!(answer.body.contains(action), "{answer:?}");
    }
    let said = site.fake.said();
    let of = |note: &str| format!("windows srv1.corp.acme.example {note}");
    let kind = |events: &str| [events.to_owned(), of("Heartbeat"), of("Ended")];
    let rest = [
        of("Dropped(Some(1))"),
        "confirmed 0 late false".to_owned(),
        of("Dropped(Some(3))"),
        "confirmed 1 late false".to_owned(),
        "confirmed 1 late false".to_owned(),
        "confirmed 1 late false".to_owned(),
        of("Ended"),
        of("Ended"),
    ];
    let five = kind("confirmed 5 late false");
    assert_eq!(said, [&five[..], &five, &rest].concat());
}

#[tokio::test]
async fn a_host_is_answered_on_an_open_connection_until_its_second_refusal() {
    let site = Site::start(Rows::Kerberos, |_| {}).await;
    let mut client = site.dial(None).await;
    let body = batch("", &event(&"x".repeat(200_000)));
    let good = |site: &Site| site.sign_in();
    let alice = maker::SignIn {
        client: "alice",
        claims: "alice",
        ..good(&site)
    };
    let used = good(&site).header();
    let old = good(&site);
    let new = maker::SignIn {
        password: password('b'),
        ..good(&site)
    };
    let early = maker::SignIn {
        now: Timestamp::now() - SignedDuration::from_secs(60),
        ..good(&site)
    };
    // (case, the header, status, what the answer holds)
    let cases = [
        ("no token", None, 401, ""),
        ("a ticket", Some(used.clone()), 200, "/wsman/Ack"),
        ("the same again", Some(used), 401, ""),
        ("the password before", Some(old.header()), 200, "/wsman/Ack"),
        (
            "NTLM",
            Some("Negotiate TlRMTVNTUAABAAAA".parse().unwrap()),
            401,
            "",
        ),
        ("the password now", Some(new.header()), 200, "/wsman/Ack"),
        ("a user", Some(alice.header()), 403, "w:AccessDenied"),
        // One receiver keeps its bookmarks in files, and nobody else took it.
        ("from before the start", Some(early.header()), 401, ""),
    ];
    for (case, header, status, holds) in cases {
        let header = header.map_or_else(String::new, |header: http::HeaderValue| {
            format!("authorization: {}\r\n", header.to_str().unwrap())
        });
        let answer = client.post(POST, &header, &body).await.unwrap();
        assert_eq!(answer.status, status, "{case}: {answer:?}");
        assert!(answer.body.contains(holds), "{case}: {answer:?}");
        assert_eq!(answer.closes(), case == "from before the start", "{case}");
        let offered = answer.header("www-authenticate").unwrap();
        assert_eq!(offered == "Negotiate", status == 401, "{case}");
    }
}

/// A token from before a new replica started is one host's slow clock.
#[tokio::test]
async fn one_of_several_receivers_takes_a_token_from_before_it_started() {
    let site = Site::start(Rows::Kerberos, |config| {
        config.wec.bookmarks.store = Some(WecStore::Kafka);
        config.kafka.brokers = vec!["127.0.0.1:1".to_owned()];
    })
    .await;
    let early = maker::SignIn {
        now: Timestamp::now() - SignedDuration::from_secs(60),
        ..site.sign_in()
    };
    let header = early.header();
    let header = format!("authorization: {}\r\n", header.to_str().unwrap());
    let mut client = site.dial(None).await;
    let answer = client
        .post(MANAGER, &header, &enumerate("", ALL))
        .await
        .unwrap();
    assert_eq!(answer.status, 200, "{answer:?}");
}

#[tokio::test]
async fn what_can_not_be_a_message_is_refused_before_it_is_read() {
    let site = Site::start(Rows::Kerberos, |_| {}).await;
    // (method, header, body length, status, whether the connection ends)
    let cases = [
        ("GET", "", 0, 405, true),
        ("POST", "content-encoding: SLDC\r\n", 9, 415, false),
        ("POST", "content-encoding: identity\r\n", 0, 200, false),
        ("POST", "", 512_001, 413, true),
        ("POST", "", 512_000, 400, false),
    ];
    for (method, header, length, status, closes) in cases {
        let ticket = site.sign_in().header();
        let header = format!("authorization: {}\r\n{header}", ticket.to_str().unwrap());
        let mut client = site.dial(None).await;
        let answer = client
            .send(method, POST, &header, &vec![b'x'; length])
            .await
            .unwrap();
        assert_eq!(answer.status, status, "{method} {length}: {answer:?}");
        assert_eq!(answer.closes(), closes, "{method} {length}: {answer:?}");
    }
}

#[tokio::test]
async fn connections_are_capped_for_a_host_and_for_strangers() {
    let site = Site::start(Rows::Kerberos, |config| {
        config.wec.max_connections = Some(20);
    })
    .await;
    let mut open = Vec::new();
    for at in 1..=9 {
        let mut client = site.dial(None).await;
        let ticket = site.sign_in().header();
        let ticket = format!("authorization: {}\r\n", ticket.to_str().unwrap());
        let answer = client.post(MANAGER, &ticket, b"").await.unwrap();
        let (status, closes) = if at == 9 { (500, true) } else { (200, false) };
        assert_eq!((answer.status, answer.closes()), (status, closes), "{at}");
        open.push(client);
    }
    // A name gives its place back with its connection.
    open.clear();
    let free = async {
        while site.post(MANAGER, b"").await.status != 200 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(20), free).await.unwrap();

    // Past half the cap, a stranger is closed on once those before it are counted.
    let mut strangers = Vec::new();
    let full = async {
        loop {
            let mut one = TcpStream::connect(site.address).await.unwrap();
            let read = timeout(Duration::from_millis(200), one.read(&mut [0; 1])).await;
            if matches!(read, Ok(Ok(0) | Err(_))) {
                return;
            }
            strangers.push(one);
        }
    };
    timeout(Duration::from_secs(20), full).await.unwrap();
    assert_eq!(strangers.len(), 10);
}

/// The destination here never confirms.
#[tokio::test]
async fn a_batch_nobody_confirms_is_refused_in_time_and_keeps_its_place() {
    let site = Site::start(Rows::Kerberos, |config| {
        config.loader.transport = "kafka".to_owned();
        config.kafka.brokers = vec!["127.0.0.1:1".to_owned()];
    })
    .await;
    let short = "<w:OperationTimeout>PT2.000S</w:OperationTimeout>";
    let ticket = site.sign_in().header();
    let ticket = format!("authorization: {}\r\n", ticket.to_str().unwrap());
    let mut client = site.dial(None).await;
    let started = Instant::now();
    let body = batch(short, &event("a"));
    let answer = client.post(POST, &ticket, &body).await.unwrap();
    assert_eq!(answer.status, 500, "{answer:?}");
    assert!(answer.body.contains("w:TimedOut"), "{answer:?}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the host was gone"
    );
    assert_eq!(site.fake.said(), ["refused 1"]);

    // It may yet be confirmed, so a second one doesn't join it.
    let answer = site.post(POST, &batch(short, &event("a"))).await;
    assert_eq!(answer.status, 500, "{answer:?}");
    assert!(answer.body.contains("still waiting"), "{answer:?}");
    assert_eq!(site.fake.said(), [""; 0]);
}

/// A config with `wec.enabled` off isn't checked for routes that lose events.
#[tokio::test]
async fn a_batch_is_refused_while_collection_is_turned_off() {
    let site = Site::start(Rows::Kerberos, |_| {}).await;
    for (enabled, status) in [(true, 200), (false, 500), (true, 200)] {
        site.change(|config| config.wec.enabled = enabled).await;
        let answer = site.post(POST, &batch("", &event("one"))).await;
        assert_eq!(answer.status, status, "{enabled}: {}", answer.body);
        let is_off = answer.body.contains("turned off");
        assert_eq!(is_off, !enabled, "{}", answer.body);
        let confirmed = ["confirmed 1 late false"];
        let heard = std::mem::take(&mut *site.fake.said.lock());
        assert_eq!(heard, &confirmed[..usize::from(enabled)]);
    }
    // It was off meanwhile, which a batch still on its way has to see.
    assert_eq!(site.pipeline.takes_windows(), Some(2));
    let mut config = site.pipeline.config();
    config.wec.enabled = false;
    let bad = SetAction::value("x");
    config.rules.rules = vec![RuleConfig::new("bad id!", "_source", bad)];
    assert!(site.pipeline.reload_config(config).await.is_err());
    assert!(site.pipeline.takes_windows().is_some(), "the reload failed");
}

/// Collection that can't start goes on trying, and says so once.
#[tokio::test]
async fn collection_starts_once_what_it_lacks_is_there() {
    let logs = crate::metrics::testing::capture_logs();
    let own = Pair::new(&PKCS_ECDSA_P384_SHA384, &[NAME]);
    let dir = tempfile::tempdir().unwrap();
    let mut config = config_in(dir.path(), &own, Rows::Kerberos);
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    config.wec.listeners[0].bind_address = address.to_string();
    config.wec.bookmarks.file.path = dir.path().join("wec");
    let [file, later] = ["tls.crt", "later"].map(|name| dir.path().join(name));
    std::fs::rename(&file, &later).unwrap();

    let leaving = CancellationToken::new();
    let pipeline = PipelineState::new(SharedConfig::new(config), leaving.clone());
    let pipeline = Arc::new(pipeline.await.unwrap());
    let collector = Collector::new(pipeline, Arc::new(Metrics::default()));
    let stop = leaving.clone();
    let running = tokio::spawn(async move { collector.start(stop).await });
    let failures = || logs.text().matches("can't start").count();
    let until = async |done: &dyn Fn() -> bool| {
        while !done() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let within = Duration::from_secs(30);
    timeout(within, until(&|| failures() == 1)).await.unwrap();
    // Past the second try.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(failures(), 1);
    assert!(std::net::TcpStream::connect(address).is_err());

    std::fs::rename(&later, &file).unwrap();
    let is_open = || std::net::TcpStream::connect(address).is_ok();
    timeout(within, until(&is_open)).await.unwrap();
    leaving.cancel();
    timeout(within, running).await.unwrap().unwrap().unwrap();
}

/// HTTP/2 has no sign-in of its own for each request.
#[tokio::test]
async fn http_2_gets_no_answer_in_its_own_terms() {
    let site = Site::start(Rows::Kerberos, |_| {}).await;
    let mut client = site.dial(None).await;
    // Its preface, and an empty SETTINGS frame.
    let hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
    client.0.write_all(hello).await.unwrap();
    client.0.flush().await.unwrap();
    let mut answer = Vec::new();
    let read = client.0.read_to_end(&mut answer);
    let _ = timeout(Duration::from_secs(20), read).await.unwrap();
    let answer = String::from_utf8_lossy(&answer);
    assert!(
        answer.is_empty() || answer.starts_with("HTTP/1.1 4"),
        "{answer:?}"
    );
}

/// A host taken through its bookmarks, by what our own replies tell it.
#[tokio::test]
async fn a_host_goes_on_from_its_bookmark_at_another_receiver() {
    let between = |text: &str, from: &str, to: &str| {
        let (_, rest) = text.split_once(from).unwrap_or_else(|| panic!("{text}"));
        rest.split_once(to).unwrap().0.to_owned()
    };
    let store = Arc::new(Memory::default());
    let own = Pair::new(&PKCS_ECDSA_P384_SHA384, &[NAME]);
    let config = WecConfig::default();
    let start = async || {
        let subscriptions = store.replica(&config).await;
        let site = Site::over(&own, Rows::Kerberos, |_| {}, subscriptions);
        site.await.unwrap()
    };
    let ask = async |site: &Site<Subscribed<Share>>| {
        let answer = site.post(MANAGER, &enumerate("", ALL)).await;
        assert_eq!(answer.status, 200, "{answer:?}");
        // The first is "windows".
        between(&answer.body, "<u:Subscription>", "</u:Subscription>")
    };

    let one = start().await;
    let told = ask(&one).await;
    assert!(told.contains("bookmark/earliest"), "{told}");
    let path = between(
        &told,
        &format!("<a:Address>https://{NAME}:5986"),
        "</a:Address>",
    );
    let version = between(&told, "<e:Identifier>", "</e:Identifier>");
    for numbers in [1..=10, 11..=20] {
        let newest = numbers.end();
        let header = format!(
            r#"<e:Identifier>{version}</e:Identifier><w:Bookmark><BookmarkList><Bookmark Channel="SECURITY" RecordId="{newest}" IsCurrent="true"/></BookmarkList></w:Bookmark>"#
        );
        let events: String = numbers.map(|number| record(number, "a")).collect();
        let body = soap(
            &format!("{WSMAN_BASE}/Events"),
            &header,
            &format!("<w:Events>{events}</w:Events>"),
        );
        let answer = one.post(&path, &body).await;
        assert_eq!(answer.status, 200, "{answer:?}");
        assert!(answer.body.contains("/wsman/Ack"), "{answer:?}");
    }
    drop(one);

    let told = ask(&start().await).await;
    let place = r#"<Bookmark Channel="Security" RecordId="10" IsCurrent="true"/>"#;
    assert!(told.contains(place), "{told}");
    assert_eq!(between(&told, "<e:Identifier>", "</e:Identifier>"), version);
}

/// A batch under way when the receiver stops has longer than other listeners
/// give, and its answer ends the connection.
#[tokio::test]
async fn a_batch_under_way_at_shutdown_is_held_on() {
    let site = Site::start(Rows::Kerberos, |config| {
        config.loader.transport = "kafka".to_owned();
        config.kafka.brokers = vec!["127.0.0.1:1".to_owned()];
    })
    .await;
    let batch = batch("<w:OperationTimeout>PT7S</w:OperationTimeout>", &event("a"));
    let leaving = site.leaving.clone();
    let stop = async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        leaving.cancel();
    };
    let started = Instant::now();
    let (answer, ()) = tokio::join!(site.post(POST, &batch), stop);
    assert_eq!(answer.status, 500, "{answer:?}");
    assert!(answer.closes());
    assert!(started.elapsed() > acks::SHUTDOWN_HOLD + Duration::from_secs(1));
    assert!(TcpStream::connect(site.address).await.is_err());
}

#[tokio::test]
async fn a_certificate_signs_a_host_in_and_a_reload_takes_it_out() {
    let ca = Pair::new(&PKCS_ECDSA_P384_SHA384, &[]);
    let site = Site::start(Rows::Certificate(&ca), |_| {}).await;
    let identity = ca.host(HOST);
    let mut client = site.dial(Some(identity)).await;
    let enumerate = enumerate("", ALL);
    let answer = client.post(MANAGER, "", &enumerate).await.unwrap();
    assert_eq!(answer.status, 200, "{answer:?}");
    assert!(answer.body.contains("secprofile/https/mutual"));
    assert!(answer.body.contains(r#"<auth:Thumbprint Role="issuer">"#));
    assert_eq!(answer.header("www-authenticate"), None);

    site.change(|config| {
        config.wec.listeners[0].identities[0].denied = vec![HOST.to_owned()];
    })
    .await;
    let answer = client.post(MANAGER, "", &enumerate).await.unwrap();
    assert_eq!(answer.status, 403, "on the open connection: {answer:?}");

    // An org that's disabled has no binding.
    site.change(|config| {
        config.wec.listeners[0].identities[0].denied.clear();
        config.ingest_bindings.credentials.clear();
    })
    .await;
    let answer = client.post(MANAGER, "", &enumerate).await.unwrap();
    assert_eq!(answer.status, 403, "{answer:?}");

    // Windows tries without one first. The connection ends in the handshake.
    let mut without = site.dial(None).await;
    assert!(without.post(MANAGER, "", b"").await.is_err());

    // A new CA beside the old one, whose hosts sign in at once.
    let next = Pair::new(&PKCS_ECDSA_P384_SHA384, &[]);
    let file = site.dir.path().join("next.pem");
    std::fs::write(&file, next.pem()).unwrap();
    site.change(|config| {
        let row = &mut config.wec.listeners[0].identities[0];
        row.ca_files.push(file.to_str().unwrap().to_owned());
        let binding = OrgBinding {
            orgs: vec!["acme".to_owned()],
            default_org: None,
            relay: None,
        };
        let credentials = &mut config.ingest_bindings.credentials;
        credentials.insert("acme-windows".to_owned(), binding);
    })
    .await;
    // Each is told of its own alone, because a host given two reads one of them.
    for (own, file) in [(&ca, "ca.pem"), (&next, "next.pem")] {
        let mut client = site.dial(Some(own.host(HOST))).await;
        let answer = client.post(MANAGER, "", &enumerate).await.unwrap();
        assert_eq!(answer.status, 200, "{answer:?}");
        let der = std::fs::read(site.dir.path().join(file)).unwrap();
        let der = CertificateDer::from_pem_slice(&der).unwrap();
        let label = digest(&SHA1_FOR_LEGACY_USE_ONLY, &der);
        let label = format!(">{}</auth:Thumbprint>", HEXUPPER.encode(label.as_ref()));
        let count = |part: &str| answer.body.matches(part).count();
        assert_eq!((count(&label), count("</auth:Thumbprint>")), (2, 2));
    }

    // A renewed host asks with its new certificate and delivers with the old one.
    let _ = site.fake.said();
    let heartbeat = format!("{WSMAN_BASE}/Heartbeat");
    let heartbeat = soap(&heartbeat, "<e:Identifier>V1</e:Identifier>", "");
    for _ in 0..2 {
        let mut client = site.dial(Some(ca.host(HOST))).await;
        let answer = client.post(POST, "", &heartbeat).await.unwrap();
        assert_eq!(answer.status, 200, "{answer:?}");
    }
    let said = site.fake.said();
    assert_eq!(said, [format!("windows {HOST} Heartbeat"), said[0].clone()]);
}

/// One org's wrong path or CA neither stops the port nor holds back another's
/// change.
#[tokio::test]
async fn a_ca_that_cant_be_used_closes_its_own_row() {
    let (ours, theirs) = (
        Pair::new(&PKCS_ECDSA_P384_SHA384, &[]),
        Pair::new(&PKCS_ECDSA_P384_SHA384, &[]),
    );
    let site = Site::start(Rows::Certificate(&ours), |config| {
        let rows = &mut config.wec.listeners[0].identities;
        let bindings = &mut config.ingest_bindings.credentials;
        let old = Pair::new(&PKCS_ECDSA_P256_SHA256, &[]).pem();
        std::fs::write(rows[0].ca_files[0].clone() + ".old", old).unwrap();
        for org in ["beta", "old"] {
            let mut other = rows[0].clone();
            other.credential = format!("{org}-windows");
            other.ca_files[0] += &format!(".{org}");
            let mut binding = bindings["acme-windows"].clone();
            binding.orgs = vec![org.to_owned()];
            bindings.insert(other.credential.clone(), binding);
            rows.push(other);
        }
    })
    .await;
    let enumerate = enumerate("", ALL);
    let ask = async |ca: &Pair| {
        let mut client = site.dial(Some(ca.host(HOST))).await;
        client.post(MANAGER, "", &enumerate).await
    };
    assert_eq!(ask(&ours).await.unwrap().status, 200);
    assert!(ask(&theirs).await.is_err(), "nobody trusts its CA");

    let file = site.dir.path().join("ca.pem.beta");
    std::fs::write(&file, theirs.pem()).unwrap();
    site.change(|_| {}).await;
    assert_eq!(ask(&theirs).await.unwrap().status, 200);

    // It goes again, and a change to the other row still takes effect.
    std::fs::remove_file(&file).unwrap();
    site.change(|config| {
        let row = &mut config.wec.listeners[0].identities[0];
        row.denied = vec![HOST.to_owned()];
    })
    .await;
    assert_eq!(ask(&ours).await.unwrap().status, 403);
    assert_eq!(ask(&theirs).await.unwrap().status, 200);

    // A new CA under the same name is asked for at once, whatever the other's does.
    let next = Pair::new(&PKCS_ECDSA_P384_SHA384, &[]);
    std::fs::write(site.dir.path().join("ca.pem"), next.pem()).unwrap();
    site.change(|config| {
        let row = &mut config.wec.listeners[0].identities[0];
        row.denied.clear();
    })
    .await;
    assert_eq!(ask(&next).await.unwrap().status, 200);
    assert!(ask(&theirs).await.is_err(), "its file is still gone");
    std::fs::write(&file, theirs.pem()).unwrap();
    site.change(|_| {}).await;
    assert_eq!(ask(&theirs).await.unwrap().status, 200);
}

#[tokio::test]
async fn a_port_waits_for_its_passwords_and_then_takes_hosts() {
    let site = Site::start(Rows::Kerberos, |config| {
        let row = &mut config.wec.listeners[0].identities[0];
        let secret = &mut row.kerberos.as_mut().unwrap().passwords_secret;
        *secret += ".later";
    })
    .await;
    let answer = site.post(MANAGER, b"").await;
    assert_eq!(answer.status, 503, "{answer:?}");
    let passwords = site.dir.path().join("passwords");
    std::fs::copy(&passwords, passwords.with_extension("later")).unwrap();
    site.change(|_| {}).await;
    assert_eq!(site.post(MANAGER, b"").await.status, 200);

    // A secret that's gone again changes nothing.
    std::fs::remove_file(passwords.with_extension("later")).unwrap();
    site.change(|_| {}).await;
    assert_eq!(site.post(MANAGER, b"").await.status, 200);
}

/// Neither row can tell its hosts from the other's, until one of them goes.
#[tokio::test]
async fn two_rows_with_one_password_are_both_closed() {
    let site = Site::start(Rows::Kerberos, |config| {
        let rows = &mut config.wec.listeners[0].identities;
        let mut again = rows[0].clone();
        again.credential = "again".to_owned();
        rows.push(again);
    })
    .await;
    assert_eq!(site.post(MANAGER, b"").await.status, 503);
    site.change(|config| config.wec.listeners[0].identities.truncate(1))
        .await;
    assert_eq!(site.post(MANAGER, b"").await.status, 200);
}

/// Its CA comes back, and so does the port, with no restart.
#[tokio::test]
async fn a_port_with_no_ca_answers_nobody_until_it_has_one() {
    let ca = Pair::new(&PKCS_ECDSA_P384_SHA384, &[]);
    let site = Site::start(Rows::Certificate(&ca), |config| {
        config.wec.listeners[0].identities[0].ca_files[0] += ".later";
    })
    .await;
    let mut stream = TcpStream::connect(site.address).await.unwrap();
    stream.write_all(&[0x16]).await.unwrap();
    let mut answer = [0; 1];
    let read = timeout(Duration::from_secs(5), stream.read(&mut answer));
    assert!(matches!(read.await.unwrap(), Ok(0) | Err(_)));

    let file = site.dir.path().join("ca.pem");
    std::fs::copy(&file, file.with_extension("pem.later")).unwrap();
    site.change(|_| {}).await;
    let mut client = site.dial(Some(ca.host(HOST))).await;
    let answer = client.post(MANAGER, "", b"").await.unwrap();
    assert_eq!(answer.status, 200, "{answer:?}");
}

#[tokio::test]
async fn a_port_no_host_could_use_does_not_start() {
    let p384 = &PKCS_ECDSA_P384_SHA384;
    let ca = Pair::new(p384, &[]);
    // (server certificate, whether the rows are Kerberos, a change, the error)
    type Change = fn(&mut Config);
    let same: Change = |_| {};
    let cases: [(Pair, bool, Change, &str); 6] = [
        (
            Pair::new(p384, &["*.corp.acme.example"]),
            true,
            same,
            "is a wildcard",
        ),
        (Pair::new(p384, &["*.corp.acme.example"]), false, same, ""),
        (
            Pair::new(&PKCS_RSA_SHA256, &[NAME]),
            true,
            same,
            "signatures: public_pki",
        ),
        (Pair::new(p384, &[]), true, same, "names no host"),
        (
            Pair::new(p384, &[NAME]),
            false,
            |config| config.wec.listeners[0].identities[0].ca_files[0] += ".gone",
            "",
        ),
        (
            Pair::new(p384, &[NAME]),
            true,
            |config| {
                let rows = &mut config.wec.listeners[0].identities;
                let mut again = rows[0].clone();
                again.credential = "again".to_owned();
                rows.push(again);
            },
            "",
        ),
    ];
    for (own, kerberos, change, want) in cases {
        let rows = if kerberos {
            Rows::Kerberos
        } else {
            Rows::Certificate(&ca)
        };
        match Site::with(&own, rows, change).await {
            Ok(_) => assert_eq!(want, ""),
            Err(e) => assert!(!want.is_empty() && e.contains(want), "{want}: {e}"),
        }
    }
}

/// An event a destination refuses is dead-lettered whole, however large.
#[tokio::test]
async fn the_largest_event_is_dead_lettered_whole() {
    let letters = tempfile::tempdir().unwrap();
    let site = Site::start(Rows::Kerberos, |config| {
        config.validation.required_fields = vec!["nobody_has_this".to_owned()];
        let dlq = &mut config.routing.dlq;
        dlq.enabled = true;
        "file_only".clone_into(&mut dlq.mode);
        dlq.file_path = letters.path().to_str().unwrap().to_owned();
    })
    .await;
    // Three bytes a character once it's UTF-8, two on the wire.
    let empty = batch("", &event("")).len();
    let text = "\u{6F22}".repeat((512_000 - empty) / 2);
    let body = batch("", &event(&text));
    assert!(body.len() > 511_990, "{}", body.len());
    let answer = site.post(POST, &body).await;
    assert_eq!(answer.status, 200, "{answer:?}");

    let mut kept = 0;
    let mut dirs = vec![letters.path().to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            for line in std::fs::read_to_string(path).unwrap().lines() {
                let letter: scalo::dlq::DlqEntry = serde_json::from_str(line).unwrap();
                assert!(!letter.truncated);
                let payload = letter.payload;
                let record: serde_json::Value = serde_json::from_slice(&payload).unwrap();
                assert!(record["message"].as_str().unwrap().contains(&text));
                assert!(payload.len() <= crate::config::wec::LARGEST_EVENT);
                kept += 1;
            }
        }
    }
    assert_eq!(kept, 1);
}

/// What a host hears of its batch, and what its subscription does.
#[tokio::test(start_paused = true)]
async fn a_batch_ends_once_for_its_host_and_once_for_its_subscription() {
    const NO: Later = Later::new("no", "no");
    const NOT_CONFIRMED: &str = "The events were not confirmed in time.";
    let mut config = crate::config::test_config();
    config.destinations.default = "loader".into();
    config.loader.transport = "memory".to_owned();
    // (when the destinations end it, how, whether the host has hung up, when
    // the receiver stops, what the host hears, what the subscription hears)
    type Case<'a> = (
        u64,
        std::result::Result<(), Later>,
        bool,
        Option<u64>,
        std::result::Result<(), &'a str>,
        &'a [&'a str],
    );
    let late = ["refused 0", "confirmed 0 late true"];
    let cases: [Case<'_>; 8] = [
        (1, Ok(()), false, None, Ok(()), &["confirmed 0 late false"]),
        (1, Ok(()), true, None, Ok(()), &["confirmed 0 late true"]),
        (1, Err(NO), false, None, Err("no"), &["refused 0"]),
        (56, Ok(()), false, None, Err(NOT_CONFIRMED), &late),
        (56, Ok(()), true, None, Err(NOT_CONFIRMED), &late),
        (56, Err(NO), false, None, Err(NOT_CONFIRMED), &["refused 0"]),
        // It has 35 s from there, and no more than the host gave it.
        (
            30,
            Ok(()),
            false,
            Some(1),
            Ok(()),
            &["confirmed 0 late false"],
        ),
        (40, Ok(()), false, Some(1), Err(NOT_CONFIRMED), &late),
    ];
    for (at, (confirms, how, gone, stops, hears, said)) in cases.into_iter().enumerate() {
        let leaving = CancellationToken::new();
        let pipeline = PipelineState::new(SharedConfig::new(config.clone()), leaving.clone());
        let fake = Arc::new(Fake {
            offers: Mutex::new(Ok(Vec::new())),
            stored: Mutex::default(),
            said: Mutex::default(),
        });
        let handler = WecHandler::new(
            Arc::new(pipeline.await.unwrap()),
            Arc::new(Metrics::default()),
            Arc::clone(&fake),
        );
        let shared = Arc::new(Shared::new(&handler, &config, &leaving));
        shared.end_late();
        let batch = Batch {
            sender: Sender {
                credential: "acme-windows".into(),
                host: HOST.into(),
                machine: HOST.into(),
            },
            subscription: "windows".into(),
            version: "V1".to_owned(),
            run: "R1".to_owned(),
            bookmark: None,
            events: Vec::new(),
        };
        let claim = Room::claim(&shared, &batch, 10).unwrap();
        assert!(Room::claim(&shared, &batch, 10).is_none(), "one at a time");
        let (tell, told) = tokio::sync::oneshot::channel();
        let offered = async move {
            tokio::time::sleep(Duration::from_secs(confirms)).await;
            how
        };
        let ends = Instant::now() + Duration::from_secs(55);
        let ended = tokio::spawn(post::settle(claim, batch.clone(), offered, ends, tell));
        if let Some(stops) = stops {
            tokio::time::sleep(Duration::from_secs(stops)).await;
            leaving.cancel();
        }
        if gone {
            drop(told);
        } else {
            let heard = told.await.unwrap().map_err(|why| why.text);
            assert_eq!(heard, hears, "case {at}");
        }
        ended.await.unwrap();
        assert_eq!(fake.said(), said, "case {at}");
        assert_eq!(shared.room.bytes.load(Ordering::Relaxed), 0);
        assert!(
            Room::claim(&shared, &batch, 10).is_some(),
            "its place is free"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_refusal_for_want_of_room_shows_until_keda_has_seen_it() {
    let room = Room {
        budget: 1000,
        ..Room::default()
    };
    room.bytes.store(250, Ordering::Relaxed);
    // (seconds since the refusal, connections taken, the pressure)
    let mut gone = 0;
    let cases = [
        (0, 0.1, 1.0),
        (179, 0.1, 1.0),
        (180, 0.1, 0.25),
        (180, 0.5, 0.5),
    ];
    room.refused();
    for (at, taken, want) in cases {
        tokio::time::advance(Duration::from_secs(at - gone)).await;
        gone = at;
        let got = room.pressure(taken);
        assert!((got - want).abs() < f64::EPSILON, "{at} s: {got}");
    }
}
