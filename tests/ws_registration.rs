//! Runs the real hbbs binary and drives it the way RustDesk clients do: a peer registers over
//! the WebSocket port (as it does behind nginx with `allow-websocket`), and an operator asks
//! for that peer over the plain TCP port.

use hbb_common::{
    bytes::Bytes,
    bytes_codec::BytesCodec,
    futures_util::{SinkExt, StreamExt},
    protobuf::Message as _,
    rendezvous_proto::*,
    tokio::{self, net::TcpStream},
    tokio_util::codec::Framed,
};
use std::{
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio_tungstenite::{
    tungstenite::{client::IntoClientRequest, Message as WsMessage},
    MaybeTlsStream, WebSocketStream,
};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Hbbs {
    child: Child,
    port: u16,
    key: String,
    _dir: TempDir,
}

impl Drop for Hbbs {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

fn free_base_port() -> u16 {
    // hbbs takes P-1, P and P+2; probe until all three are free.
    loop {
        let p = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        if p < 2 || p > 65000 {
            continue;
        }
        if [p - 1, p, p + 2]
            .iter()
            .all(|q| TcpListener::bind(("127.0.0.1", *q)).is_ok())
        {
            return p;
        }
    }
}

async fn start_hbbs() -> Hbbs {
    let dir = std::env::temp_dir().join(format!(
        "hbbs-ws-test-{}-{}",
        std::process::id(),
        rand_suffix()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_base_port();
    let child = Command::new(env!("CARGO_BIN_EXE_hbbs"))
        .current_dir(&dir)
        .args(["-p", &port.to_string(), "-r", "relay.invalid:21117"])
        .env("ALWAYS_USE_RELAY", "Y")
        .env("TEST_HBBS", "no")
        .env("DB_URL", dir.join("db.sqlite3"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let dir = TempDir(dir);
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port + 2)).await.is_ok() {
            let key = std::fs::read_to_string(dir.0.join("id_ed25519.pub")).unwrap();
            return Hbbs { child, port, key: key.trim().to_owned(), _dir: dir };
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("hbbs did not start");
}

fn rand_suffix() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}

fn register_pk(id: &str) -> Vec<u8> {
    let mut msg = RendezvousMessage::new();
    msg.set_register_pk(RegisterPk {
        id: id.to_owned(),
        uuid: Bytes::from_static(b"uuid-of-the-test-peer"),
        pk: Bytes::from_static(b"pk-of-the-test-peer-32-bytes-xx"),
        ..Default::default()
    });
    msg.write_to_bytes().unwrap()
}

async fn ws_connect(hbbs: &Hbbs, real_ip: &str) -> Ws {
    let mut req = format!("ws://127.0.0.1:{}/", hbbs.port + 2)
        .into_client_request()
        .unwrap();
    req.headers_mut().insert("X-Real-IP", real_ip.parse().unwrap());
    tokio_tungstenite::connect_async(req).await.unwrap().0
}

/// Reads the next rendezvous message, answering heartbeats the way the client does.
async fn ws_next(ws: &mut Ws, within: Duration) -> Option<RendezvousMessage> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, ws.next()).await {
            Err(_) => return None,
            Ok(Some(Ok(WsMessage::Binary(b)))) if b.is_empty() => {
                ws.send(WsMessage::Binary(Bytes::new())).await.unwrap();
            }
            Ok(Some(Ok(WsMessage::Binary(b)))) => {
                return Some(RendezvousMessage::parse_from_bytes(&b).unwrap())
            }
            Ok(Some(Ok(_))) => {}
            Ok(other) => panic!("websocket ended: {other:?}"),
        }
    }
}

async fn ws_register(hbbs: &Hbbs, id: &str, real_ip: &str) -> Ws {
    let mut ws = ws_connect(hbbs, real_ip).await;
    ws.send(WsMessage::Binary(register_pk(id).into())).await.unwrap();
    let res = ws_next(&mut ws, Duration::from_secs(5)).await.expect("RegisterPkResponse");
    assert_eq!(
        res.register_pk_response().result.enum_value(),
        Ok(register_pk_response::Result::OK)
    );
    ws
}

/// One operator request on the plain TCP port, as a client in normal mode sends it.
async fn operator_request(hbbs: &Hbbs, msg: RendezvousMessage) -> Option<RendezvousMessage> {
    let stream = TcpStream::connect(("127.0.0.1", hbbs.port)).await.unwrap();
    let mut framed = Framed::new(stream, BytesCodec::new());
    framed.send(Bytes::from(msg.write_to_bytes().unwrap())).await.unwrap();
    match tokio::time::timeout(Duration::from_secs(2), framed.next()).await {
        Ok(Some(Ok(b))) => Some(RendezvousMessage::parse_from_bytes(&b).unwrap()),
        _ => None,
    }
}

fn punch_hole_request(hbbs: &Hbbs, id: &str) -> RendezvousMessage {
    let mut msg = RendezvousMessage::new();
    msg.set_punch_hole_request(PunchHoleRequest {
        id: id.to_owned(),
        licence_key: hbbs.key.clone(),
        ..Default::default()
    });
    msg
}

#[tokio::test]
async fn websocket_registration_receives_operator_requests() {
    let hbbs = start_hbbs().await;
    let mut peer = ws_register(&hbbs, "wspeer01", "203.0.113.5").await;

    let res = operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer01")).await;
    assert!(res.is_none(), "operator got {res:?} instead of the peer being asked");
    let got = ws_next(&mut peer, Duration::from_secs(5)).await.expect("PunchHole");
    assert!(got.has_punch_hole(), "peer got {got:?}");
    assert_eq!(
        got.punch_hole().nat_type.enum_value(),
        Ok(NatType::SYMMETRIC),
        "ALWAYS_USE_RELAY forces relay"
    );

    let mut relay = RendezvousMessage::new();
    relay.set_request_relay(RequestRelay {
        id: "wspeer01".to_owned(),
        uuid: "e4c181d0-41c7-4ae6-8ef0-36581b6b2b12".to_owned(),
        relay_server: "relay.invalid:21117".to_owned(),
        ..Default::default()
    });
    operator_request(&hbbs, relay).await;
    let got = ws_next(&mut peer, Duration::from_secs(5)).await.expect("RequestRelay");
    assert!(got.has_request_relay(), "peer got {got:?}");
}

#[tokio::test]
async fn fetch_local_addr_goes_over_the_registration_connection() {
    // hbbs asks for local addresses only when both sides show the same address. The listener
    // is dual-stack, so the operator on 127.0.0.1 shows as ::ffff:127.0.0.1; a proxy sending
    // that form makes the peer look like it is on the operator's network.
    let hbbs = start_hbbs().await;
    let mut peer = ws_register(&hbbs, "wspeer02", "::ffff:127.0.0.1").await;
    operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer02")).await;
    let got = ws_next(&mut peer, Duration::from_secs(5)).await.expect("FetchLocalAddr");
    assert!(got.has_fetch_local_addr(), "peer got {got:?}");
}

#[tokio::test]
async fn ipv4_proxy_address_never_matches_the_operator_so_relay_is_used() {
    // nginx sends X-Real-IP as plain IPv4 while operators show as IPv4-mapped IPv6, so a
    // WebSocket peer always gets PunchHole (relay, with ALWAYS_USE_RELAY), never a LAN attempt.
    let hbbs = start_hbbs().await;
    let mut peer = ws_register(&hbbs, "wspeer06", "127.0.0.1").await;
    operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer06")).await;
    let got = ws_next(&mut peer, Duration::from_secs(5)).await.expect("PunchHole");
    assert!(got.has_punch_hole(), "peer got {got:?}");
}

#[tokio::test]
async fn heartbeat_replies_keep_the_peer_online() {
    let hbbs = start_hbbs().await;
    let mut peer = ws_register(&hbbs, "wspeer03", "203.0.113.5").await;
    // Past the 30 s registration timeout with only heartbeat replies, as a confirmed client.
    assert!(ws_next(&mut peer, Duration::from_secs(35)).await.is_none());
    let res = operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer03")).await;
    assert!(res.is_none(), "operator got {res:?} instead of the peer being asked");
    let got = ws_next(&mut peer, Duration::from_secs(5)).await.expect("PunchHole");
    assert!(got.has_punch_hole());
}

#[tokio::test]
async fn silent_peer_goes_offline() {
    let hbbs = start_hbbs().await;
    let mut peer = ws_register(&hbbs, "wspeer04", "203.0.113.5").await;
    // Read without answering heartbeats; garbage must not count as a sign of life either.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(35);
    while tokio::time::Instant::now() < deadline {
        peer.send(WsMessage::Binary(Bytes::from_static(b"\xff\xff\xff"))).await.ok();
        let _ = tokio::time::timeout(Duration::from_secs(5), peer.next()).await;
    }
    let res = operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer04"))
        .await
        .expect("PunchHoleResponse");
    assert_eq!(
        res.punch_hole_response().failure.enum_value(),
        Ok(punch_hole_response::Failure::OFFLINE)
    );
}

#[tokio::test]
async fn newer_registration_wins_and_closing_takes_the_peer_offline() {
    let hbbs = start_hbbs().await;
    let old = ws_register(&hbbs, "wspeer05", "203.0.113.5").await;
    let mut new = ws_register(&hbbs, "wspeer05", "203.0.113.5").await;

    // The old connection closing must not unbind the newer one.
    drop(old);
    tokio::time::sleep(Duration::from_millis(300)).await;
    operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer05")).await;
    let got = ws_next(&mut new, Duration::from_secs(5)).await.expect("PunchHole");
    assert!(got.has_punch_hole());

    new.close(None).await.ok();
    drop(new);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let res = operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer05"))
        .await
        .expect("PunchHoleResponse");
    assert_eq!(
        res.punch_hole_response().failure.enum_value(),
        Ok(punch_hole_response::Failure::OFFLINE)
    );
}

#[tokio::test]
async fn plain_tcp_port_still_refuses_register_pk() {
    let hbbs = start_hbbs().await;
    let mut msg = RendezvousMessage::new();
    msg.merge_from_bytes(&register_pk("tcppeer1")).unwrap();
    let res = operator_request(&hbbs, msg).await.expect("RegisterPkResponse");
    assert_eq!(
        res.register_pk_response().result.enum_value(),
        Ok(register_pk_response::Result::NOT_SUPPORT)
    );
}

#[tokio::test]
async fn a_late_register_pk_on_the_old_connection_does_not_take_the_peer_back() {
    let hbbs = start_hbbs().await;
    let mut old = ws_register(&hbbs, "wspeer07", "203.0.113.5").await;
    let mut new = ws_register(&hbbs, "wspeer07", "203.0.113.5").await;

    old.send(WsMessage::Binary(register_pk("wspeer07").into())).await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match old.next().await {
                Some(Ok(WsMessage::Binary(b))) if b.is_empty() => {}
                Some(Ok(WsMessage::Binary(b))) => {
                    panic!("old connection got {:?}", RendezvousMessage::parse_from_bytes(&b))
                }
                Some(Ok(_)) => {}
                _ => return,
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "hbbs closes the connection that lost the registration");

    operator_request(&hbbs, punch_hole_request(&hbbs, "wspeer07")).await;
    let got = ws_next(&mut new, Duration::from_secs(5)).await.expect("PunchHole");
    assert!(got.has_punch_hole());
}
