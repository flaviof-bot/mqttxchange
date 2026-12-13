#![allow(dead_code)] // Shared by separate wire-test binaries.
use mqttxchange::config::Snapshot;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

pub fn snapshot(source: &TcpListener, destination: &TcpListener) -> Snapshot {
    let dir = tempfile::tempdir().unwrap();
    let brokers = dir.path().join("brokers.yaml");
    let rules = dir.path().join("rules.yaml");
    let a = source.local_addr().unwrap().port();
    let b = destination.local_addr().unwrap().port();
    std::fs::write(&brokers, format!("brokers:\n- name: source\n  host: 127.0.0.1\n  port: {a}\n- name: destination\n  host: 127.0.0.1\n  port: {b}\n")).unwrap();
    std::fs::write(
        &rules,
        "rules:\n- in: source\n  out: destination\n  topic: test/#\n",
    )
    .unwrap();
    Snapshot::load(&brokers, &rules).unwrap()
}

pub async fn packet(socket: &mut TcpStream) -> (u8, Vec<u8>) {
    let header = socket.read_u8().await.unwrap();
    let mut length = 0;
    let mut multiplier = 1;
    for _ in 0..4 {
        let byte = socket.read_u8().await.unwrap();
        length += usize::from(byte & 127) * multiplier;
        if byte & 128 == 0 {
            let mut body = vec![0; length];
            socket.read_exact(&mut body).await.unwrap();
            return (header, body);
        }
        multiplier *= 128;
    }
    unreachable!("invalid remaining length");
}

pub async fn handshake(socket: &mut TcpStream, maximum: Option<u32>) -> Vec<u8> {
    let (header, connect) = packet(socket).await;
    assert_eq!(header, 0x10);
    if let Some(maximum) = maximum {
        let mut ack = vec![0x20, 8, 0, 0, 5, 0x27];
        ack.extend(maximum.to_be_bytes());
        socket.write_all(&ack).await.unwrap();
    } else {
        socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
    }
    connect
}

pub fn advertised_maximum(connect: &[u8]) -> Option<u32> {
    // Our CONNECT has a 10-byte variable header followed by its property length.
    assert_eq!(&connect[..7], &[0, 4, b'M', b'Q', b'T', b'T', 5]);
    let length = usize::from(connect[10]);
    assert!(length < 128);
    let mut properties = &connect[11..11 + length];
    while !properties.is_empty() {
        match properties[0] {
            0x27 => return Some(u32::from_be_bytes(properties[1..5].try_into().unwrap())),
            0x21 | 0x22 => properties = &properties[3..],
            0x11 => properties = &properties[5..],
            other => unreachable!("unexpected CONNECT property {other}"),
        }
    }
    None
}

pub async fn subscribe(socket: &mut TcpStream) {
    let (header, body) = packet(socket).await;
    assert_eq!(header, 0x82);
    socket
        .write_all(&[0x90, 4, body[0], body[1], 0, 2])
        .await
        .unwrap();
}

pub async fn publish(socket: &mut TcpStream, topic: &str, payload: &[u8]) {
    let mut body = Vec::new();
    body.extend(u16::try_from(topic.len()).unwrap().to_be_bytes());
    body.extend(topic.as_bytes());
    body.push(0); // no properties, QoS 0
    body.extend(payload);
    let mut frame = vec![0x30];
    let mut length = body.len();
    loop {
        let mut byte = u8::try_from(length % 128).unwrap();
        length /= 128;
        if length != 0 {
            byte |= 128;
        }
        frame.push(byte);
        if length == 0 {
            break;
        }
    }
    frame.extend(body);
    socket.write_all(&frame).await.unwrap();
}

pub fn decode_publish(body: &[u8]) -> (String, Vec<u8>) {
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    assert_eq!(body[2 + length], 0);
    (
        String::from_utf8(body[2..2 + length].to_vec()).unwrap(),
        body[3 + length..].to_vec(),
    )
}
