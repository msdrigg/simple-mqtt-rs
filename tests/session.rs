use mqtt_client::{MqttClient, MqttError, VariablePacket};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn read_frame(stream: &mut TcpStream, kind: u8) -> Vec<u8> {
    assert_eq!(stream.read_u8().await.unwrap(), kind);
    let len = stream.read_u8().await.unwrap();
    assert!(len < 128, "Test packets use single-byte remaining lengths");
    let mut body = vec![0; len as usize];
    stream.read_exact(&mut body).await.unwrap();
    body
}

#[tokio::test]
async fn loopback_session() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let mut client = MqttClient::builder("127.0.0.1".into())
        .port(listener.local_addr().unwrap().port())
        .client_id("test")
        .build();
    let broker = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(
            read_frame(&mut socket, 0x10).await,
            b"\0\x04MQTT\x04\x02\0\x3c\0\x04test"
        );
        socket.write_all(&[0x20, 2, 0, 0]).await.unwrap();
        assert_eq!(read_frame(&mut socket, 0x82).await, b"\0\x01\0\x03a/b\0");
        // A stale SUBACK precedes the matching acknowledgement and a publication.
        socket
            .write_all(&[0x90, 3, 0, 2, 0x80, 0x90, 3, 0, 1, 0])
            .await
            .unwrap();
        socket.write_all(b"\x30\x07\0\x03a/bhi").await.unwrap();
        assert_eq!(read_frame(&mut socket, 0x30).await, b"\0\x03a/bok");
        assert!(read_frame(&mut socket, 0xc0).await.is_empty());
        socket.write_all(&[0xd0, 0]).await.unwrap();
        assert!(read_frame(&mut socket, 0xe0).await.is_empty());

        let (mut socket, _) = listener.accept().await.unwrap();
        read_frame(&mut socket, 0x10).await;
        socket.write_all(&[0x20, 2, 0, 5]).await.unwrap();
    };
    let session = async {
        client.connect().await.unwrap();
        client.subscribe(&["a/b"]).await.unwrap();
        let VariablePacket::PublishPacket(packet) = client.receive().await.unwrap() else {
            panic!("Expected PUBLISH");
        };
        assert_eq!(packet.payload(), b"hi");
        client.publish("a/b", b"ok").await.unwrap();
        client.ping().await.unwrap();
        assert!(matches!(
            client.receive().await,
            Ok(VariablePacket::PingrespPacket(_))
        ));
        assert!(matches!(
            client.reconnect().await,
            Err(MqttError::ConnectionRefused(_))
        ));
        assert!(matches!(
            client.ping().await,
            Err(MqttError::ConnectionError)
        ));
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(session, broker)
    })
    .await
    .unwrap();
}
