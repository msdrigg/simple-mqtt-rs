# simple-mqtt-rs

A small MQTT 3.1.1 client for Rust services that already have a Tokio event loop.
One task owns the connection. It can wait for a message, send a ping on a timer,
or stop, even if the broker has only sent half a packet.

## Why I wrote it

My previous implementation read from a 200-message stream supplied by Paho. The service already had its own shutdown signal and retry policy. I to be able to manage it's own lifecycle including startup/subscription/shutdown/socket control also.

One problem shows up when the broker is busy. If I restart a timeout after every received message, the timeout may never fire. The broker can send me a steady stream of data while it hears nothing from me. I need to send a keepalive on my own schedule.

That raises a second problem. What happens if the ping timer fires after I read the first three bytes of a packet? Tokio drops the losing future in `select!`. If that future owned those bytes, the next read would start in the middle of a frame.

Here the client owns the buffer. It peeks at the remaining length, waits for a complete frame, then consumes exactly that frame. The next `receive()` picks up where the previous one stopped. A test cancels the read at every byte boundary of a sample publication and checks the result.

## How to use in your own stuff

Add the Git dependency and enable a Tokio runtime in your application.

```toml
[dependencies]
mqtt-client = { git = "https://github.com/msdrigg/simple-mqtt-rs.git" }
tokio = { version = "1", features = ["macros", "rt", "time"] }
```

This example listens on a local broker for one minute. The ping timer keeps
its own deadline even when publications arrive continuously.

```rust,no_run
use mqtt_client::{MqttClient, MqttError, VariablePacket};
use tokio::time::{Duration, interval_at, Instant, sleep};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), MqttError> {
    let mut client = MqttClient::builder("127.0.0.1".into())
        .keep_alive(30)
        .build();
    client.connect().await?;
    client.subscribe(&["weather/+/temperature"]).await?;

    let period = client.keepalive_duration() / 2;
    let mut ping = interval_at(Instant::now() + period, period);
    let stop = sleep(Duration::from_secs(60));
    tokio::pin!(stop);
    loop {
        tokio::select! {
            _ = &mut stop => break,
            _ = ping.tick() => client.ping().await?,
            packet = client.receive() => {
                if let VariablePacket::PublishPacket(message) = packet? {
                    println!("{} ({} bytes)", message.topic_name(), message.payload().len());
                }
            }
        }
    }
    client.disconnect().await
}
```

## Tradeoffs

- **One owner.** The client uses `&mut self` for I/O. There is no background driver or application message queue. Slow handlers delay reads and pings. Move expensive work off the task and bound any queue you introduce.
- **Delivery.** Publications and subscriptions use QoS 0. A completed write gives no delivery guarantee. Sessions start clean. After reconnecting, subscribe again. A client with durable sessions and QoS 1 or 2 is a better fit if a missed message matters.
- **Subscription setup.** Pass all filters in one call. While waiting for the matching SUBACK, `subscribe()` discards other packets, including early publications.
- **Failure policy.** CONNECT waits up to ten seconds for CONNACK. Set your own deadlines for opening the socket, TLS, SUBACK, writes and ping responses. Only `receive()` supports resuming an interrupted read. After cancelling a write, open a fresh connection.
- **Packet sizes.** The incoming remaining-length limit is 512 KiB. The outgoing limit applies to the full encoded packet. A malformed length or oversized incoming frame closes the connection.
- **Transport.** The default is plain TCP on port 1883. For TLS, supply an `Arc<TlsConfig>` with a `native_tls::Certificate` trust root and set the broker's TLS port. Use the certificate's hostname. The extra root augments the platform trust store.

## Development

Run `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings`.
The integration test starts a loopback TCP listener on an ephemeral port
and exercises a complete session and a rejected reconnect. It needs no
external broker. Cargo registry publishing is disabled.
