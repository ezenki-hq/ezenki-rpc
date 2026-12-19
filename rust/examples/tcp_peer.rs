use ezenki_rpc::{tcp::TcpTransport, CloseFrame, Session, SessionConfig};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let (session, mut incoming) = Session::initiate(
            Arc::new(TcpTransport::new(stream)),
            SessionConfig::default(),
        )
        .await?;
        let worker = tokio::spawn(async move {
            while let Ok(request) = incoming.recv().await {
                if !request.no_reply_or_streams() {
                    request
                        .reply([b"reply:".as_slice(), request.payload()].concat())
                        .await?;
                }
            }
            Ok::<(), ezenki_rpc::Error>(())
        });
        session.closed().await;
        worker.abort();
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    });
    let stream = TcpStream::connect(address).await?;
    let (client, _) = Session::initiate(
        Arc::new(TcpTransport::new(stream)),
        SessionConfig::default(),
    )
    .await?;
    let reply = client.call(b"hello".to_vec()).await?;
    println!("{}", String::from_utf8(reply)?);
    client
        .close(CloseFrame {
            code: 0,
            error: false,
            payload: vec![],
        })
        .await?;
    server.await??;
    Ok(())
}
