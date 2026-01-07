use rustls::server;
use tokio::net::TcpStream;
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> io::Result<()> {
    clearscreen::clear().expect("Failed to clear screen");
    let mut stream = TcpStream::connect("127.0.0.1:8081").await?;
    let (reader, mut writer) = stream.split();
    let mut buf_reader = BufReader::new(reader);
    //let mut server_buffer = String::new();
    let mut server_buffer = Vec::new();

    // Channel for handling user input asynchronously
    let (tx, mut rx) = mpsc::channel::<String>(1);

    // Spawn a task to read user input
    tokio::spawn(async move {
        let stdin = tokio::io::stdin();
        let mut stdin_reader = BufReader::new(stdin);
        let mut input_buffer = String::new();

        loop {
            input_buffer.clear();
            if stdin_reader.read_line(&mut input_buffer).await.is_err() {
                println!("Error reading input.");
                break;
            }

            let trimmed = input_buffer.trim().to_string();
            if tx.send(trimmed).await.is_err() {
                break; // Channel closed
            }
        }
    });

    loop {
        tokio::select! {
            // Read input from the user
            Some(input) = rx.recv() => {
                if input.is_empty() {
                    println!("Empty input. Exiting...");
                    break;
                }

                writer.write_all(input.as_bytes()).await?;
                writer.write_all(b"\n").await?; // Send newline for server processing
            }

            // Read server response
            result = buf_reader.read_until(b'\0', &mut server_buffer) => {
                match result {
                    Ok(0) => {
                        println!("Server closed the connection.");
                        break;
                    }
                    Ok(_) => {
                        let server_response = String::from_utf8(server_buffer.clone()).unwrap();
                        println!("Server response: {}", server_response);
                        server_buffer.clear(); // Clear buffer for next message
                    }
                    Err(e) => {
                        println!("Error reading from server: {}", e);
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}
