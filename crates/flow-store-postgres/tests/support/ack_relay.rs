use std::{
    io,
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

pub const FIXTURE_LIMIT: Duration = Duration::from_secs(10);

/// One cleartext loopback connection in a disposable fixture. Forward client
/// requests unchanged; the test controls what happens to the backend replies.
pub fn relay(
    listener: TcpListener,
    address: SocketAddr,
    replies: impl FnOnce(&mut TcpStream, &mut TcpStream) -> io::Result<()>,
) {
    assert!(address.ip().is_loopback() && listener.local_addr().unwrap().ip().is_loopback());
    listener.set_nonblocking(true).unwrap();
    let until = Instant::now() + FIXTURE_LIMIT;
    let mut caller = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("fixture accept: {e}"),
        }
    };
    let mut server = TcpStream::connect_timeout(&address, FIXTURE_LIMIT).unwrap();
    for socket in [&caller, &server] {
        socket.set_nodelay(true).unwrap();
        socket.set_read_timeout(Some(FIXTURE_LIMIT)).unwrap();
        socket.set_write_timeout(Some(FIXTURE_LIMIT)).unwrap();
    }
    let mut requests = caller.try_clone().unwrap();
    let mut upstream = server.try_clone().unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            let _ = io::copy(&mut requests, &mut upstream);
            let _ = upstream.shutdown(Shutdown::Both);
        });
        let result = replies(&mut server, &mut caller);
        let _ = caller.shutdown(Shutdown::Both);
        let _ = server.shutdown(Shutdown::Both);
        result.unwrap();
    });
}
