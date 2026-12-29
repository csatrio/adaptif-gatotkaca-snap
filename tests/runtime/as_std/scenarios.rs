// Included twice by `as_std.rs`: once with the sockets of the standard library and once with ours. Each step writes down what it saw. Taken over from
// `adaptif-gatotkaca-iouring`, whose sockets have the same shape.
//
// `new!` makes a socket, `wait!` one that can wait for it, `adopt!` takes one of the standard library, `get!` reads and `put!` writes: see there.

async fn tcp_talk(handle: Handle<'_>, log: &mut Log) -> Test {
    let listener = new!(handle, TcpListener::bind("127.0.0.1:0"))?;
    let address = listener.local_addr()?;
    let client = wait!(handle, TcpStream::connect(address))?;
    let (server, peer) = wait!(listener.accept())?;
    log.note("addresses", (peer == client.local_addr()?, client.peer_addr()? == address, server.local_addr()? == address));
    log.told("write", put!(client.write(b"hello world")));
    log.told("peek", get!(server.peek(5)));
    log.told("read less than there is", get!(server.read(5)));
    log.told("read more than there is", get!(server.read(64)));
    log.told("write nothing", put!(client.write(b"")));
    log.told("write in pieces", put_all!(client.write_vectored([b"ab", b"", b"cdef"])));
    log.told("read in pieces", get_all!(server.read_vectored([1, 3, 0, 5, 7])));
    log.told("write all", put!(client.write_all(b"0123456789")));
    log.told("read exactly", get!(server.read_exact(4)));
    client.shutdown(Shutdown::Write)?;
    log.told("read exactly past the end", get!(server.read_exact(8)));
    log.told("at the end", get!(server.read(8)));
    log.told("still at the end", get!(server.read(8)));
    log.told("peek at the end", get!(server.peek(8)));
    log.told("write the other way", put!(server.write(b"back")));
    client.shutdown(Shutdown::Read)?;
    log.told("what was there is still read", get!(client.read(8)));
    log.told("then it ends", get!(client.read(8)));
    log.told("write after the end", put!(client.write(b"x")));
    log.told("shut down twice", client.shutdown(Shutdown::Write));
    drop(server);
    log.told("shut down when the peer is gone", client.shutdown(Shutdown::Both));
    log.note("errors", (client.take_error()?.is_none(), listener.take_error()?.is_none()));
    Ok(())
}

async fn tcp_options(handle: Handle<'_>, log: &mut Log) -> Test {
    let listener = new!(handle, TcpListener::bind("127.0.0.1:0"))?;
    let client = wait!(handle, TcpStream::connect(listener.local_addr()?))?;
    log.note("defaults", (client.nodelay()?, client.ttl()?, listener.ttl()?, client.read_timeout()?, client.write_timeout()?));
    client.set_nodelay(true)?;
    client.set_ttl(17)?;
    listener.set_ttl(18)?;
    client.set_quickack(false)?;
    log.note("set", (client.nodelay()?, client.ttl()?, listener.ttl()?, client.quickack()?));
    log.told("a ttl that cannot be", client.set_ttl(1000));
    for limit in [None, Some(Duration::ZERO), Some(Duration::from_nanos(1)), Some(Duration::from_millis(1234)), Some(Duration::MAX), None] {
        log.told("a limit", client.set_read_timeout(limit));
        log.told("a limit", client.set_write_timeout(limit));
        log.note("is", (client.read_timeout()?, client.write_timeout()?));
    }
    let shown = format!("{client:?} {listener:?}");
    log.note("shown", shown.chars().filter(|c| !c.is_ascii_digit()).collect::<String>());
    Ok(())
}

async fn tcp_refusals(handle: Handle<'_>, log: &mut Log) -> Test {
    let listener = new!(handle, TcpListener::bind("127.0.0.1:0"))?;
    let address = listener.local_addr()?;
    let nobody = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let unreachable: [SocketAddr; 2] = ["[::1]:1".parse()?, "255.255.255.255:1".parse()?];
    log.told("in use", new!(handle, TcpListener::bind(address)));
    log.told("not ours", new!(handle, TcpListener::bind("192.0.2.1:0")));
    log.told("nobody listens", wait!(handle, TcpStream::connect(nobody)));
    log.told("the second does", wait!(handle, TcpStream::connect(&[nobody, address][..])).map(|s| s.peer_addr().ok() == Some(address)));
    log.told("the last error counts", wait!(handle, TcpStream::connect(&unreachable[..])));
    log.told("no address", wait!(handle, TcpStream::connect(&[][..] as &[SocketAddr])));
    log.told("no address to bind", new!(handle, TcpListener::bind(&[][..] as &[SocketAddr])));
    log.told("no port", wait!(handle, TcpStream::connect("127.0.0.1")));
    log.told("a limit of zero", wait!(handle, TcpStream::connect_timeout(&nobody, Duration::ZERO)));
    log.told("nobody, with a limit", wait!(handle, TcpStream::connect_timeout(&nobody, Duration::from_secs(5))));
    log.told("somebody, with a limit", wait!(handle, TcpStream::connect_timeout(&address, Duration::from_secs(5))).map(|_| ()));
    let few = adopt!(handle, TcpListener, listen_tcp("127.0.0.1:0".parse()?, &SocketOptions::new(), Some(0))?)?;
    let _first = wait!(handle, TcpStream::connect(few.local_addr()?))?;
    let start = Instant::now();
    log.told("no answer in time", wait!(handle, TcpStream::connect_timeout(&few.local_addr()?, ms(70))).map(drop));
    log.note("it took its time", (start.elapsed() >= ms(60), start.elapsed() < ms(700)));
    let unread = wait!(handle, TcpStream::connect(address))?;
    // Skips those that were connected above.
    let server = loop {
        let (server, peer) = wait!(listener.accept())?;
        if peer == unread.local_addr()? {
            break server;
        }
    };
    put!(unread.write_all(b"never read"))?;
    log.told("wait for it", get!(server.peek(1)));
    drop(server);
    log.told("the peer closed with bytes unread", get!(unread.read(8)));
    log.told("told once", get!(unread.read(8)));
    log.told("write to it", put!(unread.write(b"x")));
    Ok(())
}

async fn tcp_limits(handle: Handle<'_>, log: &mut Log) -> Test {
    let listener = new!(handle, TcpListener::bind("127.0.0.1:0"))?;
    let client = wait!(handle, TcpStream::connect(listener.local_addr()?))?;
    let (server, _) = wait!(listener.accept())?;
    let limit = Duration::from_millis(60);
    server.set_read_timeout(Some(limit))?;
    let start = Instant::now();
    log.told("nothing comes", get!(server.read(8)));
    log.told("nothing to peek at", get!(server.peek(8)));
    log.note("it took its time", (start.elapsed() >= limit * 2 - ms(10), start.elapsed() < limit * 10));
    log.told("a connection within none", get!(server.read_exact(8)));
    put!(client.write_all(b"abc"))?;
    log.told("a part, then nothing", get!(server.read_exact(8)).map(drop));
    put!(client.write_all(b"abc"))?;
    log.told("something is there", get!(server.read(8)));
    let again = server.try_clone()?;
    log.told("a clone has the limit", get!(again.read(8)));
    again.set_read_timeout(None)?;
    log.note("and changes it", server.read_timeout()?);
    let late = later(&client, ms(100), b"late")?;
    log.told("without a limit it comes", get!(server.read(8)));
    join(late)??;
    client.set_write_timeout(Some(limit))?;
    let much = vec![7; 64 << 20];
    let mut taken = put!(client.write(&much[..]))?;
    // There a blocking write goes on until its time is over; ours takes what fits. Both tell how much that was.
    log.note("a part was taken", (taken > 0, taken < much.len()));
    // The kernel can go on to move bytes to the buffer of the peer, and then a little more fits.
    let full = loop {
        match put!(client.write(&much[..])) {
            Ok(n) => taken += n,
            Err(error) => break error,
        }
    };
    log.told("no more fits", Err::<(), _>(full));
    server.set_read_timeout(Some(ms(500)))?;
    let mut came = 0;
    while let Ok(chunk) = get!(server.read(1 << 20)) {
        assert!(chunk.0 > 0 && chunk.1.iter().all(|&byte| byte == 7));
        came += chunk.0;
    }
    log.note("what was taken came", came == taken);
    log.told("not all of it", put!(client.write_all(&much[..])));
    Ok(())
}

async fn tcp_non_blocking(handle: Handle<'_>, log: &mut Log) -> Test {
    let listener = new!(handle, TcpListener::bind("127.0.0.1:0"))?;
    listener.set_nonblocking(true)?;
    log.told("nobody comes", wait!(listener.accept()));
    let client = wait!(handle, TcpStream::connect(listener.local_addr()?))?;
    let (server, peer) = wait!(listener.accept())?;
    log.note("the peer", peer == client.local_addr()?);
    let again = server.try_clone()?;
    again.set_nonblocking(true)?;
    server.set_read_timeout(Some(Duration::from_secs(5)))?;
    let start = Instant::now();
    log.told("nothing comes", get!(server.read(8)));
    log.told("nor through the clone", get!(again.peek(8)));
    log.told("nor in pieces", get_all!(server.read_vectored([3, 3])));
    put!(client.write_all(b"abc"))?;
    log.told("something is there", get!(server.read(8)));
    let much = vec![7; 64 << 20];
    let taken = put!(server.write(&much[..]))?;
    log.note("a part was taken", (taken > 0, taken < much.len()));
    let full = loop {
        if let Err(error) = put!(server.write(&much[..])) {
            break error;
        }
    };
    log.told("no more fits, soon", Err::<(), _>(full));
    log.note("nothing waited", start.elapsed() < Duration::from_secs(4));
    server.set_nonblocking(false)?;
    server.set_read_timeout(Some(ms(20)))?;
    log.told("it waits again", get!(again.read(8)));
    Ok(())
}

async fn udp(handle: Handle<'_>, log: &mut Log) -> Test {
    let (a, b) = (new!(handle, UdpSocket::bind("127.0.0.1:0"))?, new!(handle, UdpSocket::bind("127.0.0.1:0"))?);
    let (from_a, from_b) = (a.local_addr()?, b.local_addr()?);
    log.told("no peer", a.peer_addr());
    log.told("send without a peer", put!(a.send(b"x")));
    log.told("send", put!(a.send_to(b"hello", from_b)));
    log.told("peek", get!(b.peek(3)));
    log.told("peek with the address", get!(b.peek_from(16)).map(|((n, from), bytes)| (n, from == from_a, bytes)));
    log.told("receive with the address", get!(b.recv_from(16)).map(|((n, from), bytes)| (n, from == from_a, bytes)));
    put!(a.send_to(b"a long message", from_b))?;
    put!(a.send_to(b"", from_b))?;
    put!(a.send_to(b"next", &[from_b, "192.0.2.1:9".parse()?][..]))?;
    log.told("the rest is lost", get!(b.recv(6)));
    log.told("an empty one", get!(b.recv_from(6)).map(|((n, from), bytes)| (n, from == from_a, bytes)));
    log.told("the first address counts", get!(b.recv(6)));
    log.told("no address", put!(a.send_to(b"x", &[][..] as &[SocketAddr])));
    log.told("a bad address", put!(a.send_to(b"x", "nowhere")));
    log.told("another family", put!(a.send_to(b"x", "[::1]:9")));
    log.told("too long", put!(a.send_to(&[0; 70_000][..], from_b)));
    log.told("no broadcast unless asked for", put!(a.send_to(b"x", "255.255.255.255:9")));
    a.set_broadcast(true)?;
    log.note("asked for", a.broadcast()?);
    b.connect(from_a)?;
    log.note("the peer", b.peer_addr()? == from_a);
    log.told("send to the peer", put!(b.send(b"to a")));
    log.told("and an address", get!(a.recv_from(16)).map(|((n, from), bytes)| (n, from == from_b, bytes)));
    let stranger = new!(handle, UdpSocket::bind("127.0.0.1:0"))?;
    put!(stranger.send_to(b"psst", from_b))?;
    b.set_read_timeout(Some(ms(40)))?;
    log.told("strangers are not heard", get!(b.recv(16)));
    log.told("nor with the address", get!(b.recv_from(16)).map(|(_, bytes)| bytes));
    b.set_nonblocking(true)?;
    log.told("nor without waiting", get!(b.recv_from(16)).map(|(_, bytes)| bytes));
    drop(a);
    b.set_nonblocking(false)?;
    log.told("all is quiet", get!(b.recv(16)));
    b.set_read_timeout(None)?;
    log.told("nobody is there", put!(b.send(b"x")));
    log.told("which the next call tells", get!(b.recv(16)));
    Ok(())
}

async fn udp_options(handle: Handle<'_>, log: &mut Log) -> Test {
    let (v4, v6) = (new!(handle, UdpSocket::bind("0.0.0.0:0"))?, new!(handle, UdpSocket::bind("[::]:0"))?);
    log.note("defaults", (v4.multicast_loop_v4()?, v4.multicast_ttl_v4()?, v6.multicast_loop_v6()?, v4.ttl()?, v4.broadcast()?));
    v4.set_multicast_loop_v4(false)?;
    v4.set_multicast_ttl_v4(9)?;
    v6.set_multicast_loop_v6(false)?;
    v4.set_ttl(33)?;
    log.note("set", (v4.multicast_loop_v4()?, v4.multicast_ttl_v4()?, v6.multicast_loop_v6()?, v4.ttl()?));
    log.told("a ttl that cannot be", v4.set_multicast_ttl_v4(256));
    let (group, any) = (Ipv4Addr::new(239, 1, 2, 3), Ipv4Addr::LOCALHOST);
    log.told("join", v4.join_multicast_v4(&group, &any));
    log.told("twice", v4.join_multicast_v4(&group, &any));
    log.told("leave", v4.leave_multicast_v4(&group, &any));
    log.told("twice", v4.leave_multicast_v4(&group, &any));
    log.told("no group", v6.join_multicast_v6(&Ipv6Addr::LOCALHOST, 0));
    log.told("not joined", v6.leave_multicast_v6(&"ff02::123".parse()?, 1));
    log.told("in use", new!(handle, UdpSocket::bind(v4.local_addr()?)));
    log.told("no address to bind", new!(handle, UdpSocket::bind(&[][..] as &[SocketAddr])).map(drop));
    Ok(())
}

async fn unix_streams(handle: Handle<'_>, log: &mut Log) -> Test {
    let place = Place::new("stream")?;
    let path = place.at("s");
    log.told("nothing is there", wait!(handle, UnixStream::connect(&path)));
    let listener = new!(handle, UnixListener::bind(&path))?;
    log.told("in use", new!(handle, UnixListener::bind(&path)));
    log.told("too long", new!(handle, UnixListener::bind("x".repeat(108))));
    log.told("a NUL within the place", new!(handle, UnixListener::bind("a\0b")));
    log.told("no place", new!(handle, UnixListener::bind("")).and_then(|any| Ok(any.local_addr()?.is_unnamed())));
    log.told("too long to connect to", wait!(handle, UnixStream::connect("x".repeat(108))));
    log.told("a NUL within", wait!(handle, UnixStream::connect("a\0b")));
    log.told("no name", wait!(handle, UnixStream::connect("")));
    let client = wait!(handle, UnixStream::connect(&path))?;
    let (server, peer) = wait!(listener.accept())?;
    log.note("the peer has no name", (peer.is_unnamed(), client.local_addr()?.is_unnamed()));
    log.note("the listener has", (client.peer_addr()?.as_pathname() == Some(&path), listener.local_addr()?.as_pathname() == Some(&path)));
    log.told("write", put!(client.write(b"hello")));
    log.told("read", get!(server.read(3)));
    log.told("write in pieces", put_all!(client.write_vectored([b"ab", b"cd"])));
    log.told("read in pieces", get_all!(server.read_vectored([4, 4])));
    server.set_read_timeout(Some(ms(30)))?;
    log.told("nothing comes", get!(server.read(3)));
    server.set_nonblocking(true)?;
    log.told("nothing is there", get!(server.read(3)));
    server.set_nonblocking(false)?;
    client.set_write_timeout(Some(ms(40)))?;
    let much = vec![7; 8 << 20];
    let taken = put!(client.write(&much[..]))?;
    log.note("a part was taken", taken);
    log.told("no more fits", put!(client.write(&much[..])));
    client.shutdown(Shutdown::Write)?;
    log.told("all that was taken comes", get_to_end!(server).map(|(n, bytes)| (n == taken, bytes.len() == taken)));
    drop(client);
    log.told("write to nobody", put!(server.write(b"x")));
    let path_only = std::os::unix::net::SocketAddr::from_abstract_name(place.name("abstract"))?;
    let listener = new!(handle, UnixListener::bind_addr(&path_only))?;
    let client = wait!(handle, UnixStream::connect_addr(&path_only))?;
    log.note("an abstract name", client.peer_addr()?.as_abstract_name() == path_only.as_abstract_name());
    log.told("comes", wait!(listener.accept()).map(|(_, peer)| peer.is_unnamed()));
    listener.set_nonblocking(true)?;
    log.told("nobody comes", wait!(listener.accept()));
    let (one, other) = new!(handle, UnixStream::pair())?;
    put!(one.write_all(b"pair"))?;
    log.told("a pair", get!(other.read(8)));
    put!(one.write_all(b"unread"))?;
    drop(other);
    log.told("the peer closed with bytes unread", get!(one.read(8)));
    log.told("and then", get!(one.read(8)));
    let shown = format!("{one:?} {listener:?} {client:?}");
    log.note("shown", shown.chars().filter(|c| !c.is_ascii_digit()).collect::<String>());
    let path = place.at("few");
    let few = listen_unix(&std::os::unix::net::SocketAddr::from_pathname(&path)?, &SocketOptions::new(), Some(0))?;
    let few = adopt!(handle, UnixListener, few)?;
    let _first = wait!(handle, UnixStream::connect(&path))?;
    let taker = std::os::fd::AsFd::as_fd(&few).try_clone_to_owned()?;
    let taker = std::thread::spawn(move || {
        std::thread::sleep(ms(60));
        std::os::unix::net::UnixListener::from(taker).accept().map(drop)
    });
    let start = Instant::now();
    log.told("the second waits", wait!(handle, UnixStream::connect(&path)).map(drop));
    log.note("so long", start.elapsed() >= ms(50));
    join(taker)??;
    Ok(())
}

async fn unix_datagrams(handle: Handle<'_>, log: &mut Log) -> Test {
    let place = Place::new("datagram")?;
    let (at_a, at_b) = (place.at("a"), place.at("b"));
    let (a, b) = (new!(handle, UnixDatagram::bind(&at_a))?, new!(handle, UnixDatagram::bind(&at_b))?);
    let nameless = new!(handle, UnixDatagram::unbound())?;
    log.told("in use", new!(handle, UnixDatagram::bind(&at_a)));
    log.told("send without a peer", put!(nameless.send(b"x")));
    log.told("nobody is there", put!(a.send_to(b"x", place.at("c"))));
    log.told("too long a path", put!(a.send_to(b"x", "x".repeat(108))));
    log.told("send", put!(a.send_to(b"hello", &at_b)));
    log.told("from a", get!(b.recv_from(16)).map(|((n, from), bytes)| (n, from.as_pathname() == Some(&at_a), bytes)));
    put!(nameless.send_to(b"who?", &at_b))?;
    log.told("from nobody", get!(b.recv_from(3)).map(|((n, from), bytes)| (n, from.is_unnamed(), bytes)));
    put!(a.send_to(b"", &at_b))?;
    log.told("an empty one", get!(b.recv_from(3)).map(|((n, from), bytes)| (n, from.as_pathname() == Some(&at_a), bytes)));
    nameless.connect(&at_b)?;
    log.note("the peer", nameless.peer_addr()?.as_pathname() == Some(&at_b));
    log.told("send to it", put!(nameless.send(b"to b")));
    log.told("receive", get!(b.recv(16)));
    b.set_read_timeout(Some(ms(30)))?;
    log.told("nothing comes", get!(b.recv(3)));
    log.told("nor with an address", get!(b.recv_from(3)).map(|(_, bytes)| bytes));
    nameless.set_nonblocking(true)?;
    let mut sent = 0;
    // A sender is also full with what it sent itself: so more of them, until a new one finds no room.
    let mut senders = Vec::new();
    let full = loop {
        let sender = new!(handle, UnixDatagram::unbound())?;
        sender.set_nonblocking(true)?;
        let before = sent;
        let error = loop {
            match put!(sender.send_to(b"x", &at_b)) {
                Ok(_) => sent += 1,
                Err(error) => break error,
            }
        };
        senders.push(sender);
        if sent == before {
            break error;
        }
    };
    log.note("until it is full", (sent, senders.len()));
    log.told("full", Err::<(), _>(full));
    log.told("for the connected one too", put!(nameless.send(b"x")));
    nameless.set_nonblocking(false)?;
    nameless.set_write_timeout(Some(ms(40)))?;
    a.set_write_timeout(Some(ms(40)))?;
    let start = Instant::now();
    log.told("no room in time", put!(nameless.send(b"x")));
    log.told("nor for one without a peer", put!(a.send_to(b"x", &at_b)));
    log.note("they waited", start.elapsed() >= ms(70));
    a.set_write_timeout(None)?;
    nameless.set_write_timeout(None)?;
    let reader = std::os::fd::AsFd::as_fd(&b).try_clone_to_owned()?;
    let reader = std::thread::spawn(move || {
        let b = std::os::unix::net::UnixDatagram::from(reader);
        for wait in [50, 50] {
            std::thread::sleep(ms(wait));
            b.recv(&mut [0])?;
        }
        io::Result::Ok(())
    });
    let start = Instant::now();
    log.told("room after a while", put!(a.send_to(b"y", &at_b)));
    log.told("and for the connected one", put!(nameless.send(b"y")));
    log.note("they waited", start.elapsed() >= ms(80));
    join(reader)??;
    let name = std::os::unix::net::SocketAddr::from_abstract_name(place.name("datagram"))?;
    let c = new!(handle, UnixDatagram::bind_addr(&name))?;
    log.told("to an abstract name", put!(a.send_to_addr(b"c", &name)));
    a.connect_addr(&name)?;
    log.told("or connected", put!(a.send(b"cc")));
    log.told("first", get!(c.recv(8)));
    log.told("second", get!(c.recv(8)));
    drop(c);
    log.told("gone", put!(a.send(b"cc")));
    let (one, other) = new!(handle, UnixDatagram::pair())?;
    put!(one.send(b"pair"))?;
    one.shutdown(Shutdown::Write)?;
    log.told("it said that it sends no more", put!(one.send(b"pair")));
    log.told("a pair", get!(other.recv(8)));
    Ok(())
}

/// All of them, with their names.
pub async fn all(handle: Handle<'_>) -> Test<Vec<String>> {
    let mut log = Log::default();
    macro_rules! run {
        ($($name:ident)*) => {$(
            log.0.push(concat!("== ", stringify!($name)).to_owned());
            $name(handle, &mut log).await?;
        )*};
    }
    run!(tcp_talk tcp_options tcp_refusals tcp_limits tcp_non_blocking udp udp_options unix_streams unix_datagrams);
    Ok(log.0)
}
