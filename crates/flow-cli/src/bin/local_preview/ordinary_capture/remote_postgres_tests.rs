use super::*;
use std::{
    io::Write as _,
    net::{Shutdown, TcpListener},
    os::unix::net::UnixStream,
    path::PathBuf,
};

const INPUT: &str =
    "materialization:sha256:1111111111111111111111111111111111111111111111111111111111111111";
const OTHER: &str =
    "materialization:sha256:2222222222222222222222222222222222222222222222222222222222222222";

#[test]
fn destination_dsn_accepts_one_keyword_host_without_tls_or_options() {
    for dsn in [
        "host=db.internal port=6432 dbname=warehouse user=writer password=secret",
        "host=127.0.0.1 dbname=warehouse user=lookup",
        "host=/run/destination dbname=warehouse user=writer sslmode=disable",
    ] {
        assert!(Endpoint::parse(dsn).is_ok(), "{dsn}");
    }
    for dsn in [
        "postgres://writer@db.internal/warehouse",
        "host=a,b dbname=warehouse user=writer",
        "hostaddr=10.0.0.1 dbname=warehouse user=writer",
        "host=db dbname=warehouse user=writer options='-c search_path=evil'",
        "host=db dbname=warehouse user=writer sslmode=require",
        "host=db dbname=warehouse",
        "host=db user=writer",
        "host=db port=0 dbname=warehouse user=writer",
        "host=relative/dir dbname=warehouse user=writer",
        "",
    ] {
        assert!(Endpoint::parse(dsn).is_err(), "{dsn}");
    }
}

fn scope() -> ConsumptionScope {
    ConsumptionScope::new(
        "remote-test",
        LOCAL_ORDERS_INBOX,
        LOCAL_ORDERS_INBOX,
        &"a".repeat(32),
        NonZeroU64::MIN,
    )
    .unwrap()
}

fn writes() -> WriteSet {
    WriteSet::new(
        StableKey::new("remote-test").unwrap(),
        &[WriteScope::Resource(
            StableKey::new(LOCAL_ORDERS_INBOX).unwrap(),
        )],
    )
    .unwrap()
}

fn intent(input: &str) -> ProtectedConsumptionIntent {
    let scope = scope();
    ProtectedConsumptionIntent::for_staged_materialization(
        &scope,
        &scope.application_digest(input).unwrap(),
        &blob_digest(input.as_bytes()),
        input,
    )
    .unwrap()
}

struct Server {
    socket: PathBuf,
    port: u16,
    database: String,
}

impl Server {
    /// `RUSTFLOW_TEST_DESTINATION_POSTGRES` names a disposable superuser
    /// keyword DSN over a private Unix socket with local trust authentication.
    fn new() -> (Self, Client) {
        let dsn = env::var("RUSTFLOW_TEST_DESTINATION_POSTGRES").expect("disposable server DSN");
        let config: Config = dsn.parse().unwrap();
        let [Host::Unix(socket)] = config.get_hosts() else {
            panic!("expected a Unix socket fixture")
        };
        let socket = socket.clone();
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let mut admin = config.connect(NoTls).unwrap();
        let database = format!("rf_destination_{}", std::process::id());
        // Remove databases of earlier runs so their roles can be recreated.
        for row in admin
            .query(
                "SELECT datname::text FROM pg_database WHERE datname LIKE 'rf\\_destination\\_%'",
                &[],
            )
            .unwrap()
        {
            let old: String = row.get(0);
            admin
                .batch_execute(&format!("DROP DATABASE {old}"))
                .unwrap();
        }
        for statement in [
            format!("DROP DATABASE IF EXISTS {database}"),
            "DROP ROLE IF EXISTS rf_dest_writer, rf_dest_lookup, rf_dest_denied".into(),
            "CREATE ROLE rf_dest_writer LOGIN".into(),
            "CREATE ROLE rf_dest_lookup LOGIN".into(),
            "CREATE ROLE rf_dest_denied LOGIN".into(),
            format!("CREATE DATABASE {database}"),
            format!("GRANT CREATE ON DATABASE {database} TO rf_dest_writer"),
        ] {
            admin.batch_execute(&statement).unwrap();
        }
        let mut database_admin = config.clone();
        database_admin.dbname(&database);
        (
            Self {
                socket,
                port,
                database,
            },
            database_admin.connect(NoTls).unwrap(),
        )
    }

    fn unix(&self, role: &str) -> Endpoint {
        Endpoint::parse(&format!(
            "host={} port={} dbname={} user={role}",
            self.socket.display(),
            self.port,
            self.database
        ))
        .unwrap()
    }

    /// A TCP endpoint whose proxy forwards everything except the server's
    /// COMMIT completion, then drops the connection: the reply is lost after
    /// the destination transaction is durable.
    fn lossy_tcp(&self, role: &str) -> Endpoint {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let socket = self.socket.join(format!(".s.PGSQL.{}", self.port));
        thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(mut client) = client else { return };
                let mut server = UnixStream::connect(&socket).unwrap();
                let (mut upstream, mut downstream) =
                    (client.try_clone().unwrap(), server.try_clone().unwrap());
                thread::spawn(move || {
                    let _ = std::io::copy(&mut upstream, &mut downstream);
                });
                thread::spawn(move || {
                    loop {
                        let mut header = [0; 5];
                        if std::io::Read::read_exact(&mut server, &mut header).is_err() {
                            break;
                        }
                        let size = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
                        let mut body = vec![0; size.saturating_sub(4)];
                        if std::io::Read::read_exact(&mut server, &mut body).is_err()
                            || (header[0] == b'C' && body == b"COMMIT\0")
                        {
                            break;
                        }
                        if client.write_all(&header).is_err() || client.write_all(&body).is_err() {
                            break;
                        }
                    }
                    let _ = client.shutdown(Shutdown::Both);
                    let _ = server.shutdown(Shutdown::Both);
                });
            }
        });
        Endpoint::parse(&format!(
            "host=127.0.0.1 port={port} dbname={} user={role}",
            self.database
        ))
        .unwrap()
    }
}

fn effects(admin: &mut Client) -> (i64, i64) {
    {
        let row = admin
            .query_one(
                "SELECT (SELECT count(*) FROM rustflow_destination_v1.receipt),
                        (SELECT count(*) FROM rustflow_destination_v1.delivery)",
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1))
    }
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_DESTINATION_POSTGRES (disposable PostgreSQL 16 superuser socket)"]
fn lost_commit_reply_reattaches_by_operation_and_never_duplicates() {
    let (server, mut admin) = Server::new();
    let (scope, writes) = (scope(), writes());
    initialize(&server.unix("rf_dest_writer"), &scope, &writes).unwrap();
    // A target scope is bound once; a reused binding is refused.
    assert!(initialize(&server.unix("rf_dest_writer"), &scope, &writes).is_err());
    // Only the schema owner may provision; another role cannot adopt it.
    assert!(initialize(&server.unix("rf_dest_lookup"), &scope, &writes).is_err());
    admin
        .batch_execute(
            "GRANT USAGE ON SCHEMA rustflow_destination_v1 TO rf_dest_lookup;
             GRANT SELECT ON ALL TABLES IN SCHEMA rustflow_destination_v1 TO rf_dest_lookup;",
        )
        .unwrap();

    let original = intent(INPUT);
    let lookup = |role: &str| Lookup::new(Some(server.unix(role)), &scope, &writes);
    let mut lost = Destination::new(server.lossy_tcp("rf_dest_writer"), lookup("rf_dest_lookup"));
    assert!(lost.prepare_landings(vec![(INPUT.into(), b"exact landing".to_vec())]));
    // The destination committed, but the reply was dropped.
    assert_eq!(lost.apply_verified(&original, &writes), None);
    assert_eq!(effects(&mut admin), (1, 1));

    // Reattach by the stable operation token through the separate lookup role.
    let mut reader = lookup("rf_dest_lookup");
    let found = reader.lookup_original(&original, &writes).unwrap();
    assert!(original.matches_confirmation(&found));
    reader.verify_confirmation(&found).unwrap();

    // A second submission of the same operation is refused by the receipt
    // key and adds no effect.
    let mut direct = Destination::new(server.unix("rf_dest_writer"), lookup("rf_dest_lookup"));
    assert!(direct.prepare_landings(vec![(INPUT.into(), b"exact landing".to_vec())]));
    assert_eq!(direct.apply_verified(&original, &writes), None);
    assert_eq!(effects(&mut admin), (1, 1));

    // Lookup is impossible: unavailable, denied, or not a read-only role.
    assert_eq!(
        Lookup::new(None, &scope, &writes).lookup_original(&original, &writes),
        None
    );
    assert_eq!(
        lookup("rf_dest_denied").lookup_original(&original, &writes),
        None
    );
    assert_eq!(
        lookup("rf_dest_writer").lookup_original(&original, &writes),
        None
    );
    // Another operation in the same scope has no receipt; absence is not
    // proof of rollback, only no observation.
    assert_eq!(reader.lookup_original(&intent(OTHER), &writes), None);

    // Changed effect bytes no longer verify against the original receipt.
    admin
        .batch_execute("UPDATE rustflow_destination_v1.delivery SET body = 'changed'")
        .unwrap();
    assert_eq!(reader.lookup_original(&original, &writes), None);
    assert!(reader.verify_confirmation(&found).is_err());
    admin
        .batch_execute("UPDATE rustflow_destination_v1.delivery SET body = 'exact landing'")
        .unwrap();
    assert_eq!(reader.lookup_original(&original, &writes), Some(found));

    // An acknowledged delivery returns its confirmation once.
    let other = intent(OTHER);
    let mut next = Destination::new(server.unix("rf_dest_writer"), lookup("rf_dest_lookup"));
    assert!(next.prepare_landings(vec![(OTHER.into(), b"next landing".to_vec())]));
    let confirmed = next.apply_verified(&other, &writes).unwrap();
    next.verify_confirmation(&confirmed).unwrap();
    assert_eq!(effects(&mut admin), (2, 2));
}
