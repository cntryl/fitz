//! A real writer that dies with its WAL unflushed.
//!
//! A clean shutdown checkpoints the memtables, so only a killed process leaves
//! a WAL backlog. The driver starts this writer from its own binary, sends it
//! rows, and kills it once the provider has acknowledged every commit.
use super::Campaign;
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, CloudWritePolicy, Engine, MemoryBudget, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::io::{Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

const GIB: usize = 1024 * 1024 * 1024;
const LEASE_TTL: Duration = Duration::from_secs(30);
/// A successor adds half the TTL as clock tolerance before it takes the lease.
const LEASE_EXPIRY: Duration = Duration::from_secs(46);

fn location(bucket: &str, endpoint: &str, prefix: &str) -> CloudStorageLocation {
    CloudStorageLocation::new(
        CloudProviderConfig::s3_compatible_static(bucket, endpoint, "admin", "easy-peasy"),
        prefix.to_owned(),
    )
}

impl Campaign {
    #[must_use]
    pub fn location(&self) -> CloudStorageLocation {
        location(&self.bucket, &self.endpoint, &self.prefix)
    }
}

/// The driver's side of the writer process.
pub struct BacklogWriter {
    child: Child,
    rows: ChildStdin,
    acknowledgements: ChildStdout,
}

impl BacklogWriter {
    /// Start `binary`, whose `main` calls [`run_backlog_writer`].
    ///
    /// # Panics
    /// Panics if the process cannot start.
    #[must_use]
    pub fn start(binary: &str, campaign: &Campaign) -> Self {
        let mut child = Command::new(binary)
            .args([&campaign.bucket, &campaign.endpoint, &campaign.prefix])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the backlog writer");
        Self {
            rows: child.stdin.take().expect("writer input"),
            acknowledgements: child.stdout.take().expect("writer output"),
            child,
        }
    }

    /// Commit `rows` in one transaction and wait until the provider has them.
    ///
    /// # Panics
    /// Panics if the writer stops or a row exceeds the frame format.
    pub fn commit(&mut self, rows: &[(Vec<u8>, Vec<u8>)]) {
        let mut frame = Vec::new();
        put_length(&mut frame, rows.len());
        for part in rows.iter().flat_map(|(key, value)| [key, value]) {
            put_length(&mut frame, part.len());
            frame.extend_from_slice(part);
        }
        self.rows.write_all(&frame).expect("send rows");
        self.acknowledgements
            .read_exact(&mut [0])
            .expect("the writer commits the rows");
    }

    /// Kill the writer and wait until a successor may take its lease.
    ///
    /// # Panics
    /// Panics if the process cannot be killed.
    pub fn crash(mut self) {
        self.child.kill().expect("kill the backlog writer");
        self.child.wait().expect("reap the backlog writer");
        std::thread::sleep(LEASE_EXPIRY);
    }
}

fn put_length(frame: &mut Vec<u8>, length: usize) {
    frame.extend_from_slice(&u32::try_from(length).expect("frame length").to_be_bytes());
}

fn read_length(input: &mut impl Read) -> usize {
    let mut length = [0; 4];
    input.read_exact(&mut length).expect("frame length");
    usize::try_from(u32::from_be_bytes(length)).expect("frame length")
}

fn read_part(input: &mut impl Read) -> Vec<u8> {
    let mut part = vec![0; read_length(input)];
    input.read_exact(&mut part).expect("frame part");
    part
}

/// Commit the rows from standard input until the driver kills this process.
///
/// Its limits are far above the backlog, so nothing is flushed on the way.
///
/// # Panics
/// Panics on invalid input or a storage failure.
pub fn run_backlog_writer() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [bucket, endpoint, prefix] = arguments.as_slice() else {
        panic!("usage: <bucket> <endpoint> <prefix>");
    };
    let cache = tempfile::tempdir().expect("private cache");
    let options = OpenOptions::cloud(cache.path(), location(bucket, endpoint, prefix))
        .memory_budget(MemoryBudget::Bytes(6 * GIB))
        .local_storage_budget(16 * 1024 * 1024 * 1024)
        .with_memtable_size_limit(GIB)
        .with_memtable_flush_threshold(GIB)
        .cloud_write_policy(CloudWritePolicy {
            eventual_flush_segment_gap: u64::MAX,
            ..CloudWritePolicy::default()
        })
        .lease_ttl(LEASE_TTL)
        .build()
        .expect("backlog writer options");
    let engine = Engine::open(options).expect("open the backlog writer");
    let family = engine
        .create_column_family("tenant_default")
        .expect("create the family");
    assert_eq!(family.id(), 1);
    let mut input = std::io::stdin().lock();
    let mut output = std::io::stdout().lock();
    loop {
        let rows = read_length(&mut input);
        let mut transaction = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin");
        for _ in 0..rows {
            let key = read_part(&mut input);
            let value = read_part(&mut input);
            transaction.put(key, value, None).expect("stage row");
        }
        transaction
            .commit(WriteOptions::cloud_strict())
            .expect("commit rows");
        output.write_all(&[1]).expect("acknowledge");
        output.flush().expect("acknowledge");
    }
}
