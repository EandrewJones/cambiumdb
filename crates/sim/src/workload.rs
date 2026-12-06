//! Seeded client workload: a fixed schedule of ops, generated up front.
use crate::faults::{clock_ms, Clock};
use crate::scheduler::SimConfig;
use bytes::Bytes;
use cambiumdb_core::types::{ClientTag, Instant, Op, OpId, Path, Requirement, Seq, Update};
use rand_chacha::rand_core::RngCore;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;

/// One scheduled client submission.
#[derive(Debug, Clone)]
pub struct Submission {
    pub at: Instant,
    pub tag: ClientTag,
    pub op: Op,
}

/// Each client's arrivals are spaced by random gaps of up to this long.
const MAX_GAP_US: u64 = 20_000;
/// Content above the owner's default inline threshold (16 KiB), so it goes to a blob.
const BLOB_MIN_BYTES: u64 = 16_385;

/// `cfg.ops` ops spread over `cfg.clients` clients. Tags are unique and equal the op's index.
///
/// - Each op updates one to three paths (a put, or one time in ten a delete), and a put
///   carries metadata one time in four and blob-sized content one time in fifty.
/// - Each updated path gets a requirement two times in three: `Absent`, `Exists`, or a
///   `VersionIs` drawn from the seqs so far, which is usually stale.
/// - One op in five records a read (a path and the seq it saw); the owner only logs it.
/// - One op in a hundred is malformed (no updates), to exercise admission rejection.
/// - One op in twenty is a duplicate: an exact copy, same `op_id`, of an earlier op.
/// - An op's id is stamped with its client's clock at the arrival time: true time plus that
///   client's fixed skew (see [`crate::faults::skew_ms`]).
pub fn generate(cfg: &SimConfig, rng: &mut ChaCha8Rng) -> Vec<Submission> {
    let clients = cfg.clients.max(1);
    let paths = cfg.paths.max(1);
    let mut next_at = vec![0u64; clients as usize];
    let mut out: Vec<Submission> = Vec::with_capacity(cfg.ops as usize);
    for i in 0..cfg.ops {
        let client = (i % clients) as usize;
        next_at[client] += rng.next_u64() % MAX_GAP_US;
        let at = Instant(next_at[client]);
        let tag = ClientTag(u64::from(i));
        if !out.is_empty() && rng.next_u64().is_multiple_of(20) {
            let earlier = out[(rng.next_u64() % out.len() as u64) as usize].op.clone();
            out.push(Submission {
                at,
                tag,
                op: earlier,
            });
            continue;
        }
        let mut requirements = BTreeMap::new();
        let mut updates = BTreeMap::new();
        for _ in 0..1 + rng.next_u64() % 3 {
            let path =
                Path::new(&format!("p/{}", rng.next_u64() % u64::from(paths))).expect("valid");
            match rng.next_u64() % 6 {
                0 => {
                    requirements.insert(path.clone(), Requirement::Absent);
                }
                1 => {
                    requirements.insert(path.clone(), Requirement::Exists);
                }
                2 | 3 => {
                    let v = Seq(rng.next_u64() % (u64::from(i) + 1));
                    requirements.insert(path.clone(), Requirement::VersionIs(v));
                }
                _ => {}
            }
            let update = if rng.next_u64().is_multiple_of(10) {
                Update::Delete
            } else {
                let len = if rng.next_u64().is_multiple_of(50) {
                    BLOB_MIN_BYTES + rng.next_u64() % 4_096
                } else {
                    1 + rng.next_u64() % 64
                };
                let mut content = vec![0u8; len as usize];
                rng.fill_bytes(&mut content);
                let mut metadata = BTreeMap::new();
                if rng.next_u64().is_multiple_of(4) {
                    metadata.insert("k".to_string(), format!("v{}", rng.next_u64() % 100));
                }
                Update::Put {
                    content: Bytes::from(content),
                    metadata,
                }
            };
            updates.insert(path, update);
        }
        let mut reads = BTreeMap::new();
        if rng.next_u64().is_multiple_of(5) {
            let path =
                Path::new(&format!("p/{}", rng.next_u64() % u64::from(paths))).expect("valid");
            reads.insert(path, Seq(rng.next_u64() % (u64::from(i) + 1)));
        }
        if rng.next_u64().is_multiple_of(100) {
            // Malformed: no updates. Admission must reject it and never log it.
            updates.clear();
        }
        let mut id = [0u8; 10];
        rng.fill_bytes(&mut id);
        out.push(Submission {
            at,
            tag,
            op: Op {
                op_id: OpId::new(
                    clock_ms(
                        cfg.seed,
                        Clock::Client(client as u32),
                        cfg.faults.clock_skew_ms,
                        at.0,
                    ),
                    id,
                ),
                origin: format!("client-{client}"),
                requirements,
                updates,
                reads,
            },
        });
    }
    out
}
