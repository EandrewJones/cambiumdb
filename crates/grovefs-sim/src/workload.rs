//! Seeded client workload: a fixed schedule of ops, generated up front.
use crate::scheduler::SimConfig;
use bytes::Bytes;
use grovefs_core::types::{ClientTag, Instant, Op, OpId, Path, Requirement, Seq, Update};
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

/// `cfg.ops` single-path puts spread over `cfg.clients` clients. Each client's arrivals are
/// spaced by random gaps of up to 2 ms. Tags are unique and equal the op's index.
pub fn generate(cfg: &SimConfig, rng: &mut ChaCha8Rng) -> Vec<Submission> {
    let clients = cfg.clients.max(1);
    let paths = cfg.paths.max(1);
    let mut next_at = vec![0u64; clients as usize];
    let mut out = Vec::with_capacity(cfg.ops as usize);
    for i in 0..cfg.ops {
        let client = (i % clients) as usize;
        next_at[client] += rng.next_u64() % 2_000;
        let path = Path::new(&format!("p/{}", rng.next_u64() % u64::from(paths))).expect("valid");
        let mut content = vec![0u8; 1 + (rng.next_u64() % 64) as usize];
        rng.fill_bytes(&mut content);
        let mut id = [0u8; 16];
        rng.fill_bytes(&mut id);
        let mut requirements = BTreeMap::new();
        match rng.next_u64() % 4 {
            0 => {
                requirements.insert(path.clone(), Requirement::Absent);
            }
            1 => {
                requirements.insert(path.clone(), Requirement::VersionIs(Seq(0)));
            }
            _ => {}
        }
        let updates = BTreeMap::from([(
            path,
            Update::Put {
                content: Bytes::from(content),
                metadata: BTreeMap::new(),
            },
        )]);
        out.push(Submission {
            at: Instant(next_at[client]),
            tag: ClientTag(u64::from(i)),
            op: Op {
                op_id: OpId(id),
                origin: format!("client-{client}"),
                requirements,
                updates,
                reads: BTreeMap::new(),
            },
        });
    }
    out
}
