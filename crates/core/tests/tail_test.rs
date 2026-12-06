//! The shared log-tail reader: windowed, budgeted, in-order delivery of `log/<n>` slots.
use bytes::Bytes;
use cambiumdb_core::tail::TailReader;

fn b(n: usize) -> Bytes {
    Bytes::from(vec![7u8; n])
}

const BIG: u64 = 1 << 30;

#[test]
fn issues_only_next_until_first_arrival() {
    let mut t = TailReader::new(5);
    assert_eq!(t.issue(5, 8, BIG), vec![5]);
    // Nothing more until a size is known, however large the window.
    assert_eq!(t.issue(5, 8, BIG), Vec::<u64>::new());
    t.arrived(5, 5, BIG, Some(b(10)));
    assert_eq!(t.take(5), Some(b(10)));
    assert_eq!(t.issue(6, 3, BIG), vec![6, 7, 8]);
}

#[test]
fn window_caps_outstanding() {
    let mut t = TailReader::new(1);
    t.issue(1, 2, BIG);
    t.arrived(1, 1, BIG, Some(b(4)));
    assert_eq!(t.take(1), Some(b(4)));
    assert_eq!(t.issue(2, 2, BIG), vec![2, 3]);
    assert_eq!(t.issue(2, 2, BIG), Vec::<u64>::new());
    // A window of 0 behaves as 1.
    let mut z = TailReader::new(1);
    assert_eq!(z.issue(1, 0, BIG), vec![1]);
    assert_eq!(z.issue(1, 0, BIG), Vec::<u64>::new());
}

#[test]
fn out_of_order_buffered_and_taken_in_order() {
    let mut t = TailReader::new(1);
    t.issue(1, 3, BIG);
    t.arrived(1, 1, BIG, Some(b(1)));
    assert_eq!(t.take(1), Some(b(1)));
    assert_eq!(t.issue(2, 3, BIG), vec![2, 3, 4]);
    t.arrived(4, 2, BIG, Some(b(4)));
    t.arrived(3, 2, BIG, Some(b(3)));
    assert_eq!(t.take(2), None);
    t.arrived(2, 2, BIG, Some(b(2)));
    assert_eq!(t.take(2), Some(b(2)));
    assert_eq!(t.take(3), Some(b(3)));
    assert_eq!(t.take(4), Some(b(4)));
    assert_eq!(t.take(5), None);
}

#[test]
fn none_ends_log() {
    let mut t = TailReader::new(1);
    t.issue(1, 3, BIG);
    t.arrived(1, 1, BIG, Some(b(1)));
    assert_eq!(t.take(1), Some(b(1)));
    t.issue(2, 3, BIG);
    t.arrived(4, 2, BIG, Some(b(4)));
    t.arrived(3, 2, BIG, None);
    // The buffered slot above the end is dropped, and nothing at or above it is issued.
    assert_eq!(t.take(4), None);
    assert_eq!(t.issue(2, 3, BIG), Vec::<u64>::new());
    assert_eq!(t.ended_at(2), None);
    t.arrived(2, 2, BIG, Some(b(2)));
    assert_eq!(t.take(2), Some(b(2)));
    assert_eq!(t.ended_at(3), Some(3));
    assert_eq!(t.ended_at(2), None);
}

#[test]
fn budget_forces_refetch() {
    let mut t = TailReader::new(1);
    t.issue(1, 3, 130);
    t.arrived(1, 1, 130, Some(b(40)));
    assert_eq!(t.take(1), Some(b(40)));
    // Three Gets reserve 3 * 40 = 120 <= 130.
    assert_eq!(t.issue(2, 3, 130), vec![2, 3, 4]);
    t.arrived(3, 2, 130, Some(b(70)));
    // Buffered 70 + 70 > 130: slot 4 is dropped to be fetched again.
    t.arrived(4, 2, 130, Some(b(70)));
    assert_eq!(t.take(4), None);
    // Next-replay is exempt from the budget.
    t.arrived(2, 2, 130, Some(b(200)));
    assert_eq!(t.take(2), Some(b(200)));
    assert_eq!(t.take(3), Some(b(70)));
    // The refetch goes ahead of new slots; 5 would reserve 2 * 70 > 130.
    assert_eq!(t.issue(4, 3, 130), vec![4]);
    t.arrived(4, 4, 130, Some(b(70)));
    assert_eq!(t.take(4), Some(b(70)));
}
