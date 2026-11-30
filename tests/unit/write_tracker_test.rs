use cambiumdb_server::store::write_tracker::WriteProfile;

#[test]
fn write_profile_normal_ne_hot() {
    assert_ne!(WriteProfile::Normal, WriteProfile::Hot);
}

#[test]
fn write_profile_eq_self() {
    assert_eq!(WriteProfile::Normal, WriteProfile::Normal);
    assert_eq!(WriteProfile::Hot, WriteProfile::Hot);
}
