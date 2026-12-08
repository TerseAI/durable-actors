use super::*;

#[test]
fn the_older_setting_still_chooses_between_huge_and_shared_pages() -> Result<()> {
    assert_eq!(GuestPages::from_settings(None, None)?, GuestPages::Shared);
    assert_eq!(
        GuestPages::from_settings(None, Some("0"))?,
        GuestPages::Shared
    );
    assert_eq!(
        GuestPages::from_settings(None, Some("1"))?,
        GuestPages::Huge
    );
    Ok(())
}

#[test]
fn the_guest_pages_setting_overrides_the_older_one() -> Result<()> {
    assert_eq!(
        GuestPages::from_settings(Some("small"), Some("1"))?,
        GuestPages::Small
    );
    assert_eq!(
        GuestPages::from_settings(Some("shared"), Some("1"))?,
        GuestPages::Shared
    );
    assert_eq!(
        GuestPages::from_settings(Some("huge"), Some("0"))?,
        GuestPages::Huge
    );
    assert!(GuestPages::from_settings(Some("tiny"), None).is_err());
    Ok(())
}

#[test]
fn memory_is_overcommitted_by_one_or_more() -> Result<()> {
    assert_eq!(overcommit("1")?, 1.0);
    assert_eq!(overcommit("2.5")?, 2.5);
    assert!(overcommit("0.5").is_err());
    assert!(overcommit("inf").is_err());
    Ok(())
}

#[test]
fn the_reserve_is_less_than_the_pool() -> Result<()> {
    assert_eq!(reserve("0", 1024)?, 0);
    assert_eq!(reserve("1023", 1024)?, 1023);
    assert!(reserve("1024", 1024).is_err());
    Ok(())
}

#[test]
fn slots_stay_within_the_ports_that_reach_them() -> Result<()> {
    assert_eq!(slots("6383")?, 6383);
    assert!(slots("6384").is_err());
    Ok(())
}

#[test]
fn only_huge_pages_load_a_whole_snapshot_unless_asked() {
    assert_eq!(GuestPages::Huge.preloads(), "1");
    assert_eq!(GuestPages::Small.preloads(), "0");
    assert_eq!(GuestPages::Small.machine_setting(), "None");
    assert!(GuestPages::Small.filled_by_agent());
}
