use std::net::{IpAddr, Ipv4Addr};

use super::GeoFilter;
use super::fixture::single_prefix_database;

/// A filter over a database that maps `10.0.0.0/8` to `iso`.
fn filter(iso: &str, denied: &[&str]) -> GeoFilter {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("country.mmdb");
    std::fs::write(&path, single_prefix_database(10, iso)).expect("write");
    let denied: Vec<String> = denied.iter().map(|c| (*c).to_owned()).collect();
    GeoFilter::open(&path, &denied).expect("open")
}

fn ip(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(a, b, c, d))
}

#[test]
fn denies_an_address_in_a_listed_country() {
    let filter = filter("KP", &["KP", "IR"]);
    assert!(filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn serves_a_country_off_the_list() {
    let filter = filter("DE", &["KP", "IR"]);
    assert!(!filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn serves_an_address_the_database_does_not_list() {
    let filter = filter("KP", &["KP"]);
    assert!(!filter.denies(ip(192, 0, 2, 1)));
}

#[test]
fn an_empty_deny_list_denies_nothing() {
    let filter = filter("KP", &[]);
    assert!(!filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn open_rejects_a_file_that_is_not_a_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("junk.mmdb");
    std::fs::write(&path, b"not a database").expect("write");
    GeoFilter::open(&path, &["KP".to_owned()]).expect_err("junk file");
}
