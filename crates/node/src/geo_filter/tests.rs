use std::net::{IpAddr, Ipv4Addr};

use super::GeoFilter;
use super::fixture::single_prefix_database;

/// A filter over a database that maps `10.0.0.0/8` to `iso`, in `subdivision`
/// when one is given.
fn try_filter(iso: &str, subdivision: Option<&str>, denied: &[&str]) -> anyhow::Result<GeoFilter> {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("geo.mmdb");
    std::fs::write(&path, single_prefix_database(10, iso, subdivision)).expect("write");
    let denied: Vec<String> = denied.iter().map(|c| (*c).to_owned()).collect();
    GeoFilter::open(&path, &denied)
}

fn filter(iso: &str, subdivision: Option<&str>, denied: &[&str]) -> GeoFilter {
    try_filter(iso, subdivision, denied).expect("open")
}

fn ip(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(a, b, c, d))
}

#[test]
fn denies_an_address_in_a_listed_country() {
    let filter = filter("KP", None, &["KP", "IR"]);
    assert!(filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn serves_a_country_off_the_list() {
    let filter = filter("DE", None, &["KP", "IR"]);
    assert!(!filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn serves_an_address_the_database_does_not_list() {
    let filter = filter("KP", None, &["KP"]);
    assert!(!filter.denies(ip(192, 0, 2, 1)));
}

#[test]
fn an_empty_deny_list_denies_nothing() {
    let filter = filter("KP", None, &[]);
    assert!(!filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn open_rejects_a_file_that_is_not_a_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("junk.mmdb");
    std::fs::write(&path, b"not a database").expect("write");
    GeoFilter::open(&path, &["KP".to_owned()]).expect_err("junk file");
}

#[test]
fn denies_a_listed_subdivision_and_serves_the_rest_of_the_country() {
    let crimea = filter("UA", Some("43"), &["UA-43", "UA-14"]);
    assert!(crimea.denies(ip(10, 1, 2, 3)));

    let kyiv = filter("UA", Some("30"), &["UA-43", "UA-14"]);
    assert!(!kyiv.denies(ip(10, 1, 2, 3)));
}

#[test]
fn a_subdivision_entry_needs_the_matching_country() {
    let filter = filter("RU", Some("43"), &["UA-43"]);
    assert!(!filter.denies(ip(10, 1, 2, 3)));
}

#[test]
fn a_country_entry_denies_every_subdivision_of_it() {
    let filter = filter("UA", Some("30"), &["UA"]);
    assert!(filter.denies(ip(10, 1, 2, 3)));
}

/// A subdivision entry over a database without subdivision codes could never
/// match, so `open` refuses the pair instead of serving unfiltered.
#[test]
fn open_refuses_a_subdivision_entry_over_a_database_without_subdivision_codes() {
    let err = try_filter("UA", None, &["UA-43"]).expect_err("no subdivision codes");
    let message = format!("{err:#}");
    assert!(message.contains("subdivision codes"), "{message}");

    // A country entry needs no subdivision data.
    try_filter("UA", None, &["UA"]).expect("country entry over a country database");
}
