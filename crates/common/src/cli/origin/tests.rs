use super::*;
use clap::Parser;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    args: OriginBundleArgs,
}

#[test]
fn bundle_takes_a_root_and_a_folder() {
    let w = Wrap::try_parse_from(["x", "s3://bucket/pre", "releases/v1"]).unwrap();
    assert_eq!(w.args.root, "s3://bucket/pre");
    assert_eq!(w.args.folder, "releases/v1");
    assert!(!w.args.json);
    assert!(!w.args.s3_path_style);
}

#[test]
fn bundle_needs_a_folder() {
    assert!(Wrap::try_parse_from(["x", "/srv/origin"]).is_err());
}

#[test]
fn bundle_parses_its_flags() {
    let w = Wrap::try_parse_from(["x", "/o", "f", "--json", "--s3-path-style"]).unwrap();
    assert!(w.args.json && w.args.s3_path_style);
}
