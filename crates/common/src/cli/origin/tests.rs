use super::*;
use clap::Parser;

#[derive(Parser)]
struct Wrap {
    #[command(flatten)]
    args: OriginBundleArgs,
}

#[derive(Parser)]
struct WrapRoutes {
    #[command(flatten)]
    args: OriginRoutesArgs,
}

fn routes(args: &[&str]) -> Result<OriginRoutesArgs, clap::Error> {
    WrapRoutes::try_parse_from(std::iter::once(&"x").chain(args)).map(|w| w.args)
}

#[test]
fn routes_take_a_cache_control_in_both_forms() {
    for form in [&["r", "a=b"][..], &["r", "--from", "o"]] {
        let args = routes(&[form, &["--cache-control", "max-age=60"]].concat()).unwrap();
        assert_eq!(args.cache_control.as_deref(), Some("max-age=60"));
        assert!(!args.copy_cache_control);
        let args = routes(&[form, &["--cache-control", ""]].concat()).unwrap();
        assert_eq!(args.cache_control.as_deref(), Some(""));
    }
}

#[test]
fn routes_copy_the_cache_control_only_from_an_origin() {
    let copy = "--copy-cache-control";
    assert!(
        routes(&["r", "--from", "o", copy])
            .unwrap()
            .copy_cache_control
    );
    assert!(routes(&["r", "a=b", copy]).is_err());
    assert!(routes(&["r", "--from", "o", copy, "--cache-control", "no-cache"]).is_err());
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
