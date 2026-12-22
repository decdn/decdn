use super::*;

fn site(namespace: Option<u64>) -> Site {
    Site {
        hash: *blake3::hash(b"site").as_bytes(),
        namespace,
    }
}

fn loopback() -> SiteDomain {
    SiteDomain::Loopback {
        listen: "127.0.0.1:8484".parse().unwrap(),
    }
}

fn public(origin: &str) -> SiteDomain {
    SiteDomain::Public {
        origin: origin.parse().unwrap(),
    }
}

/// The hosts every domain gives a site, with each namespace form.
fn domains() -> Vec<(SiteDomain, &'static str)> {
    vec![
        (loopback(), "localhost:8484"),
        (public("https://decdn.test"), "decdn.test"),
        (public("http://localhost:8080"), "localhost:8080"),
    ]
}

#[test]
fn a_site_host_round_trips() {
    for (domain, suffix) in domains() {
        for namespace in [None, Some(7), Some(MAX_HINT)] {
            let site = site(namespace);
            let host = domain.site_host(&site);
            assert!(host.ends_with(&format!(".{suffix}")), "{host}");
            assert_eq!(domain.route(&host), Some(Route::Site(site)), "{host}");
        }
    }
    let host = loopback().site_host(&site(None));
    let label = host.strip_suffix(".localhost:8484").unwrap();
    assert_eq!(label.len(), LABEL_LEN);
    assert!(
        label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    );
    // The hint shares the hash's label, and the longest hint fills the
    // 63-character DNS label limit, so `*.<domain>` covers every site.
    let host = public("https://decdn.test").site_host(&site(Some(MAX_HINT)));
    let hinted = host.strip_suffix(".decdn.test").unwrap();
    assert_eq!(hinted, format!("{MAX_HINT}-{label}"));
    assert_eq!(hinted.len(), 63);
}

/// A namespace's own host on a public domain, and the route back to it.
#[test]
fn a_namespace_host_round_trips() {
    let domain = public("https://decdn.test");
    assert_eq!(domain.namespace_host(7), "7.decdn.test");
    assert_eq!(domain.route("7.decdn.test"), Some(Route::Namespace(7)));
    let ported = public("http://localhost:8080");
    assert_eq!(ported.namespace_host(7), "7.localhost:8080");
    assert_eq!(ported.route("7.localhost:8080"), Some(Route::Namespace(7)));
}

#[test]
fn a_malformed_site_host_names_no_site() {
    let domain = loopback();
    let host = domain.site_host(&site(None));
    let name = host.strip_suffix(":8484").unwrap();
    let label = name.strip_suffix(".localhost").unwrap();
    for bad in [
        // The wrong port, or none.
        format!("{name}:9999"),
        format!("{name}:18484"),
        name.to_owned(),
        // Not under `localhost`.
        format!("{label}.example.com:8484"),
        format!("{label}localhost:8484"),
        // Uppercase, short, long, and outside the alphabet.
        format!("{}.localhost:8484", label.to_ascii_uppercase()),
        format!("{}.localhost:8484", &label[1..]),
        format!("{label}a.localhost:8484"),
        format!("{}1.localhost:8484", &label[1..]),
        // Nonzero trailing bits: a second spelling of a hash.
        format!("{}b.localhost:8484", &label[..LABEL_LEN - 1]),
        // A namespace of 0, with a leading zero, not decimal, or too long
        // for one label, and a second `-`.
        format!("0-{host}"),
        format!("07-{host}"),
        format!("x-{host}"),
        format!("-{host}"),
        format!("1.2-{host}"),
        format!("1-2-{host}"),
        format!("{}-{host}", MAX_HINT + 1),
        format!("{}-{host}", u64::MAX),
        // The hint in a label of its own.
        format!("7.{host}"),
        // On loopback a namespace alone is no site: the gateway's own names
        // are the caller's to allow.
        "7.localhost:8484".to_owned(),
        "localhost:8484".to_owned(),
        "127.0.0.1:8484".to_owned(),
    ] {
        assert_eq!(domain.route(&bad), None, "{bad}");
    }
}

#[test]
fn a_public_domain_routes_its_bare_host_sites_and_namespaces() {
    let domain = public("https://decdn.test");
    let site = site(Some(7));
    let hash = domain.site_host(&self::site(None));
    let label = hash.strip_suffix(".decdn.test").unwrap();
    assert_eq!(domain.route("decdn.test"), Some(Route::Bare));
    assert_eq!(
        domain.route(&format!("7-{label}.decdn.test")),
        Some(Route::Site(site))
    );
    // A public domain also routes a namespace alone, and no malformed hint
    // falls through to it.
    for bad in [
        format!("7.{label}.decdn.test"),
        format!("0-{label}.decdn.test"),
        format!("07-{label}.decdn.test"),
        format!("-{label}.decdn.test"),
        format!("1-2-{label}.decdn.test"),
        format!("7-{label}.x.decdn.test"),
        format!("{}-{label}.decdn.test", MAX_HINT + 1),
        format!("{}-{label}.decdn.test", u64::MAX),
    ] {
        assert_eq!(domain.route(&bad), None, "{bad}");
    }
    assert_eq!(domain.route("7.decdn.test"), Some(Route::Namespace(7)));
    assert_eq!(
        domain.route("18446744073709551615.decdn.test"),
        Some(Route::Namespace(u64::MAX))
    );
    for bad in [
        "decdn.test:443",
        "evil.com",
        "decdn.test.evil.com",
        "0.decdn.test",
        "07.decdn.test",
        "1.2.decdn.test",
        "x.decdn.test",
        "18446744073709551616.decdn.test",
        "localhost:8484",
        "127.0.0.1:8484",
        "",
    ] {
        assert_eq!(domain.route(bad), None, "{bad}");
    }
    assert_eq!(
        domain.route(&format!("{}.decdn.test", label.to_ascii_uppercase())),
        None
    );
    assert_eq!(domain.route(&format!("{label}.decdn.test.evil.com")), None);
}

#[test]
fn a_public_origin_with_a_port_keeps_it_in_every_host() {
    let domain = public("http://localhost:8080");
    let host = domain.site_host(&site(None));
    assert!(host.ends_with(".localhost:8080"), "{host}");
    assert_eq!(domain.route("localhost:8080"), Some(Route::Bare));
    assert_eq!(domain.route("localhost"), None);
    assert_eq!(domain.route("localhost:8484"), None);
    assert_eq!(domain.route(&host), Some(Route::Site(site(None))));
}

#[test]
fn an_origin_carries_the_scheme_and_the_port_of_its_domain() {
    let hash = site(None);
    let host = loopback().site_host(&hash);
    assert_eq!(loopback().origin(&host), format!("http://{host}"));
    assert!(host.ends_with(":8484"));
    let domain = public("https://decdn.test");
    let host = domain.site_host(&hash);
    assert_eq!(domain.origin(&host), format!("https://{host}"));
    assert_eq!(domain.origin("decdn.test"), "https://decdn.test");
    let domain = public("http://localhost:8080");
    assert_eq!(domain.origin("localhost:8080"), "http://localhost:8080");
}

fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.insert(*name, value.parse().unwrap());
    }
    map
}

#[test]
fn a_site_spends_for_its_own_pages_the_user_and_top_level_navigation() {
    for allowed in [
        headers(&[
            ("sec-fetch-site", "same-origin"),
            ("sec-fetch-mode", "no-cors"),
        ]),
        headers(&[("sec-fetch-site", "none"), ("sec-fetch-mode", "navigate")]),
        headers(&[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "navigate"),
            ("sec-fetch-dest", "document"),
        ]),
        headers(&[
            ("sec-fetch-site", "same-site"),
            ("sec-fetch-mode", "navigate"),
            ("sec-fetch-dest", "document"),
        ]),
    ] {
        assert!(may_spend(&allowed).is_ok(), "{allowed:?}");
    }
}

#[test]
fn other_pages_cannot_make_a_site_spend() {
    for refused in [
        headers(&[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "no-cors"),
            ("sec-fetch-dest", "image"),
        ]),
        headers(&[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "navigate"),
            ("sec-fetch-dest", "iframe"),
        ]),
        headers(&[
            ("sec-fetch-site", "same-site"),
            ("sec-fetch-mode", "cors"),
            ("sec-fetch-dest", "empty"),
        ]),
    ] {
        assert_eq!(
            may_spend(&refused).unwrap_err().0,
            StatusCode::FORBIDDEN,
            "{refused:?}"
        );
    }
}

/// A client outside a browser sends no `Sec-Fetch-Site`, and a site spends
/// for it.
#[test]
fn outside_a_browser_a_site_spends() {
    assert!(may_spend(&HeaderMap::new()).is_ok());
    assert!(may_spend(&headers(&[("user-agent", "curl/8.0")])).is_ok());
}

/// The gateway's own hosts in these tests: its bare host and one site host.
fn own(host: &str) -> bool {
    host == "localhost:8484" || host == "abc.localhost:8484"
}

fn browser_gate(
    headers: &HeaderMap,
    own: impl Fn(&str) -> bool,
) -> Result<(), (StatusCode, &'static str)> {
    super::browser_gate(&Method::GET, headers, own)
}

#[test]
fn the_browser_gate_refuses_another_site() {
    for refused in [
        headers(&[("sec-fetch-site", "cross-site"), ("user-agent", "curl/8.0")]),
        headers(&[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "navigate"),
            ("sec-fetch-dest", "iframe"),
        ]),
        headers(&[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "no-cors"),
            ("sec-fetch-dest", "image"),
        ]),
    ] {
        assert_eq!(
            browser_gate(&refused, own).unwrap_err(),
            (
                StatusCode::FORBIDDEN,
                "a page on another site may not use the gateway\n"
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn the_browser_gate_passes_a_top_level_get_navigation_from_anywhere() {
    let navigation = headers(&[
        ("sec-fetch-site", "cross-site"),
        ("sec-fetch-mode", "navigate"),
        ("sec-fetch-dest", "document"),
        ("user-agent", "Mozilla/5.0 (X11)"),
    ]);
    assert!(super::browser_gate(&Method::GET, &navigation, own).is_ok());
    let mut form = navigation.clone();
    form.insert("origin", "http://evil.test".parse().unwrap());
    assert_eq!(
        super::browser_gate(&Method::POST, &form, own)
            .unwrap_err()
            .0,
        StatusCode::FORBIDDEN
    );
}

#[test]
fn the_browser_gate_refuses_another_origin() {
    for origin in [
        "http://evil.test",
        "https://localhost:8484",
        "http://localhost:9999",
        "null",
    ] {
        let mut refused = headers(&[("sec-fetch-site", "same-site")]);
        refused.insert("origin", origin.parse().unwrap());
        assert_eq!(
            browser_gate(&refused, own).unwrap_err(),
            (
                StatusCode::FORBIDDEN,
                "a page on another origin may not use the gateway\n"
            ),
            "{origin}"
        );
    }
}

#[test]
fn the_browser_gate_refuses_a_browser_with_no_sec_fetch_site() {
    for refused in [
        headers(&[("user-agent", "Mozilla/5.0 (X11)")]),
        headers(&[("origin", "http://localhost:8484")]),
    ] {
        assert_eq!(
            browser_gate(&refused, own).unwrap_err(),
            (
                StatusCode::FORBIDDEN,
                "a browser that sends no Sec-Fetch-Site may not use the gateway\n"
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn the_browser_gate_passes_own_origins_and_clients_outside_a_browser() {
    for allowed in [
        HeaderMap::new(),
        headers(&[("user-agent", "curl/8.0")]),
        headers(&[
            ("sec-fetch-site", "same-origin"),
            ("origin", "http://localhost:8484"),
            ("user-agent", "Mozilla/5.0 (X11)"),
        ]),
        headers(&[
            ("sec-fetch-site", "same-site"),
            ("origin", "http://abc.localhost:8484"),
        ]),
        headers(&[
            ("sec-fetch-site", "none"),
            ("user-agent", "Mozilla/5.0 (X11)"),
        ]),
    ] {
        assert!(browser_gate(&allowed, own).is_ok(), "{allowed:?}");
    }
}

/// A manifest whose entries are `paths`, each with its own hash.
fn bundle(paths: &[&str]) -> BundleManifest {
    let entries = paths
        .iter()
        .zip(1u8..)
        .map(|(path, n)| ManifestEntry::new(*path, [n; 32], None))
        .collect();
    BundleManifest::new([0; 32], entries)
}

/// What [`lookup`] answers for `path`, as a status and the entry served:
/// `200 <entry>`, `302`, `404 <page>` or `404`.
fn answer(manifest: &BundleManifest, path: &str) -> String {
    match lookup(manifest, path) {
        Lookup::Entry(entry) => format!("200 {}", entry.path),
        Lookup::Directory => "302".to_owned(),
        Lookup::NotFound(Some(page)) => format!("404 {}", page.path),
        Lookup::NotFound(None) => "404".to_owned(),
    }
}

#[test]
fn lookup_follows_the_fixed_order() {
    let manifest = bundle(&[
        "about",
        "about.html",
        "about/index.html",
        "team.html",
        "team/index.html",
        "blog.html",
        "docs/guide.html",
    ]);
    // The entry at the path, before every other rule.
    assert_eq!(answer(&manifest, "about"), "200 about");
    assert_eq!(answer(&manifest, "about.html"), "200 about.html");
    // The directory, before the page of the same name.
    assert_eq!(answer(&manifest, "team"), "302");
    // The page `<path>.html`, in a folder too.
    assert_eq!(answer(&manifest, "blog"), "200 blog.html");
    assert_eq!(answer(&manifest, "docs/guide"), "200 docs/guide.html");
    // Nothing, with no page to show for it.
    assert_eq!(answer(&manifest, "nope"), "404");
}

#[test]
fn lookup_reads_a_page_only_for_a_last_segment_with_no_dot() {
    let manifest = bundle(&["a.b.html", "v1.2/notes.html", "x.html.html", ".html"]);
    assert_eq!(answer(&manifest, "a.b"), "404");
    assert_eq!(answer(&manifest, "x.html"), "404");
    // Only the last segment counts.
    assert_eq!(answer(&manifest, "v1.2/notes"), "200 v1.2/notes.html");
    // A path that ends in `/` names no page.
    assert_eq!(answer(&manifest, "v1.2/"), "404");
    assert_eq!(answer(&manifest, ""), "404");
}

#[test]
fn lookup_gives_a_missing_path_the_root_404_page_alone() {
    let with_page = bundle(&["index.html", "404.html", "docs/404.html"]);
    for path in ["nope", "docs/nope", "a.b", "docs/index.html/x"] {
        assert_eq!(answer(&with_page, path), "404 404.html", "{path}");
    }
    // The page is an entry at its own path, and so is a nested one.
    assert_eq!(answer(&with_page, "404.html"), "200 404.html");
    assert_eq!(answer(&with_page, "404"), "200 404.html");
    assert_eq!(answer(&with_page, "docs/404"), "200 docs/404.html");
    let nested_only = bundle(&["index.html", "docs/404.html"]);
    assert_eq!(answer(&nested_only, "docs/nope"), "404");
    // No other spelling is read.
    let other = bundle(&["404.htm", "index.htm", "about.htm", "200.html"]);
    assert_eq!(answer(&other, "nope"), "404");
    assert_eq!(answer(&other, "about"), "404");
}

#[test]
fn a_site_serves_markup_and_scripts_as_themselves() {
    assert_eq!(content_type("index.html"), "text/html; charset=utf-8");
    assert_eq!(content_type("site.css"), "text/css; charset=utf-8");
    assert_eq!(content_type("app.js"), "text/javascript; charset=utf-8");
    assert_eq!(content_type("logo.svg"), "image/svg+xml");
    assert_eq!(content_type("photo.png"), "image/png");
    assert_eq!(content_type("no-extension"), "application/octet-stream");
}
