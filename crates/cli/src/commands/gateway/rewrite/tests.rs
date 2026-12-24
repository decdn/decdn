use super::*;

fn hex() -> String {
    "ab".repeat(32)
}

/// The whole of `input` through `rewrite`, fed in chunks of `size` bytes.
fn chunked(mut rewrite: Rewrite, input: &str, size: usize) -> String {
    let mut out = Vec::new();
    for chunk in input.as_bytes().chunks(size) {
        out.extend_from_slice(&rewrite.feed(chunk).unwrap());
    }
    out.extend_from_slice(&rewrite.finish().unwrap());
    String::from_utf8(out).unwrap()
}

#[test]
fn a_uri_becomes_a_root_relative_path() {
    let h = hex();
    assert_eq!(
        rewrite_str(&format!("decdn:{h}/a/b.css?ns=7")).unwrap(),
        format!("/_decdn/{h}/a/b.css?ns=7")
    );
    assert_eq!(
        rewrite_str(&format!("a.png 1x, decdn:{h} 2x")).unwrap(),
        format!("a.png 1x, /_decdn/{h} 2x")
    );
    assert_eq!(
        rewrite_str(&format!("0; url=decdn:{h}/")).unwrap(),
        format!("0; url=/_decdn/{h}/")
    );
}

#[test]
fn only_a_whole_uri_is_rewritten() {
    let h = hex();
    for kept in [
        "page.html".to_owned(),
        format!("xdecdn:{h}"),
        format!("decdn:{}", &h[..63]),
        format!("decdn:{}zz", &h[..62]),
        "decdn:".to_owned(),
    ] {
        assert_eq!(rewrite_str(&kept), None, "{kept}");
    }
}

#[test]
fn css_urls_and_imports_are_rewritten_across_any_chunking() {
    let h = hex();
    let css = format!(
        "@import \"decdn:{h}/base.css\";\nbody {{ background: url(decdn:{h}) }}\n\
         .a {{ background: url('img.png') }}"
    );
    let want = css.replace("decdn:", "/_decdn/");
    for size in [1, 2, 7, 69, 70, 71, 4096] {
        let rewrite = Rewrite::for_type("text/css").unwrap();
        assert_eq!(chunked(rewrite, &css, size), want, "chunk size {size}");
    }
}

#[test]
fn html_attributes_and_style_are_rewritten_across_any_chunking() {
    let h = hex();
    let page = format!(
        "<!doctype html><html><head><link rel=stylesheet href=\"decdn:{h}/a.css\">\
         <style>body {{ background: url(decdn:{h}) }}</style></head><body>\
         <a href=\"decdn:{h}/\">site</a><img src=\"decdn:{h}\" srcset=\"decdn:{h} 2x\">\
         <div style=\"background: url(decdn:{h})\"></div><a href=\"rel.html\">rel</a>\
         <p>decdn:{h} in text stays</p><script>let u = \"decdn:{h}\";</script>\
         </body></html>"
    );
    for size in [1, 3, 64, 4096] {
        let rewrite = Rewrite::for_type("text/html").unwrap();
        let out = chunked(rewrite, &page, size);
        assert_eq!(
            out.matches("/_decdn/").count(),
            6,
            "chunk size {size}: {out}"
        );
        assert!(
            out.contains(&format!("<p>decdn:{h} in text stays</p>")),
            "{out}"
        );
        assert!(out.contains(&format!("let u = \"decdn:{h}\"")), "{out}");
        assert!(out.contains("href=\"rel.html\""), "{out}");
    }
}

/// A `<style>` element streams: its text leaves the rewrite as it arrives,
/// so an element of any size holds no more than a URI's length, and a
/// character the hold-back splits arrives whole.
#[test]
fn a_style_element_streams_and_keeps_its_characters_whole() {
    let h = hex();
    let rule = format!(".é {{ content: \"日本語\"; background: url(decdn:{h}) }}\n");
    let css = rule.repeat(2_000);
    let mut rewrite = Rewrite::for_type("text/html").unwrap();
    let mut out = Vec::new();
    for chunk in format!("<style>{css}").as_bytes().chunks(1_000) {
        out.extend_from_slice(&rewrite.feed(chunk).unwrap());
    }
    assert!(
        out.len() + 8_192 > css.len(),
        "the open element let out {} of {} bytes",
        out.len(),
        css.len()
    );
    out.extend_from_slice(&rewrite.feed(b"</style>").unwrap());
    out.extend_from_slice(&rewrite.finish().unwrap());
    assert_eq!(
        String::from_utf8(out).unwrap(),
        format!("<style>{}</style>", css.replace("decdn:", "/_decdn/"))
    );
}

#[test]
fn other_types_are_not_rewritten() {
    for essence in ["text/plain", "application/javascript", "image/svg+xml"] {
        assert!(Rewrite::for_type(essence).is_none(), "{essence}");
    }
}

/// One tag with a million attributes needs many times its own length to
/// parse, so the rewrite ends in an error at its memory limit.
#[test]
fn a_tag_past_the_memory_limit_ends_the_rewrite() {
    let page = format!(
        "<a href=\"decdn:{}\"{}>x</a>",
        hex(),
        " a".repeat(1_000_000)
    );
    let mut rewrite = Rewrite::for_type("text/html").unwrap();
    let ended = page
        .as_bytes()
        .chunks(64 * 1024)
        .find_map(|chunk| rewrite.feed(chunk).err());
    assert!(ended.is_some(), "the whole tag was rewritten");
}

/// The memory limit is on what the rewrite holds at once, not on the page: a
/// page several times the limit passes whole, a large inline image included.
#[test]
fn a_page_longer_than_the_memory_limit_is_rewritten_whole() {
    let h = hex();
    let image = format!(
        "<img src=\"data:image/png;base64,{}\">",
        "A".repeat(1 << 20)
    );
    let page = format!("{}<a href=\"decdn:{h}\">x</a>", image.repeat(20));
    assert!(page.len() > 2 * MAX_REWRITE_MEMORY);
    let out = chunked(Rewrite::for_type("text/html").unwrap(), &page, 64 * 1024);
    assert_eq!(out, page.replace("decdn:", "/_decdn/"));
}

/// The elements a page leaves open count toward the memory limit too, so a
/// page that omits end tags holds tens of thousands of them, not any number.
/// The same elements with their end tags pass.
#[test]
fn the_memory_limit_counts_the_elements_left_open() {
    let ended = |page: &str| {
        let mut rewrite = Rewrite::for_type("text/html").unwrap();
        page.as_bytes()
            .chunks(64 * 1024)
            .any(|chunk| rewrite.feed(chunk).is_err())
    };
    assert!(!ended(&"<td>x".repeat(60_000)), "60,000 open elements");
    assert!(ended(&"<td>x".repeat(70_000)), "70,000 open elements");
    assert!(!ended(&"<td>x</td>".repeat(200_000)), "closed elements");
}
