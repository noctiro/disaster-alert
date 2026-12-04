use html_minifier::HTMLMinifier;
use std::{env, fs, io, path::PathBuf};

const INSTANCE_NOTICE_MARKER: &[u8] = b"__DISASTER_ALERT_INSTANCE_NOTICE__";
const MAP_KEY_MARKER: &[u8] = b"__TIANDITU_KEY__";

fn count_marker(haystack: &[u8], marker: &[u8]) -> usize {
    haystack
        .windows(marker.len())
        .filter(|window| *window == marker)
        .count()
}

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=web/index.html");

    let source = fs::read("web/index.html")?;
    if count_marker(&source, INSTANCE_NOTICE_MARKER) != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "web/index.html must contain exactly one instance notice marker",
        ));
    }
    if count_marker(&source, MAP_KEY_MARKER) != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "web/index.html must contain exactly one map key marker",
        ));
    }
    let mut minifier = HTMLMinifier::new();
    minifier.digest(source).map_err(io::Error::other)?;

    let output = PathBuf::from(
        env::var_os("OUT_DIR")
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Cargo did not set OUT_DIR"))?,
    )
    .join("index.min.html");
    fs::write(output, minifier.get_html())
}
