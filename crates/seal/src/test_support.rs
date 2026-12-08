//! The known-answer vectors in `testdata/vectors.txt`, which
//! `testdata/vectors.py` computes with no code of this crate.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::{ContentId, MasterKey};

/// The bytes of the vector `name`.
pub(crate) fn vector(name: &str) -> Vec<u8> {
    let hex = include_str!("../testdata/vectors.txt")
        .lines()
        .filter_map(|line| line.split_once(" = "))
        .find_map(|(found, hex)| (found == name).then_some(hex))
        .unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
        .collect()
}

/// The vector `name`, which is `N` bytes.
pub(crate) fn vector_array<const N: usize>(name: &str) -> [u8; N] {
    vector(name).try_into().unwrap()
}

/// The vectors' master key.
pub(crate) fn vector_master() -> MasterKey {
    let key = URL_SAFE_NO_PAD.encode(vector("master"));
    format!("sealm1_{key}").parse().unwrap()
}

/// The vectors' content id.
pub(crate) fn vector_content_id() -> ContentId {
    ContentId(vector_array("content_id"))
}
