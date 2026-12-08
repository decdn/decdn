use std::io::{Cursor, Read};
use std::path::Path;
use std::str::FromStr as _;

use clap::Parser as _;
use decdn_common::cli::{Cli, Command, DeriveArgs, OpenArgs, SealArgs, SealCommand};
use decdn_seal::{CHUNK_PLAINTEXT, EpochKey, HEADER_LEN, Header, MasterKey};

use super::{derived_key, open, open_until, seal_into, sealed};
use crate::commands::interrupt::Interrupted;

const CHUNK: usize = CHUNK_PLAINTEXT;

fn plain(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or_default())
        .collect()
}

fn parse(argv: &[&str]) -> Result<SealArgs, clap::Error> {
    let cli = Cli::try_parse_from(["decdn", "seal"].iter().chain(argv))?;
    match cli.command {
        Command::Seal(seal) => Ok(seal),
        other => panic!("parsed {other:?}"),
    }
}

fn derive_args(argv: &[&str]) -> DeriveArgs {
    match parse(&[&["derive"], argv].concat()).unwrap().command {
        Some(SealCommand::Derive(derive)) => derive,
        other => panic!("parsed {other:?}, not derive"),
    }
}

/// Seals `data` to `out` under `master` through the command, as a user would.
async fn seal_file(
    master: &MasterKey,
    dir: &Path,
    data: &[u8],
    extra: &[&str],
) -> anyhow::Result<(super::SealReport, std::path::PathBuf)> {
    let input = dir.join("in.bin");
    let output = dir.join("out.sealed");
    std::fs::write(&input, data)?;
    let key = master.to_string();
    let (i, o) = (input.to_str().unwrap(), output.to_str().unwrap());
    let mut argv = vec!["--key", &key, "-i", i, "-o", o];
    argv.extend_from_slice(extra);
    let report = sealed(&parse(&argv).unwrap()).await?;
    Ok((report, output))
}

/// Opens `blob` in memory with exactly the epoch keys `keys`.
fn open_with(keys: &[EpochKey], blob: &[u8]) -> Result<Vec<u8>, decdn_seal::SealError> {
    decdn_seal::open(&keys.iter().cloned().collect(), blob)
}

/// Every epoch key of `blob` from `master`.
fn all_epoch_keys(master: &MasterKey, blob: &[u8], epochs: u64) -> Vec<EpochKey> {
    let header = Header::decode(blob).unwrap();
    (0..epochs)
        .map(|epoch| master.epoch_key(&header.content_id, epoch))
        .collect()
}

#[tokio::test]
async fn seal_then_derive_keys_open_the_blob() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(3 * CHUNK + 17);
    let (report, output) = seal_file(&master, dir.path(), &data, &["--epoch-size", "1"])
        .await
        .unwrap();
    let blob = std::fs::read(&output).unwrap();

    assert_eq!(report.epochs, 4);
    let key = master.to_string();
    let keys: Vec<EpochKey> = (0..4)
        .map(|epoch| {
            let derived = derived_key(&derive_args(&[
                "--key",
                &key,
                "--blob",
                output.to_str().unwrap(),
                "--epoch",
                &epoch.to_string(),
            ]))
            .unwrap();
            EpochKey::from_str(&derived).unwrap()
        })
        .collect();
    assert_eq!(open_with(&keys, &blob).unwrap(), data);
}

#[tokio::test]
async fn seal_with_epoch_size_writes_the_epoch_chunks_the_header_names() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(5 * CHUNK);

    // 100000 bytes round up to two chunks of 65536.
    let (report, output) = seal_file(&master, dir.path(), &data, &["--epoch-size", "100000"])
        .await
        .unwrap();
    let blob = std::fs::read(&output).unwrap();
    assert_eq!(Header::decode(&blob).unwrap().epoch_chunks, 2);
    assert_eq!(report.epochs, 3);
    let keys = all_epoch_keys(&master, &blob, 3);
    assert_eq!(open_with(&keys, &blob).unwrap(), data);

    // No `--epoch-size`: one epoch.
    let (report, output) = seal_file(&master, dir.path(), &data, &[]).await.unwrap();
    let blob = std::fs::read(&output).unwrap();
    assert_eq!(Header::decode(&blob).unwrap().epoch_chunks, 0);
    assert_eq!(report.epochs, 1);
}

/// An empty input is one chunk, so one epoch, with or without
/// `--epoch-size`, and it opens back to nothing.
#[tokio::test]
async fn empty_input_reports_one_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    for extra in [&[][..], &["--epoch-size", "1"][..]] {
        let (report, output) = seal_file(&master, dir.path(), b"", extra).await.unwrap();
        assert_eq!(report.epochs, 1, "{extra:?}");
        let blob = std::fs::read(&output).unwrap();
        let keys = all_epoch_keys(&master, &blob, 1);
        assert!(open_with(&keys, &blob).unwrap().is_empty());
    }
}

/// An input that is an exact multiple of the chunk size adds no empty chunk,
/// so no extra epoch.
#[tokio::test]
async fn exact_chunk_multiple_reports_no_extra_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(2 * CHUNK);
    let (report, output) = seal_file(&master, dir.path(), &data, &["--epoch-size", "65536"])
        .await
        .unwrap();
    assert_eq!(report.epochs, 2);
    let blob = std::fs::read(&output).unwrap();
    let keys = all_epoch_keys(&master, &blob, 2);
    assert_eq!(open_with(&keys, &blob).unwrap(), data);
}

/// An `--epoch-size` of 2^48 bytes is 2^32 chunks, one more than the header's
/// 32-bit field holds.
#[tokio::test]
async fn epoch_size_too_large_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let err = seal_file(
        &master,
        dir.path(),
        b"x",
        &["--epoch-size", "281474976710656"],
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("too large"), "{err:#}");
    assert!(!dir.path().join("out.sealed").exists());
}

/// `seal key-gen` prints a master key, a fresh one each run.
#[test]
fn key_gen_prints_a_fresh_master_key() {
    let one = super::new_master_key().unwrap();
    let two = super::new_master_key().unwrap();
    MasterKey::from_str(&one).unwrap();
    MasterKey::from_str(&two).unwrap();
    assert_ne!(one, two);

    let args = parse(&["key-gen"]).unwrap();
    assert!(matches!(args.command, Some(SealCommand::KeyGen)));
    assert!(
        parse(&["key-gen", "--key", "k"]).is_err(),
        "key-gen takes no flags"
    );
    assert!(parse(&["--key", "k", "key-gen"]).is_err());
}

#[tokio::test]
async fn epoch_size_zero_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let err = seal_file(&master, dir.path(), b"x", &["--epoch-size", "0"])
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("--epoch-size"), "{err:#}");
}

#[test]
fn seal_from_stdin_to_stdout_round_trips() {
    // `-i -` and `-o -` run the same stream code over any reader and writer.
    let master = MasterKey::generate().unwrap();
    let data = plain(2 * CHUNK);
    let mut out = Vec::new();

    let report = seal_into(&master, 0, &mut Cursor::new(data.clone()), &mut out).unwrap();

    let keys = all_epoch_keys(&master, &out, 1);
    assert_eq!(open_with(&keys, &out).unwrap(), data);
    assert_eq!(report.epochs, 1);
}

#[tokio::test]
async fn seal_refuses_the_same_input_and_output_path() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let file = dir.path().join("data.bin");
    std::fs::write(&file, b"keep me").unwrap();
    let key = master.to_string();
    let path = file.to_str().unwrap();

    // The same path, spelled two ways.
    let indirect = format!("{}/./data.bin", dir.path().to_str().unwrap());
    for output in [path, indirect.as_str()] {
        let args = parse(&["--key", &key, "-i", path, "-o", output]).unwrap();
        let err = sealed(&args).await.unwrap_err();
        assert!(format!("{err:#}").contains("same file"), "{err:#}");
    }
    assert_eq!(std::fs::read(&file).unwrap(), b"keep me");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn stdin_cannot_be_both_the_key_and_the_input() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let args = parse(&["--key", "-", "-i", "-", "-o", out.to_str().unwrap()]).unwrap();
    let err = sealed(&args).await.unwrap_err();
    assert!(format!("{err:#}").contains("both read stdin"), "{err:#}");
    assert!(!out.exists());
}

/// A reader that yields `good` bytes and then fails.
struct FailingReader {
    good: Cursor<Vec<u8>>,
}

impl Read for FailingReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self.good.read(buf)? {
            0 => Err(std::io::Error::other("input broke")),
            n => Ok(n),
        }
    }
}

#[tokio::test]
async fn failed_seal_leaves_no_output_file() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("out.sealed");
    let master = MasterKey::generate().unwrap();
    // Three chunks are written before the input fails.
    let mut input = FailingReader {
        good: Cursor::new(plain(3 * CHUNK + 5)),
    };

    let seal = move |out: &mut dyn std::io::Write| seal_into(&master, 0, &mut input, out);
    let err = super::seal_to_path(seal, &dest).await.unwrap_err();

    assert!(format!("{err:#}").contains("input broke"), "{err:#}");
    assert!(!dest.exists());
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "no temp file is left"
    );
}

#[tokio::test]
async fn a_failed_seal_keeps_the_file_already_at_the_output() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let output = dir.path().join("out.sealed");
    std::fs::write(&output, b"earlier").unwrap();
    let key = master.to_string();
    let args = parse(&[
        "--key",
        &key,
        "-i",
        dir.path().join("missing").to_str().unwrap(),
        "-o",
        output.to_str().unwrap(),
    ])
    .unwrap();

    assert!(sealed(&args).await.is_err());
    assert_eq!(std::fs::read(&output).unwrap(), b"earlier");
}

#[tokio::test]
async fn seal_reports_the_ciphertext_blake3_uri() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let (report, output) = seal_file(&master, dir.path(), &plain(CHUNK + 1), &[])
        .await
        .unwrap();
    let blob = std::fs::read(&output).unwrap();

    assert_eq!(
        report.uri,
        format!("decdn:{}", blake3::hash(&blob).to_hex())
    );
    let header = Header::decode(&blob).unwrap();
    assert_eq!(report.content_id, header.content_id);
    let json: serde_json::Value = serde_json::from_str(&report.json()).unwrap();
    assert_eq!(json["uri"], report.uri);
    assert_eq!(json["content_id"], header.content_id.to_string());
    assert_eq!(json["epochs"], 1);
}

#[test]
fn derive_from_blob_and_from_content_id_agree() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let blob = decdn_seal::seal(&master, 0, b"hello").unwrap();
    let path = dir.path().join("b.sealed");
    // Only the header is read: a file of just the header is enough.
    std::fs::write(&path, blob.get(..HEADER_LEN).unwrap()).unwrap();
    let content_id = Header::decode(&blob).unwrap().content_id.to_string();
    let key = master.to_string();

    let from_blob = derived_key(&derive_args(&[
        "--key",
        &key,
        "--blob",
        path.to_str().unwrap(),
        "--epoch",
        "0",
    ]))
    .unwrap();
    let from_id = derived_key(&derive_args(&[
        "--key",
        &key,
        "--content-id",
        &content_id,
        "--epoch",
        "0",
    ]))
    .unwrap();

    assert_eq!(from_blob, from_id);
    let prefix = format!("seale1_{content_id}_0_");
    assert!(from_blob.starts_with(&prefix), "{from_blob}");
}

/// The parser holds exactly one of `--blob` and `--content-id`: both, or
/// neither, is a usage error before the command runs.
#[test]
fn derive_takes_exactly_one_of_blob_and_content_id() {
    let key = MasterKey::generate().unwrap().to_string();
    let both = parse(&[
        "derive",
        "--key",
        &key,
        "--blob",
        "a",
        "--content-id",
        "b",
        "--epoch",
        "0",
    ])
    .unwrap_err();
    assert_eq!(both.kind(), clap::error::ErrorKind::ArgumentConflict);
    let neither = parse(&["derive", "--key", &key, "--epoch", "0"]).unwrap_err();
    assert_eq!(
        neither.kind(),
        clap::error::ErrorKind::MissingRequiredArgument
    );
    let usage = neither.to_string();
    assert!(usage.contains("--blob"), "{usage}");
    assert!(usage.contains("--content-id"), "{usage}");
    let bad_id = derive_args(&["--key", &key, "--content-id", "zz", "--epoch", "0"]);
    assert!(format!("{:#}", derived_key(&bad_id).unwrap_err()).contains("32 hex"));
}

#[tokio::test]
async fn derive_epoch_n_key_opens_only_epoch_n() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(3 * CHUNK);
    let (_, output) = seal_file(&master, dir.path(), &data, &["--epoch-size", "1"])
        .await
        .unwrap();
    let blob = std::fs::read(&output).unwrap();
    let key = master.to_string();
    let epoch_key = |epoch: &str| {
        let text = derived_key(&derive_args(&[
            "--key",
            &key,
            "--blob",
            output.to_str().unwrap(),
            "--epoch",
            epoch,
        ]))
        .unwrap();
        EpochKey::from_str(&text).unwrap()
    };

    let k1 = epoch_key("1");
    assert_eq!(k1.epoch(), 1);
    // The key of epoch 1 alone cannot open the blob: epochs 0 and 2 have none.
    assert!(open_with(std::slice::from_ref(&k1), &blob).is_err());
    // With the other epochs' keys the whole blob opens, so epoch 1's key
    // opened exactly its chunk.
    let keys = [epoch_key("0"), k1, epoch_key("2")];
    assert_eq!(open_with(&keys, &blob).unwrap(), data);
    // A key derived for epoch 1 under another content id opens nothing here.
    let other = decdn_seal::seal(&master, 1, &data).unwrap();
    let foreign = [
        all_epoch_keys(&master, &other, 3).remove(0),
        epoch_key("1"),
        epoch_key("2"),
    ];
    assert!(open_with(&foreign, &blob).is_err());
}

#[tokio::test]
async fn seal_never_prints_the_master_key() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let master_text = master.to_string();
    let (report, _) = seal_file(&master, dir.path(), &plain(CHUNK), &[])
        .await
        .unwrap();
    let key_body = master_text.trim_start_matches("sealm1_");

    for text in [report.summary(), report.json(), format!("{report:?}")] {
        assert!(!text.contains(key_body), "{text}");
    }
    // Failures do not echo it either.
    let args = parse(&[
        "--key",
        &master_text,
        "-i",
        dir.path().join("missing").to_str().unwrap(),
        "-o",
        dir.path().join("o").to_str().unwrap(),
    ])
    .unwrap();
    let err = format!("{:#}", sealed(&args).await.unwrap_err());
    assert!(!err.contains(key_body), "{err}");
    let bad = parse(&["--key", "sealm1_notakey", "-i", "a", "-o", "b"]).unwrap();
    let err = format!("{:#}", sealed(&bad).await.unwrap_err());
    assert!(!err.contains("notakey"), "{err}");
}

#[tokio::test]
async fn json_needs_a_file_output() {
    let args = parse(&["--key", "sealm1_x", "-i", "a", "-o", "-", "--json"]).unwrap();
    let err = sealed(&args).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("--json needs a file"),
        "{err:#}"
    );
}

#[test]
fn seal_and_derive_do_not_mix_their_flags() {
    assert!(parse(&["--key", "k", "-i", "a", "-o", "b", "derive", "--key", "k"]).is_err());
    assert!(parse(&["--key", "k"]).is_err(), "-i and -o are required");
}

fn open_args(argv: &[&str]) -> OpenArgs {
    match parse(&[&["open"], argv].concat()).unwrap().command {
        Some(SealCommand::Open(open)) => open,
        other => panic!("parsed {other:?}, not open"),
    }
}

/// Opens `blob` into `dir/plain.bin` with `keys` and the `extra` flags.
async fn open_file(
    blob: &Path,
    dir: &Path,
    keys: &[String],
    extra: &[&str],
) -> anyhow::Result<std::path::PathBuf> {
    let output = dir.join("plain.bin");
    let mut argv: Vec<&str> = Vec::new();
    for key in keys {
        argv.extend_from_slice(&["--key", key]);
    }
    argv.extend_from_slice(&["-i", blob.to_str().unwrap(), "-o", output.to_str().unwrap()]);
    argv.extend_from_slice(extra);
    open(&open_args(&argv)).await?;
    Ok(output)
}

#[tokio::test]
async fn open_round_trips_with_the_master_key_or_every_epoch_key() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(3 * CHUNK + 17);
    let (report, blob) = seal_file(&master, dir.path(), &data, &["--epoch-size", "1"])
        .await
        .unwrap();

    let out = open_file(&blob, dir.path(), &[master.to_string()], &[])
        .await
        .unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), data);
    std::fs::remove_file(&out).unwrap();

    let bytes = std::fs::read(&blob).unwrap();
    let keys: Vec<String> = all_epoch_keys(&master, &bytes, report.epochs)
        .iter()
        .map(ToString::to_string)
        .collect();
    let out = open_file(&blob, dir.path(), &keys, &["--hash", &report.uri])
        .await
        .unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), data);
}

#[tokio::test]
async fn open_without_a_later_epoch_key_leaves_no_output() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(2 * CHUNK);
    let (_, blob) = seal_file(&master, dir.path(), &data, &["--epoch-size", "1"])
        .await
        .unwrap();
    let bytes = std::fs::read(&blob).unwrap();
    let first = all_epoch_keys(&master, &bytes, 1)[0].to_string();

    let err = open_file(&blob, dir.path(), &[first], &[])
        .await
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("open the sealed blob"), "{msg}");
    assert!(msg.contains("pass --key with the key for epoch 1"), "{msg}");
    assert!(!dir.path().join("plain.bin").exists());
}

/// A signal that stops `seal open` while the plaintext fills its temp file
/// removes the temp file and leaves the output as it was.
#[tokio::test]
async fn a_stopped_open_leaves_no_plaintext() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let (_, blob) = seal_file(&master, dir.path(), &plain(8 * CHUNK), &[])
        .await
        .unwrap();
    let output = dir.path().join("plain.bin");
    std::fs::write(&output, b"earlier").unwrap();
    let staged = || {
        std::fs::read_dir(dir.path()).unwrap().any(|entry| {
            let name = entry.unwrap().file_name();
            name.to_string_lossy().starts_with(".decdn-staged-")
        })
    };
    let key = master.to_string();
    let (i, o) = (blob.to_str().unwrap(), output.to_str().unwrap());
    let args = open_args(&["--key", &key, "-i", i, "-o", o]);

    // The signal arrives once the temp file exists.
    let stop = std::future::poll_fn(|cx| {
        if staged() {
            return std::task::Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    let err = open_until(&args, stop).await.unwrap_err();

    assert!(err.downcast_ref::<Interrupted>().is_some(), "{err:#}");
    assert!(!staged(), "the temp file is removed");
    assert_eq!(std::fs::read(&output).unwrap(), b"earlier");
}

/// A truncated blob under the right key is not only a key problem, and the
/// error names the file.
#[tokio::test]
async fn a_truncated_blob_is_called_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let (_, blob) = seal_file(&master, dir.path(), &plain(3 * CHUNK), &[])
        .await
        .unwrap();
    let mut bytes = std::fs::read(&blob).unwrap();
    bytes.truncate(2 * CHUNK);
    std::fs::write(&blob, &bytes).unwrap();

    let err = open_file(&blob, dir.path(), &[master.to_string()], &[])
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains("damaged or cut short"), "{msg}");
    assert!(msg.contains(blob.to_str().unwrap()), "{msg}");
}

/// A path without a directory resolves against the current one.
#[test]
fn a_bare_name_resolves_in_the_current_directory() {
    let name = "decdn-no-such-file";
    let resolved = super::resolve(Path::new(name)).unwrap();
    let here = std::env::current_dir().unwrap().canonicalize().unwrap();
    assert_eq!(resolved, here.join(name));
}

#[tokio::test]
async fn open_refuses_a_hash_mismatch_or_a_tampered_blob() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let data = plain(CHUNK + 5);
    let (report, blob) = seal_file(&master, dir.path(), &data, &[]).await.unwrap();
    let key = [master.to_string()];

    let wrong = format!("decdn:{}", blake3::hash(b"other").to_hex());
    let err = open_file(&blob, dir.path(), &key, &["--hash", &wrong])
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("not the --hash"), "{err:#}");
    assert!(
        open_file(&blob, dir.path(), &key, &["--hash", "zz"])
            .await
            .is_err()
    );

    let mut bytes = std::fs::read(&blob).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&blob, &bytes).unwrap();
    let err = open_file(&blob, dir.path(), &key, &[]).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("open the sealed blob"),
        "{err:#}"
    );
    assert!(!dir.path().join("plain.bin").exists());
    let err = open_file(&blob, dir.path(), &key, &["--hash", &report.uri])
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("not the --hash"), "{err:#}");
}

#[tokio::test]
async fn open_refuses_stdin_and_the_input_as_output() {
    let dir = tempfile::tempdir().unwrap();
    let master = MasterKey::generate().unwrap();
    let (_, blob) = seal_file(&master, dir.path(), b"x", &[]).await.unwrap();
    let key = master.to_string();
    let b = blob.to_str().unwrap();

    let err = open(&open_args(&["--key", &key, "-i", "-", "-o", "out"]))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("stdin"), "{err}");
    let err = open(&open_args(&["--key", &key, "-i", b, "-o", b]))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("same file"), "{err}");
    assert!(
        parse(&["open", "-i", b, "-o", "out"]).is_err(),
        "--key is required"
    );
}
