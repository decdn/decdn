# /// script
# requires-python = ">=3.11"
# dependencies = ["cryptography==46.0.3", "dilithium-py==1.4.0", "kyber-py==1.2.0"]
# ///
"""Known-answer vectors of the sealed-blob format and the grant format.

This script implements both formats from their specification, with no code in
common with the Rust crate, and prints `vectors.txt`:

    uv run --script crates/seal/testdata/vectors.py > crates/seal/testdata/vectors.txt

Every input is fixed and every step is deterministic, so the output changes only
when a format does. A change to `vectors.txt` is a change to a format.
"""

import hashlib
import hmac
import struct

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from dilithium_py.ml_dsa import ML_DSA_44
from kyber_py.ml_kem import ML_KEM_768

CHUNK = 64 * 1024

MASTER = bytes(range(32))
CONTENT_ID = bytes(range(0x40, 0x50))
SERVER_SEED = b"\x09" * 32
RECIPIENT_SECRET = b"\x01" * 32


def hkdf_extract(salt: bytes, ikm: bytes) -> bytes:
    return hmac.digest(salt or b"\0" * 32, ikm, "sha256")


def hkdf_expand(prk: bytes, info: bytes, length: int) -> bytes:
    out, block, counter = b"", b"", 1
    while len(out) < length:
        block = hmac.digest(prk, block + info + bytes([counter]), "sha256")
        out, counter = out + block, counter + 1
    return out[:length]


def epoch_key(epoch: int) -> bytes:
    info = b"decdn-seal epoch key" + struct.pack("<Q", epoch)
    return hkdf_expand(hkdf_extract(CONTENT_ID, MASTER), info, 32)


def sealed_blob(plaintext: bytes, epoch_chunks: int) -> bytes:
    """The header, then each 64 KiB chunk under its epoch's key."""
    header = b"DSEAL1" + struct.pack("<I", epoch_chunks) + CONTENT_ID
    chunks = [plaintext[i : i + CHUNK] for i in range(0, len(plaintext), CHUNK)] or [b""]
    out = header
    for index, chunk in enumerate(chunks):
        epoch = index // epoch_chunks if epoch_chunks else 0
        final = index == len(chunks) - 1
        nonce = struct.pack("<Q", index) + b"\0\0\0" + bytes([final])
        out += ChaCha20Poly1305(epoch_key(epoch)).encrypt(nonce, chunk, header)
    return out


# X-Wing (draft-connolly-cfrg-xwing-kem): X25519 + ML-KEM-768.


def xwing_keys(secret: bytes):
    expanded = hashlib.shake_256(secret).digest(96)
    ek, _ = ML_KEM_768.key_derive(expanded[:64])
    x = X25519PrivateKey.from_private_bytes(expanded[64:])
    return ek + x.public_key().public_bytes_raw()


def xwing_encapsulate(public: bytes, seed: bytes) -> tuple[bytes, bytes]:
    ek, pk_x = public[:1184], public[1184:]
    ss_m, ct_m = ML_KEM_768._encaps_internal(ek, seed[:32])
    ephemeral = X25519PrivateKey.from_private_bytes(seed[32:])
    ct_x = ephemeral.public_key().public_bytes_raw()
    ss_x = ephemeral.exchange(X25519PublicKey.from_public_bytes(pk_x))
    ss = hashlib.sha3_256(ss_m + ss_x + ct_x + pk_x + b"\\.//^\\").digest()
    return ss, ct_m + ct_x


def hpke_seal(public: bytes, info: bytes, aad: bytes, plaintext: bytes) -> bytes:
    """RFC 9180 base mode, single shot: X-Wing, HKDF-SHA256, ChaCha20-Poly1305."""
    suite = b"HPKE" + struct.pack(">HHH", 0x647A, 0x0001, 0x0003)

    def extract(salt: bytes, label: bytes, ikm: bytes) -> bytes:
        return hkdf_extract(salt, b"HPKE-v1" + suite + label + ikm)

    def expand(prk: bytes, label: bytes, context: bytes, length: int) -> bytes:
        labeled = struct.pack(">H", length) + b"HPKE-v1" + suite + label + context
        return hkdf_expand(prk, labeled, length)

    shared, encapped = xwing_encapsulate(public, b"\x05" * 64)
    context = b"\0" + extract(b"", b"psk_id_hash", b"") + extract(b"", b"info_hash", info)
    secret = extract(shared, b"secret", b"")
    key = expand(secret, b"key", context, 32)
    nonce = expand(secret, b"base_nonce", context, 12)
    return encapped + ChaCha20Poly1305(key).encrypt(nonce, plaintext, aad)


def server_keys():
    prk = hkdf_extract(b"", SERVER_SEED)
    ed = Ed25519PrivateKey.from_private_bytes(
        hkdf_expand(prk, b"decdn-seal server key ed25519", 32)
    )
    pk, sk = ML_DSA_44.key_derive(hkdf_expand(prk, b"decdn-seal server key ml-dsa-44", 32))
    return ed, pk, sk


def grant(epoch: int) -> bytes:
    """The epoch, the epoch key wrapped to the recipient, then both signatures."""
    binding = CONTENT_ID + struct.pack("<Q", epoch)
    wrapped = hpke_seal(
        xwing_keys(RECIPIENT_SECRET), b"decdn-seal grant", binding, epoch_key(epoch)
    )
    message = b"decdn-seal grant signature" + binding + wrapped
    ed, _, sk = server_keys()
    signature = ed.sign(message) + ML_DSA_44.sign(sk, message, deterministic=True)
    return struct.pack("<Q", epoch) + wrapped + signature


def main() -> None:
    # Two epochs of two chunks, then one of a short chunk.
    plaintext = bytes(i % 251 for i in range(4 * CHUNK + 5))
    blob = sealed_blob(plaintext, 2)
    ed, pk, _ = server_keys()
    verifying = ed.public_key().public_bytes_raw() + pk
    vectors = {
        "master": MASTER,
        "content_id": CONTENT_ID,
        "epoch_key_0": epoch_key(0),
        "epoch_key_7": epoch_key(7),
        "blob_header": blob[:26],
        "blob_sha256": hashlib.sha256(blob).digest(),
        "empty_blob": sealed_blob(b"", 0),
        "server_seed": SERVER_SEED,
        "server_key_sha256": hashlib.sha256(verifying).digest(),
        "recipient_secret": RECIPIENT_SECRET,
        "recipient_key_sha256": hashlib.sha256(xwing_keys(RECIPIENT_SECRET)).digest(),
        "grant_7": grant(7),
    }
    print("# Written by vectors.py. Do not edit.")
    for name, value in vectors.items():
        print(f"{name} = {value.hex()}")


if __name__ == "__main__":
    main()
