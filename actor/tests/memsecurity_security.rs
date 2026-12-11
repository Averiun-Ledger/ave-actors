use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

use ave_actors_actor::EncryptedKey;
use memsecurity::{EncryptedMem, MemSecurityErr};
use zeroize::Zeroizing;

const PINNED_REVISION: &str = "775bd2f7dfa9f2b577c0f4d8a6c537318100d7db";

struct Deallocation {
    address: usize,
    bytes: Vec<u8>,
}

static DEALLOCATIONS: Mutex<Vec<Deallocation>> = Mutex::new(Vec::new());

thread_local! {
    static CAPTURE_DEALLOCATIONS: Cell<bool> = const { Cell::new(false) };
    static INSIDE_ALLOCATOR: Cell<bool> = const { Cell::new(false) };
}

struct DeallocationAllocator;

unsafe impl GlobalAlloc for DeallocationAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds the global allocator contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        let should_capture = CAPTURE_DEALLOCATIONS.with(Cell::get)
            && !INSIDE_ALLOCATOR.with(Cell::get)
            && layout.size() > 0
            && layout.size() <= 128;
        if should_capture {
            INSIDE_ALLOCATOR.with(|inside| inside.set(true));
            // SAFETY: dealloc receives a live allocation with this layout.
            // Copy it before returning the allocation to the system allocator.
            let bytes = unsafe {
                std::slice::from_raw_parts(pointer, layout.size()).to_vec()
            };
            if let Ok(mut deallocations) = DEALLOCATIONS.lock() {
                deallocations.push(Deallocation {
                    address: pointer as usize,
                    bytes,
                });
            }
            INSIDE_ALLOCATOR.with(|inside| inside.set(false));
        }

        // SAFETY: this is the allocation returned by System with this layout.
        unsafe { System.dealloc(pointer, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: DeallocationAllocator = DeallocationAllocator;

struct CaptureGuard;

impl CaptureGuard {
    fn start() -> Self {
        DEALLOCATIONS
            .lock()
            .expect("deallocation log should not be poisoned")
            .clear();
        CAPTURE_DEALLOCATIONS.with(|capture| capture.set(true));
        Self
    }
}

impl Drop for CaptureGuard {
    fn drop(&mut self) {
        CAPTURE_DEALLOCATIONS.with(|capture| capture.set(false));
    }
}

fn take_deallocations() -> Vec<Deallocation> {
    std::mem::take(
        &mut *DEALLOCATIONS
            .lock()
            .expect("deallocation log should not be poisoned"),
    )
}

fn plaintext(length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| ((index * 29 + 11) % 251 + 1) as u8)
        .collect()
}

fn encrypted(plaintext: &[u8]) -> EncryptedMem {
    let mut secret =
        EncryptedMem::new().expect("secure memory should allocate");
    secret
        .encrypt(&plaintext.to_vec())
        .expect("encryption should work");
    secret
}

fn assert_plaintext_was_not_freed(
    plaintext: &[u8],
    deallocations: &[Deallocation],
) {
    for deallocation in deallocations {
        assert!(
            !deallocation
                .bytes
                .windows(plaintext.len())
                .any(|window| window == plaintext),
            "an intermediate plaintext buffer was freed without zeroization"
        );
    }
}

fn check_generic_decrypt(length: usize) {
    let plaintext = plaintext(length);
    let secret = encrypted(&plaintext);
    let capture = CaptureGuard::start();
    let decrypted: Zeroizing<Vec<u8>> =
        secret.decrypt().expect("decryption should work");
    let address = decrypted.as_ptr() as usize;
    assert_eq!(decrypted.as_slice(), plaintext);
    drop(decrypted);
    drop(capture);

    let deallocations = take_deallocations();
    assert_plaintext_was_not_freed(&plaintext, &deallocations);
    let returned = deallocations
        .iter()
        .find(|deallocation| deallocation.address == address)
        .expect("the returned heap buffer should be deallocated");
    assert!(returned.bytes.len() >= length);
    assert!(returned.bytes[..length].iter().all(|byte| *byte == 0));
}

fn check_fixed_decrypts() {
    let plaintext16 = plaintext(16);
    let secret16 = encrypted(&plaintext16);
    let capture = CaptureGuard::start();
    let decrypted: Zeroizing<[u8; 16]> = secret16
        .decrypt_16byte()
        .expect("16-byte decryption should work");
    assert_eq!(decrypted.as_slice(), plaintext16);
    drop(decrypted);
    drop(capture);
    assert_plaintext_was_not_freed(&plaintext16, &take_deallocations());

    let plaintext32 = plaintext(32);
    let secret32 = encrypted(&plaintext32);
    let capture = CaptureGuard::start();
    let decrypted: Zeroizing<[u8; 32]> = secret32
        .decrypt_32byte()
        .expect("32-byte decryption should work");
    assert_eq!(decrypted.as_slice(), plaintext32);
    drop(decrypted);
    drop(capture);
    assert_plaintext_was_not_freed(&plaintext32, &take_deallocations());
}

fn check_length_errors() {
    let plaintext16 = plaintext(16);
    let secret16 = encrypted(&plaintext16);
    let capture = CaptureGuard::start();
    assert_eq!(
        secret16.decrypt_32byte().unwrap_err(),
        MemSecurityErr::InvalidArrayLength {
            expected: 32,
            found: 16,
        }
    );
    drop(capture);
    assert_plaintext_was_not_freed(&plaintext16, &take_deallocations());

    let plaintext32 = plaintext(32);
    let secret32 = encrypted(&plaintext32);
    let capture = CaptureGuard::start();
    assert_eq!(
        secret32.decrypt_16byte().unwrap_err(),
        MemSecurityErr::InvalidArrayLength {
            expected: 16,
            found: 32,
        }
    );
    drop(capture);
    assert_plaintext_was_not_freed(&plaintext32, &take_deallocations());

    let empty = EncryptedMem::new().expect("secure memory should allocate");
    let capture = CaptureGuard::start();
    assert_eq!(empty.decrypt().unwrap_err(), MemSecurityErr::EncryptionErr);
    drop(capture);
    assert!(take_deallocations().is_empty());
}

#[test]
fn decrypt_does_not_free_plaintext_on_success_or_length_errors() {
    for length in [16, 32, 47] {
        check_generic_decrypt(length);
    }
    check_fixed_decrypts();
    check_length_errors();
}

fn compact(source: &str) -> String {
    source
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect()
}

fn section<'a>(source: &'a str, start: &str, end: &str) -> &'a str {
    let start_index = source
        .find(start)
        .unwrap_or_else(|| panic!("missing source section start: {start}"));
    let remainder = &source[start_index..];
    let end_index = remainder
        .find(end)
        .unwrap_or_else(|| panic!("missing source section end: {end}"));
    &remainder[..end_index]
}

fn assert_structure(source: &str, expected: &[&str]) {
    let source = compact(source);
    for needle in expected {
        assert!(
            source.contains(&compact(needle)),
            "missing pinned implementation structure: {needle}"
        );
    }
}

fn pinned_memsecurity_source() -> (String, PathBuf) {
    let cargo = std::env::var_os("CARGO")
        .unwrap_or_else(|| std::ffi::OsString::from("cargo"));
    let output = Command::new(cargo)
        .args(["metadata", "--locked", "--format-version", "1"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo metadata should run");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout)
        .expect("cargo metadata should emit JSON");
    let package = metadata["packages"]
        .as_array()
        .expect("packages should be an array")
        .iter()
        .find(|package| package["name"] == "memsecurity")
        .expect("memsecurity should be in the dependency graph");
    let source = package["source"].as_str().expect("source should be text");
    assert!(
        source.contains(&format!("rev={PINNED_REVISION}")),
        "memsecurity is not selected by the requested revision: {source}"
    );
    assert!(
        source.ends_with(&format!("#{PINNED_REVISION}")),
        "memsecurity is not locked to the requested commit: {source}"
    );
    let manifest = package["manifest_path"]
        .as_str()
        .expect("manifest path should be text");
    let source_path = Path::new(manifest)
        .parent()
        .expect("manifest should have a parent")
        .join("src/encrypted_mem.rs");
    let source_text = std::fs::read_to_string(&source_path)
        .expect("pinned memsecurity source should be readable");
    (source_text, source_path)
}

#[test]
fn pinned_source_wipes_decryption_kek_and_hasher_paths() {
    let (source, source_path) = pinned_memsecurity_source();
    assert!(
        source_path.ends_with("src/encrypted_mem.rs"),
        "unexpected memsecurity source path: {}",
        source_path.display()
    );
    assert!(!source.contains("ZeroizeBytes::new_with_data"));

    assert_structure(
        section(&source, "pub fn decrypt(&self)", "pub fn blake3_hmac"),
        &[
            "MemSecurityResult<Zeroizing<Vec<u8>>>",
            "Zeroizing::new(vec![0u8; self.plaintext_len()?])",
            "self.decrypt_into(&mut plaintext)?",
        ],
    );
    assert_structure(
        section(
            &source,
            "fn decrypt_array<const N: usize>",
            "fn with_decrypted_array",
        ),
        &[
            "Zeroizing::new([0u8; N])",
            "self.decrypt_array_into(&mut plaintext)?",
        ],
    );
    assert_structure(
        section(
            &source,
            "fn decrypt_array_into<const N: usize>",
            "fn plaintext_len",
        ),
        &[
            "if plaintext_len != N",
            "MemSecurityErr::InvalidArrayLength",
            "self.decrypt_into(plaintext)",
        ],
    );
    assert_structure(
        section(&source, "pub(super) fn decrypt_into", "/// Sign a message"),
        &[
            "InOutBuf::new(body, plaintext)",
            "decrypt_inout_detached",
            "if outcome.is_err() { plaintext.zeroize(); }",
        ],
    );
    assert_structure(
        section(&source, "fn kek_into", "// SAFETY: the block is owned"),
        &[
            "hasher.update(self.as_slice())",
            "hasher.zeroize();",
            "reader.zeroize();",
        ],
    );
    assert_structure(
        section(&source, "fn with_kek", "/// Builds the cipher"),
        &["LockedKek::new(&mut kek)", "SEALING_KEY.kek_into(&mut kek)"],
    );
    assert_structure(
        section(&source, "fn cipher", "/// The KEK, locked"),
        &["AsconAead128::new(&key)", "key.zeroize();"],
    );
    assert_structure(
        section(&source, "impl Drop for LockedKek", "#[cfg(test)]"),
        &["memsec::munlock", "self.0.iter().all(|&byte| byte == 0)"],
    );
    assert_structure(
        section(
            &source,
            "impl<const SEALING_KEY_SIZE: usize> Drop",
            "impl EncryptedMem",
        ),
        &["self.zeroize();", "memsec::free(self.0)"],
    );

    let hashes =
        section(&source, "pub fn blake3_hmac", "pub fn decrypt_16byte");
    assert_structure(
        hashes,
        &[
            "blake3::Hasher::new_keyed(kek)",
            "blake3::Hasher::new_derive_key(plaintext)",
        ],
    );
    let hashes = compact(hashes);
    assert_eq!(hashes.matches("hasher.zeroize();").count(), 3);
    assert_eq!(hashes.matches("reader.zeroize();").count(), 1);
}

#[test]
fn encrypted_key_and_hash_helpers_use_the_wiped_paths() {
    let original = [0x5au8; 32];
    let encrypted = EncryptedKey::new(&original).expect("key should encrypt");
    let decrypted = encrypted.key().expect("key should decrypt");
    assert_eq!(*decrypted, original);
    drop(decrypted);
    let cloned = encrypted.clone();
    assert_eq!(*cloned.key().expect("clone should decrypt"), original);

    let hmac = EncryptedMem::blake3_hmac(*b"message!");
    assert_eq!(hmac, EncryptedMem::blake3_hmac(*b"message!"));
    assert_eq!(
        hmac,
        EncryptedMem::blake3_keyed_hash_with_array(&[*b"mess", *b"age!"])
    );
    assert_ne!(hmac, EncryptedMem::blake3_hmac(*b"different"));
    assert_eq!(
        EncryptedMem::blake3_hkdf("context"),
        EncryptedMem::blake3_hkdf("context")
    );
}
