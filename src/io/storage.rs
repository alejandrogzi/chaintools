// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

use std::fs::File;
use std::io::Read;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use crate::ChainError;
use crate::io::pack::{self, Format};

#[cfg(feature = "mmap")]
use memmap2::Mmap;

/// Shared byte storage for zero-copy parsing with lifetime safety.
///
/// Wraps either a memory-mapped file or owned bytes in an Arc pointer,
/// allowing multiple zero-copy references to share the same underlying
/// storage safely without lifetime concerns.
///
/// # Variants
///
/// * `Mmap` - Memory-mapped file (requires `mmap` feature)
/// * `Owned` - Owned buffer in an Arc pointer
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::storage::SharedBytes;
///
/// // Create from owned data
/// let data = vec![1, 2, 3, 4, 5];
/// let storage = SharedBytes::from_owned(data);
///
/// // Memory-mapped file (requires mmap feature)
/// // let mmap_storage = SharedBytes::from_mmap(mmap);
/// ```
#[derive(Debug, Clone)]
pub enum SharedBytes {
    #[cfg(feature = "mmap")]
    Mmap(Arc<Mmap>),
    Owned(Arc<Vec<u8>>),
}

impl SharedBytes {
    /// Returns the entire buffer as a byte slice.
    ///
    /// This provides a view into the underlying storage, whether it is a
    /// memory-mapped file or an owned vector.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::storage::SharedBytes;
    ///
    /// let data = vec![10, 20, 30];
    /// let shared_bytes = SharedBytes::from_owned(data);
    ///
    /// assert_eq!(shared_bytes.as_slice(), &[10, 20, 30]);
    /// ```
    pub fn as_slice(&self) -> &[u8] {
        match self {
            #[cfg(feature = "mmap")]
            SharedBytes::Mmap(m) => &m[..],
            SharedBytes::Owned(buf) => buf.as_slice(),
        }
    }

    #[cfg(feature = "mmap")]
    /// Creates a `SharedBytes` instance from a memory map.
    ///
    /// This is used to wrap a memory-mapped file in a reference-counted
    /// pointer, allowing for safe, zero-copy sharing of the data.
    ///
    /// This function is only available when the `mmap` feature is enabled.
    ///
    /// # Arguments
    ///
    /// * `mmap` - Memory-mapped file to wrap
    ///
    /// # Output
    ///
    /// Returns a new `SharedBytes` instance
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::storage::SharedBytes;
    /// use memmap2::Mmap;
    ///
    /// let file = std::fs::File::open("data.bin")?;
    /// let mmap = unsafe { Mmap::map(&file)? };
    /// let shared = SharedBytes::from_mmap(mmap);
    /// ```
    pub(crate) fn from_mmap(mmap: Mmap) -> Self {
        SharedBytes::Mmap(Arc::new(mmap))
    }

    /// Creates a `SharedBytes` instance from an owned `Vec<u8>`.
    ///
    /// The vector is wrapped in a reference-counted pointer to allow for
    /// cheap, lifetime-safe cloning and sharing.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::storage::SharedBytes;
    ///
    /// let data = vec![1, 2, 3, 4, 5];
    /// let shared_bytes = SharedBytes::from_owned(data);
    ///
    /// assert_eq!(shared_bytes.as_slice(), &[1, 2, 3, 4, 5]);
    /// ```
    pub fn from_owned(data: Vec<u8>) -> Self {
        SharedBytes::Owned(Arc::new(data))
    }

    /// Loads the text of a file: mapped if it is plain (with the `mmap`
    /// feature), unpacked into memory on `threads` threads if it is compressed.
    ///
    /// The format, which is returned as well, follows from the first bytes of
    /// the file, not from its name.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chaintools::io::storage::{SharedBytes, default_threads};
    ///
    /// let (format, bytes) = SharedBytes::from_path("in.chain.zst", default_threads())?;
    /// println!("{format:?}, {} bytes of text", bytes.as_slice().len());
    /// # Ok::<(), chaintools::ChainError>(())
    /// ```
    pub fn from_path<P: AsRef<Path>>(
        path: P,
        threads: usize,
    ) -> Result<(Format, Self), ChainError> {
        let file = open_file(path.as_ref())?;
        #[cfg(feature = "mmap")]
        let same = file.metadata()?.is_file().then(|| file.try_clone());
        let (format, mut text) = unpack(file, threads)?;
        #[cfg(feature = "mmap")]
        if let (Format::Plain, Some(file)) = (format, same) {
            let mmap = unsafe { memmap2::MmapOptions::new().map(&file?)? };
            return Ok((format, SharedBytes::from_mmap(mmap)));
        }
        let mut data = Vec::new();
        text.read_to_end(&mut data)?;
        Ok((format, SharedBytes::from_owned(data)))
    }
}

/// Text that is read from somewhere, whatever it was compressed with.
pub type Text = Box<dyn Read + Send>;

/// Opens a file for reading its text, plain or compressed.
///
/// The format, which is returned as well, follows from the first bytes of the
/// file, not from its name. Compressed data is unpacked on up to `threads`
/// threads; see [`pack::reader`]. A damaged or cut-off file is an error at the
/// place where the damage is.
///
/// # Examples
///
/// ```no_run
/// use chaintools::io::storage::{default_threads, open_text};
/// use std::io::Read;
///
/// let (_, mut text) = open_text("in.chain.gz", default_threads())?;
/// let mut chains = String::new();
/// text.read_to_string(&mut chains)?;
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub fn open_text<P: AsRef<Path>>(path: P, threads: usize) -> Result<(Format, Text), ChainError> {
    unpack(open_file(path.as_ref())?, threads)
}

/// Opens a file. One without any bytes is an error if its name says that it is
/// compressed: only a program that failed leaves such a file.
fn open_file(path: &Path) -> Result<File, ChainError> {
    let file = File::open(path)?;
    let there = file.metadata()?;
    if there.is_file() && there.len() == 0 && Format::of_name(path) != Format::Plain {
        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
    }
    Ok(file)
}

/// [`pack::reader`] with this crate's error for what the build cannot read.
fn unpack(from: impl Read + Send + 'static, threads: usize) -> Result<(Format, Text), ChainError> {
    pack::reader(from, threads).map_err(|err| match err.kind() {
        std::io::ErrorKind::Unsupported => ChainError::Unsupported {
            msg: err.to_string().into(),
        },
        _ => err.into(),
    })
}

/// The threads for compressed data if the caller has no number of its own: the
/// machine's, at most 8.
pub fn default_threads() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get().min(8))
}

/// A lightweight, clonable view into a subsection of a `SharedBytes` buffer.
///
/// This struct holds a reference-counted pointer to the underlying storage
/// and a `Range` indicating the specific slice it represents. This makes it
/// cheap to pass around, as it doesn't own the actual data.
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::storage::{ByteSlice, SharedBytes};
///
/// let storage = SharedBytes::from_owned(vec![0, 10, 20, 30, 40]);
///
/// // Create a slice representing the bytes 10, 20, 30
/// let byte_slice = ByteSlice::new(storage, 1..4);
///
/// assert_eq!(byte_slice.as_bytes(), &[10, 20, 30]);
///
/// // Clones are cheap
/// let another_slice = byte_slice.clone();
/// assert_eq!(another_slice.as_bytes(), &[10, 20, 30]);
/// ```
#[derive(Debug, Clone)]
pub struct ByteSlice {
    storage: SharedBytes,
    range: Range<usize>,
}

impl ByteSlice {
    /// Creates a new `ByteSlice`.
    ///
    /// This is a lightweight operation, as it only clones the reference
    /// to the underlying storage and stores the range.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::storage::{ByteSlice, SharedBytes};
    ///
    /// let storage = SharedBytes::from_owned(vec![0, 10, 20, 30, 40]);
    ///
    /// // Create a slice representing the bytes 10, 20, 30
    /// let byte_slice = ByteSlice::new(storage, 1..4);
    ///
    /// assert_eq!(byte_slice.as_bytes(), &[10, 20, 30]);
    /// ```
    pub fn new(storage: SharedBytes, range: Range<usize>) -> Self {
        ByteSlice { storage, range }
    }

    /// Returns the byte slice represented by this `ByteSlice`.
    ///
    /// This method provides a view into the portion of the underlying
    /// storage that this slice represents.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::storage::{ByteSlice, SharedBytes};
    ///
    /// let storage = SharedBytes::from_owned(vec![0, 10, 20, 30, 40]);
    /// let byte_slice = ByteSlice::new(storage, 1..4);
    ///
    /// assert_eq!(byte_slice.as_bytes(), &[10, 20, 30]);
    /// ```
    pub fn as_bytes(&self) -> &[u8] {
        &self.storage.as_slice()[self.range.clone()]
    }

    /// Attempts to convert the byte slice to a UTF-8 string slice.
    ///
    /// This will return `Some(&str)` if the slice contains valid UTF-8,
    /// and `None` otherwise.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use chaintools::io::storage::{ByteSlice, SharedBytes};
    ///
    /// // A slice with valid UTF-8
    /// let storage1 = SharedBytes::from_owned(b"hello world".to_vec());
    /// let slice1 = ByteSlice::new(storage1, 6..11);
    /// assert_eq!(slice1.as_str(), Some("world"));
    ///
    /// // A slice with invalid UTF-8
    /// let storage2 = SharedBytes::from_owned(vec![0, 128, 255]);
    /// let slice2 = ByteSlice::new(storage2, 0..3);
    /// assert_eq!(slice2.as_str(), None);
    /// ```
    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(self.as_bytes()).ok()
    }
}

/// Checks if a file path has a `.gz` extension.
///
/// This is a small helper to tell files by their name alone. Readers of this
/// crate do not use it: they look at the first bytes of a file.
///
/// # Examples
///
/// ```ignore
/// use std::path::Path;
/// use chaintools::io::storage::is_gz_path;
///
/// assert!(is_gz_path(Path::new("some/file.txt.gz")));
/// assert!(!is_gz_path(Path::new("another/file.txt")));
/// assert!(!is_gz_path(Path::new("no_extension")));
/// ```
pub fn is_gz_path(path: &std::path::Path) -> bool {
    path.extension().is_some_and(|ext| ext == "gz")
}

/// Constructs a `ChainError::Unsupported` for when the `gzip` feature is needed.
///
/// This provides a consistent error message for operations that require
/// gzip support when the feature is not compiled in.
///
/// # Examples
///
/// ```ignore
/// use chaintools::io::storage::gzip_feature_error;
/// use chaintools::ChainError;
///
/// let error = gzip_feature_error();
///
/// match error {
///     ChainError::Unsupported { msg } => {
///         assert_eq!(msg, "gzip support disabled; enable the `gzip` feature");
///     },
///     _ => panic!("Expected an Unsupported error"),
/// }
/// ```
pub fn gzip_feature_error() -> ChainError {
    ChainError::Unsupported {
        msg: "gzip support disabled; enable the `gzip` feature".into(),
    }
}
