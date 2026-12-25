//! `#[serde(with = "...")]` helpers that encode `Bytes` as a length and raw
//! bytes. (The `bytes` crate's own serde support is an extra feature that the
//! workspace does not enable.)

use std::fmt;

use bytes::Bytes;
use serde::de::{Error, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

struct Blob(Bytes);

struct BlobRef<'a>(&'a Bytes);

impl Serialize for BlobRef<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(self.0)
    }
}

impl<'de> Deserialize<'de> for Blob {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct BlobVisitor;
        impl Visitor<'_> for BlobVisitor {
            type Value = Blob;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a byte string")
            }
            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<Blob, E> {
                Ok(Blob(Bytes::copy_from_slice(v)))
            }
        }
        d.deserialize_bytes(BlobVisitor)
    }
}

/// For a `Bytes` field.
pub(super) mod blob {
    use super::*;

    pub fn serialize<S: Serializer>(v: &Bytes, s: S) -> Result<S::Ok, S::Error> {
        BlobRef(v).serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Bytes, D::Error> {
        Ok(Blob::deserialize(d)?.0)
    }
}

/// For a `Vec<Bytes>` field.
pub(super) mod blobs {
    use super::*;

    pub fn serialize<S: Serializer>(v: &[Bytes], s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(v.iter().map(BlobRef))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Bytes>, D::Error> {
        let items = Vec::<Blob>::deserialize(d)?;
        Ok(items.into_iter().map(|b| b.0).collect())
    }
}

/// For a `Vec<(Bytes, Bytes)>` field.
pub(super) mod pairs {
    use super::*;

    pub fn serialize<S: Serializer>(v: &[(Bytes, Bytes)], s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(v.iter().map(|(a, b)| (BlobRef(a), BlobRef(b))))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<(Bytes, Bytes)>, D::Error> {
        let items = Vec::<(Blob, Blob)>::deserialize(d)?;
        Ok(items.into_iter().map(|(a, b)| (a.0, b.0)).collect())
    }
}

/// For a `Vec<Option<Bytes>>` field.
pub(super) mod optional_blobs {
    use super::*;

    pub fn serialize<S: Serializer>(v: &[Option<Bytes>], s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(v.iter().map(|b| b.as_ref().map(BlobRef)))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Option<Bytes>>, D::Error> {
        let items = Vec::<Option<Blob>>::deserialize(d)?;
        Ok(items.into_iter().map(|b| b.map(|b| b.0)).collect())
    }
}
