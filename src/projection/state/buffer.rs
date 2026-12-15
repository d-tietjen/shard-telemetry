//! Fixed states fit in the existing projection value slot. Longer text
//! has one independent allocation. Both forms expose identical pack bytes.

use super::ProjectionState;

// Leave room for the length and discriminant within four machine words.
// Count and empty states also fit on 32-bit targets.
const INLINE: usize = 4 * size_of::<usize>() - 4;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Payload {
    Inline { len: u8, storage: [u8; INLINE] },
    Long(Box<[u8]>),
}

impl Payload {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Inline { len, storage } => &storage[..usize::from(*len)],
            Self::Long(buffer) => buffer,
        }
    }

    fn join(prefix: &[u8], tail: &[u8]) -> Self {
        let len = prefix.len() + tail.len();
        if len <= INLINE {
            let mut storage = [0; INLINE];
            storage[..prefix.len()].copy_from_slice(prefix);
            storage[prefix.len()..len].copy_from_slice(tail);
            Self::Inline {
                len: len as u8,
                storage,
            }
        } else {
            let mut bytes = Vec::with_capacity(len);
            bytes.extend_from_slice(prefix);
            bytes.extend_from_slice(tail);
            Self::Long(bytes.into_boxed_slice())
        }
    }
}

impl ProjectionState {
    pub(super) fn from_parts(prefix: &[u8], tail: &[u8]) -> Self {
        Self(Payload::join(prefix, tail))
    }

    pub(in crate::projection) fn from_bytes(bytes: &[u8]) -> Self {
        Self::from_parts(&[], bytes)
    }

    pub(in crate::projection) fn as_bytes(&self) -> &[u8] {
        self.0.bytes()
    }

    /// A replacement with the same charge can reuse a long text buffer.
    pub(in crate::projection) fn overwrite_long(&mut self, next: &[u8]) -> bool {
        if let Payload::Long(storage) = &mut self.0
            && storage.len() == next.len()
        {
            storage.copy_from_slice(next);
            return true;
        }
        false
    }

    /// The slot already includes short payloads. Only spilled bytes add
    /// to a group, owned result or independent destination's heap charge.
    pub(in crate::projection) fn heap_for(len: usize) -> usize {
        if len <= INLINE { 0 } else { len }
    }

    pub(in crate::projection) fn heap_bytes(&self) -> usize {
        match &self.0 {
            Payload::Inline { .. } => 0,
            Payload::Long(bytes) => bytes.len(),
        }
    }
}

// Preserve the serialized byte sequence, independent of pointer width.
pub(super) fn serialize<S: serde::Serializer>(
    value: &Payload,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(value.bytes(), serializer)
}

pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Payload, D::Error> {
    let bytes: Vec<u8> = serde::Deserialize::deserialize(deserializer)?;
    Ok(if bytes.len() <= INLINE {
        Payload::join(&[], &bytes)
    } else {
        Payload::Long(bytes.into_boxed_slice())
    })
}
