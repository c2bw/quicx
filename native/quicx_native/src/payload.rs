//! Bytes that an operation takes from the caller.
use rustler::env::SavedTerm;
use rustler::{Binary, OwnedEnv, Term};

/// Larger binaries are referenced instead of copied.
const MAX_INLINE: usize = 4096;

pub enum Payload {
    Inline(Vec<u8>),
    /// Shares the caller's reference-counted binary.
    Shared(OwnedEnv, SavedTerm, usize),
}

impl Payload {
    /// `None` if the term is not a binary.
    pub fn new(term: Term<'_>) -> Option<Self> {
        let binary = Binary::from_term(term).ok()?;
        if binary.len() <= MAX_INLINE {
            return Some(Self::Inline(binary.as_slice().to_vec()));
        }
        let env = OwnedEnv::new();
        let saved = env.save(term);
        Some(Self::Shared(env, saved, binary.len()))
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Shared(_, _, len) => *len,
        }
    }

    /// Takes `&mut self` because an `OwnedEnv` can move between threads but not be
    /// shared by them.
    pub fn with<T>(&mut self, f: impl FnOnce(&[u8]) -> T) -> T {
        match self {
            Self::Inline(bytes) => f(bytes),
            Self::Shared(env, saved, _) => env.run(|env| {
                let binary = Binary::from_term(saved.load(env));
                f(binary.as_ref().map_or(&[], |binary| binary.as_slice()))
            }),
        }
    }
}
