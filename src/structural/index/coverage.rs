//! Borrow the immutable frame index for rejection only. A positive bit is
//! always a candidate. The caller still tests the original row predicate.

use super::*;
use crate::{CaseSensitivity, LogPredicate, LogQuery, TextMatchKind};

impl EmbeddedFrameIndex {
    pub(crate) fn might_match(&self, query: &LogQuery) -> bool {
        query.terms.iter().all(|term| self.may_have_term(term))
            && query
                .exact_fields
                .iter()
                .all(|f| self.may_have_field(&f.key, &f.value))
            && self.may_satisfy(&query.predicate)
    }

    fn may_have_term(&self, term: &str) -> bool {
        // The persisted index uses Unicode lowercase. Stay conservative
        // outside ASCII and fold mixed case without allocating a String.
        !term.is_ascii()
            || self
                .term_membership
                .might_contain_hash(hash_bytes(term.bytes().map(|b| b.to_ascii_lowercase())))
    }

    fn may_have_token(&self, token: &str) -> bool {
        // ClickHouse tokens can contain underscores. Each nonempty ASCII
        // component has to occur as an alphanumeric index term.
        !token.is_ascii()
            || token.split('_').all(|s| {
                s.is_empty()
                    || !s.bytes().all(|b| b.is_ascii_alphanumeric())
                    || self.may_have_term(s)
            })
    }

    fn may_have_field(&self, key: &str, value: &str) -> bool {
        // Tenant may exist only in the validated append header.
        key == "resource.loki.tenant"
            || self
                .field_membership
                .might_contain_pair(key.as_bytes(), value.as_bytes())
    }

    fn may_satisfy(&self, predicate: &LogPredicate) -> bool {
        use LogPredicate::*;
        match predicate {
            MatchNone => false,
            Term(term) => self.may_have_term(term),
            MessageToken { value, .. } => self.may_have_token(value),
            MessagePhrase { terms, .. } => terms.iter().all(|t| self.may_have_token(t)),
            Field { key, matcher }
                if matcher.kind == TextMatchKind::Exact
                    && matcher.case_sensitivity == CaseSensitivity::Sensitive =>
            {
                self.may_have_field(key, &matcher.value)
            }
            FieldIn { key, values } => values.iter().any(|v| self.may_have_field(key, v)),
            And(children) => children.iter().all(|part| self.may_satisfy(part)),
            Or(children) => children.iter().any(|part| self.may_satisfy(part)),
            // Membership cannot establish a positive match, even when all
            // required bits are set. In particular, never invert that result.
            _ => true,
        }
    }
}
