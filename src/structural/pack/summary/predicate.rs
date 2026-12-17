//! Three outcomes per canonical layout. Unknown survives negation and can
//! only be discarded by a decisive sibling. No fingerprint proves a hit.
use super::*;
use crate::query::{clickhouse_token_separator, message_has_term, message_only_predicate_matches};
use crate::{LogPredicate, TextMatchKind};

fn and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

impl Shape<'_> {
    pub(super) fn matches(self, query: &LogQuery, filter: &[u8]) -> TelemetryResult<Option<bool>> {
        let mut result = Some(true);
        for term in &query.terms {
            result = and(result, self.term(term)?);
            if result == Some(false) {
                return Ok(result);
            }
        }
        Ok(and(result, self.predicate(&query.predicate, filter)?))
    }

    pub(super) fn predicate(
        self,
        predicate: &LogPredicate,
        filter: &[u8],
    ) -> TelemetryResult<Option<bool>> {
        use LogPredicate::*;
        match predicate {
            MatchAll => Ok(Some(true)),
            MatchNone => Ok(Some(false)),
            And(children) | Or(children) => {
                let all = matches!(predicate, And(_));
                let mut result = Some(all);
                for child in children {
                    match self.predicate(child, filter)? {
                        Some(value) if value != all => return Ok(Some(value)),
                        None => result = None,
                        _ => {}
                    }
                }
                Ok(result)
            }
            Not(child) => Ok(self.predicate(child, filter)?.map(|v| !v)),
            // The raw sentinel has no fixed text. Only a negative whole
            // token test proves anything about an arbitrary raw message.
            MessageToken { value, .. } if self.literals.is_empty() => {
                Ok(words::excludes(filter, value).then_some(false))
            }
            MessagePhrase { terms, .. } if self.literals.is_empty() => Ok(terms
                .iter()
                .any(|v| words::excludes(filter, v))
                .then_some(false)),
            _ if self.literals.is_empty() => Ok(None),
            Term(term) => self.term(term),
            MessageFuzzy { value, .. } if value.len() > crate::query::STACK_FUZZY_TERM_BYTES => {
                Ok(None)
            }
            Message(matcher) if !matcher.value.is_ascii() => Ok(None),
            _ if self.slots == 0 => self.literals(false, true, |s, _, _| {
                message_only_predicate_matches(predicate, s)
            }),
            MessageToken { value, .. } => self.literal_token(
                predicate,
                self.excludes(value) || words::excludes(filter, value),
            ),
            MessageTokenPrefix { value, .. } => self.literal_token(
                predicate,
                self.flags & DIGITS != 0 && value.bytes().any(|b| !b.is_ascii_digit()),
            ),
            MessageTokenRegex(_) | MessageFuzzy { .. } => self.literal_token(predicate, false),
            MessagePhrase { terms, max_gap, .. } => {
                // A possibly matching slot could alter even the partial
                // overlap state of the exact phrase scanner.
                if terms.iter().any(|term| !self.excludes(term)) {
                    return Ok(None);
                }
                self.literal_token(predicate, *max_gap == 0)
            }
            Message(matcher) => {
                let absent =
                    self.flags & DIGITS != 0 && !matcher.value.bytes().any(|b| b.is_ascii_digit());
                match matcher.kind {
                    TextMatchKind::Contains => self.literals(false, absent, |s, _, _| {
                        message_only_predicate_matches(predicate, s)
                    }),
                    TextMatchKind::Prefix | TextMatchKind::Suffix => {
                        self.literals(false, false, |s, first, last| {
                            if (first && matcher.kind == TextMatchKind::Prefix)
                                || (last && matcher.kind == TextMatchKind::Suffix)
                            {
                                message_only_predicate_matches(predicate, s)
                            } else {
                                Some(false)
                            }
                        })
                    }
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }

    fn excludes(self, value: &str) -> bool {
        (self.flags & DIGITS != 0 && value.bytes().any(|b| !b.is_ascii_digit()))
            || (self.flags & TOKEN != 0 && !value.bytes().any(|b| b.is_ascii_digit()))
    }

    fn term(self, term: &str) -> TelemetryResult<Option<bool>> {
        if self.literals.is_empty() || !term.is_ascii() {
            return Ok(None);
        }
        self.literals(true, self.excludes(term), |s, _, _| {
            Some(message_has_term(s, term))
        })
    }

    fn literal_token(
        self,
        predicate: &LogPredicate,
        absent: bool,
    ) -> TelemetryResult<Option<bool>> {
        self.literals(true, absent, |s, _, _| {
            message_only_predicate_matches(predicate, s)
        })
    }

    fn literals(
        self,
        tokens: bool,
        excludes_slots: bool,
        mut matches: impl FnMut(&str, bool, bool) -> Option<bool>,
    ) -> TelemetryResult<Option<bool>> {
        let mut at = 0;
        let count = read_usize(self.literals, &mut at)?;
        let slots = usize::from(self.slots);
        let mut found = false;
        for i in 0..count {
            let raw = read_bytes(self.literals, &mut at)?;
            let s = std::str::from_utf8(raw).map_err(|_| invalid())?;
            if !s.is_ascii() {
                return Ok(None);
            }
            if self.slots == 0 {
                return Ok(matches(s, true, true));
            }
            // Variable fragments are ASCII template tokens. A neighboring
            // Unicode letter can extend a token across a literal boundary.
            let edge = raw.is_empty() && (i == 0 || i == slots);
            if !edge
                && (tokens
                    && ((i > 0 && !raw.first().copied().is_some_and(clickhouse_token_separator))
                        || (i < slots
                            && !raw.last().copied().is_some_and(clickhouse_token_separator))))
            {
                return Ok(None);
            }
            match matches(s, i == 0, i == slots) {
                Some(true) => found = true,
                Some(false) => {}
                None => return Ok(None),
            }
        }
        Ok((found || excludes_slots).then_some(found))
    }
}
