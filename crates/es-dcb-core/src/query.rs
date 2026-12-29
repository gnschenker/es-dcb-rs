use crate::errors::DcbError;
use serde::{Deserialize, Serialize};

/// A single criterion inside a DCB [`Query`].
///
/// Within one item:
/// - `types` are OR-ed (empty = match any event type).
/// - `tags` are AND-ed (empty = match any tags; event must contain all listed tags).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryItem {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub types: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

impl QueryItem {
    /// Matches all events regardless of type or tags.
    #[must_use]
    pub fn all() -> Self {
        Self::default()
    }

    /// Matches events whose type is in `types`.
    #[must_use]
    pub fn with_types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.types.extend(types.into_iter().map(Into::into));
        self
    }

    /// Matches events containing **all** of `tags`.
    #[must_use]
    pub fn with_tags<I, S>(mut self, tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tags.extend(tags.into_iter().map(Into::into));
        self
    }

    /// Validates that no type or tag string is empty.
    pub fn validate(&self) -> Result<(), DcbError> {
        for ty in &self.types {
            if ty.is_empty() {
                return Err(DcbError::InvalidTag(
                    "query event type must be non-empty".to_string(),
                ));
            }
        }
        for tag in &self.tags {
            if tag.is_empty() {
                return Err(DcbError::InvalidTag(
                    "query tag must be non-empty".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Pure in-memory DCB matcher used by [`crate::InMemoryEventStore`].
    #[must_use]
    pub fn matches(&self, event_type: &str, event_tags: &[String]) -> bool {
        let type_ok = self.types.is_empty() || self.types.iter().any(|t| t == event_type);
        if !type_ok {
            return false;
        }
        self.tags
            .iter()
            .all(|required| event_tags.iter().any(|present| present == required))
    }
}

/// Dynamic Consistency Boundary query: items are OR-ed together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub items: Vec<QueryItem>,
}

impl Query {
    /// Constructs a query from one or more items.
    #[must_use]
    pub fn new(items: Vec<QueryItem>) -> Self {
        Self { items }
    }

    /// Constructs a single-item query.
    #[must_use]
    pub fn item(item: QueryItem) -> Self {
        Self { items: vec![item] }
    }

    /// Matches every event in the store.
    #[must_use]
    pub fn all() -> Self {
        Self::item(QueryItem::all())
    }

    /// Shorthand for a single-item query matching `types` (OR) and `tags` (AND).
    #[must_use]
    pub fn types_and_tags<IT, ST, IG, SG>(types: IT, tags: IG) -> Self
    where
        IT: IntoIterator<Item = ST>,
        ST: Into<String>,
        IG: IntoIterator<Item = SG>,
        SG: Into<String>,
    {
        Self::item(QueryItem::all().with_types(types).with_tags(tags))
    }

    /// Shorthand for a single-item query matching events that have all `tags`.
    #[must_use]
    pub fn tags<I, S>(tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::item(QueryItem::all().with_tags(tags))
    }

    /// Shorthand for a single-item query matching events whose type is in `types`.
    #[must_use]
    pub fn types<I, S>(types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::item(QueryItem::all().with_types(types))
    }

    /// Appends another OR-ed item to this query.
    #[must_use]
    pub fn or(mut self, item: QueryItem) -> Self {
        self.items.push(item);
        self
    }

    /// Combines multiple queries by OR-ing all their items together.
    #[must_use]
    pub fn union<I>(queries: I) -> Self
    where
        I: IntoIterator<Item = Self>,
    {
        let items = queries.into_iter().flat_map(|q| q.items).collect();
        Self { items }
    }

    /// Validates that the query has at least one valid item.
    pub fn validate(&self) -> Result<(), DcbError> {
        if self.items.is_empty() {
            return Err(DcbError::EmptyQuery);
        }
        for item in &self.items {
            item.validate()?;
        }
        Ok(())
    }

    /// Returns `true` if the event matches at least one item in this query.
    #[must_use]
    pub fn matches(&self, event_type: &str, event_tags: &[String]) -> bool {
        self.items
            .iter()
            .any(|item| item.matches(event_type, event_tags))
    }
}
