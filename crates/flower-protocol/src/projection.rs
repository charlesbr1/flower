//! Versioned, pull or SSE projection pages. See PROJECTIONS.md.
use crate::{Revision, request::QueryRequest};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub const VERSION: u32 = 1;
pub const MAX_ROWS: usize = 256;

#[derive(Debug, Deserialize, Serialize)]
pub struct Request {
    #[serde(flatten)]
    pub call: QueryRequest,
    pub version: u32,
    pub projection_version: u32,
    pub cursor: Option<String>,
    pub limit: Option<usize>,
    #[serde(default)]
    pub live: bool,
}

impl Request {
    pub fn page_limit(&self) -> Result<usize, &'static str> {
        let limit = self.limit.unwrap_or(128);
        if self.version == VERSION && (1..=MAX_ROWS).contains(&limit) {
            Ok(limit)
        } else {
            Err("expected projection v1 and limit 1..256")
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Bootstrap,
    Delta,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reset {
    Expired,
    Invalid,
    Scope,
    Retry,
}

/// A replacement object, or null to erase the key. Keep canonical
/// numbers and absent fields intact through the HTTP and SSE encoders.
pub type Change = (String, Option<Box<RawValue>>);

#[derive(Debug, Serialize, Deserialize)]
pub struct Page {
    pub version: u32,
    pub kind: Kind,
    pub base: Option<String>,
    pub cursor: String,
    pub revision: Revision,
    pub complete: bool,
    pub changes: Vec<Change>,
    pub examined: usize,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Reply {
    Page(Page),
    Reset {
        version: u32,
        kind: &'static str,
        reason: Reset,
    },
}

impl From<Reset> for Reply {
    fn from(reason: Reset) -> Self {
        Self::Reset {
            version: VERSION,
            kind: "reset",
            reason,
        }
    }
}
