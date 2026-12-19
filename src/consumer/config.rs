use crate::client::FetchOffset;

#[derive(Debug)]
pub struct Config {
    pub group: String,
    pub fallback_offset: FetchOffset,
    pub auto_offset_reset: Option<FetchOffset>,
    pub retry_max_bytes_limit: i32,
}
