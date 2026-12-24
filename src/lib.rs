//! Clients for communicating with an [Apache Kafka](https://kafka.apache.org/)
//! cluster. These are:
//!
//! - `kafkang::producer::Producer` - for sending messages to Kafka
//! - `kafkang::consumer::Consumer` - for retrieving/consuming messages from Kafka
//! - `kafkang::client::KafkaClient` - a lower-level, general purpose client leaving
//!   you with more power but also more responsibility
//!
//! See module level documentation corresponding to each client individually.
#![deny(clippy::all)]
#![warn(clippy::pedantic)]
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::doc_markdown,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::too_many_lines
)]

pub mod client;
mod codecs;
mod compression;
pub mod consumer;
pub mod error;
pub mod producer;
mod protocol;
#[cfg(test)]
mod test_cluster;
#[cfg(test)]
mod test_support;
mod utils;

pub use self::error::{Error, Result};
