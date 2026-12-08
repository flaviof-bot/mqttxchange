//! Configuration core and pacing primitives for the MQTT exchange service.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod cli;
pub mod config;
pub mod lifecycle;
pub mod mqtt;
pub mod offline;
pub mod rate;
pub mod route;
pub mod status;
