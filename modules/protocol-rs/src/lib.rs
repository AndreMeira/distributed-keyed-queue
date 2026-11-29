//! Rust bindings for dkq's protobuf contract, package `homelab.keyedqueue.v1`: the messages, the `KeyedQueue` and
//! `KeyedLock` clients (`keyed_queue_client`, `keyed_lock_client`) and their server traits.
//!
//! The types are generated from the `.proto` files at build time, so they are exactly the contract of the git tag
//! this crate was taken at. Google's well-known types map to `prost_types` (`Duration`, `Timestamp`).
//!
//! These are the protocol's types, not a client: what a client must do with them, such as deadlines, heartbeats
//! and local lease deadlines, is in `docs/architecture/client-contract.md`.

/// The contract's version 1, package `homelab.keyedqueue.v1`.
pub mod v1 {
    tonic::include_proto!("homelab.keyedqueue.v1");
}
