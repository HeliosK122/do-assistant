//! Dungekon Online (Steam AppID `5639130`, Godot `4.6.2`) protocol contract,
//! deterministic RNG (`DRng` / `DSecret`), Godot-compatible canonical JSON/DJB2/SHA-256
//! economy hashing (`econ_digest`, `econ_parts`, `econ_hash`, `transient`), and
//! transport-agnostic `NetClient` segment/ack state machine.

pub mod constants;
pub mod hash;
pub mod net_client;
pub mod rng;
pub mod wire;

pub use constants::*;
pub use hash::*;
pub use net_client::*;
pub use rng::*;
pub use wire::*;
