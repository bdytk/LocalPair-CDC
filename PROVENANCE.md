<!-- SPDX-License-Identifier: MIT -->
# Source and licence

This is an independent MIT-licensed derivative of [SerialLoom v0.5.2](https://github.com/RahulP5/SerialLoom/tree/4dc8fa3b93f8a1d305fc51bd9e1a21b8e058c457) at commit `4dc8fa3b93f8a1d305fc51bd9e1a21b8e058c457`. The original copyright notice for Rahul Pachpind and MIT licence are reproduced verbatim in LICENSE.

| File | Origin and modifications |
| --- | --- |
| src/usbip/cdc.rs | crates/serialloom-core/src/usbip/cdc.rs. Product strings and identity policy replaced. Tests use empty identity fields. |
| src/usbip/protocol.rs | crates/serialloom-core/src/usbip/protocol.rs. Neutral protocol fixtures. |
| src/usbip/server.rs | crates/serialloom-core/src/usbip/server.rs. Standard library synchronisation, local single-use imports, pairing, cancellation handling and socket tests for two-way traffic, import failure and invalid serials. |
| src/driver.rs | PortState and version from crates/serialloom-proto/src/lib.rs and the ControlChannel interface from crates/serialloom-core/src/driver/mod.rs. Contains data types and a trait only. |
| src/usbip/mod.rs | Local module declarations. |
| src/lib.rs | Library entry point, paired transfer loop, assignment guard, control-line model, entropy helper, serial validation and paired readiness callback. |
| Cargo.toml, README.md, PROVENANCE.md | Package metadata and documentation for this component. |

The SPDX licence identifier for this source distribution is MIT. The library uses Rust's standard library and system entropy APIs with no third-party crate dependencies. No USB host implementation, drivers or application binaries are distributed. Any host or operating system components supplied independently retain their own licences.
