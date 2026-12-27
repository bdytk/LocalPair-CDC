<!-- SPDX-License-Identifier: MIT -->
# LocalPair CDC 0.2.0

LocalPair CDC is a Rust library for a software null-modem cable. A local USB/IP host imports two full-speed CDC-ACM devices. A serial application on either end can exchange bytes with the other. Each device has one CDC function, a bulk endpoint in each direction and an interrupt endpoint for line status. The two ends share a descriptor design and have distinct, fixed serial strings.

## Allocation status

There is no assigned USB product identity in this version. The public entry point returns `NotConnected` before opening a listener or calling the importer. There is no runtime identity override. The tests use in-process protocol fixtures and loopback sockets only. Empty wire fields in the tests never reach an operating system USB host. Do not redistribute a device using someone else's identifiers or a private testing allocation.

## Build and test

Use Rust 1.88 or newer on Windows x64. No external crates are required. From the directory containing Cargo.toml run

```sh
cargo test --lib --offline --release -- --test-threads=1
cargo build --offline --release
```

The tests exercise descriptor layout, control requests, framing, bidirectional transfers, disconnects, uncertain cancellation, clean close and reopen, import failure and invalid endpoint identities. They provide no evidence of a particular installed driver or operating system port assignment.

## Host integration

After an authorised allocation is recorded in source, the caller supplies two distinct serials, a stop flag, a local import callback and a readiness callback to `connect_pair`. Each serial is 1 to 12 ASCII letters or digits. Matching ignores case. The readiness callback runs after both local imports and listener closure. The host must independently verify the identity and availability of both operating system ports before allowing traffic. The import callback receives an IPv4 loopback address and a single-use bus name for each end. It must arrange local import promptly. The library advertises no device list. It drops the listener after both successful imports. The host is responsible for its own USB/IP client, device removal and operating system security.

The library stops on ambiguous completion or a lost peer. A successful transfer is a transport result only. Applications must confirm their own end-to-end delivery. The crate includes no executable, installer, kernel driver or persistent process.

## Licence

MIT. See LICENSE and PROVENANCE.md for upstream attribution and modifications.
