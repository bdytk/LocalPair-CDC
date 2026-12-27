// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 Rahul Pachpind
use std::io;use std::time::Duration;use crate::model::ControlLines;
pub const PORT_STATE_VERSION: u32 = 1;

/// Snapshot of what the program on the COM side has configured.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PortState {
    pub version: u32,
    /// 1 when a program has the COM side open.
    pub com_open: u32,
    pub baud_rate: u32,
    /// 5 to 8.
    pub data_bits: u8,
    /// 0 none, 1 odd, 2 even, 3 mark, 4 space.
    pub parity: u8,
    /// 0 = 1 bit, 1 = 1.5 bits, 2 = 2 bits.
    pub stop_bits: u8,
    pub _reserved: u8,
    /// Bit 0 DTR, bit 1 RTS.
    pub dtr_rts: u32,
    /// Bytes waiting for the program to read.
    pub to_com_queued: u32,
    /// Bytes the program wrote that LocalPair has not read yet.
    pub from_com_queued: u32,
    /// Total bytes the program wrote.
    pub from_com_total: u64,
    /// Total bytes delivered to the program.
    pub to_com_total: u64,
}

pub trait ControlChannel: Send + Sync {
    /// Waits up to `timeout` for data. Returns `Ok(0)` when nothing arrived.
    fn read(&self, buf: &mut [u8], timeout: Duration) -> io::Result<usize>;

    /// Returns how many bytes the driver accepted. May wait for room while
    /// the program on the COM side is still reading.
    fn write(&self, data: &[u8]) -> io::Result<usize>;

    /// Like [`write`](Self::write), but never waits: for data whose sender
    /// cannot be held back, such as a real serial port. What does not fit
    /// right now is not accepted.
    fn write_now(&self, data: &[u8]) -> io::Result<usize> {
        self.write(data)
    }

    /// What the program on the COM side has configured, when available.
    fn state(&self) -> Option<PortState>;

    /// The program's RTS and DTR as a cable passes them on: each on while a
    /// program has the port open with that line on (closing the port drops
    /// both, as on a real port). `None` when the driver cannot tell. A
    /// change also ends a waiting [`read`](Self::read) early, so it is
    /// passed on at once.
    fn output_lines(&self) -> Option<ControlLines> {
        None
    }

    /// The oldest change of [`output_lines`](Self::output_lines) not taken
    /// yet, so that a pulse shorter than the hub's reaction time (such as a
    /// microcontroller reset) still gets passed on. Changes made before the
    /// port was attached are not kept. `None` when there is none, or when
    /// the driver does not record them.
    fn next_line_change(&self) -> Option<ControlLines> {
        None
    }

    /// For a port opened with `open_paired`: the DTR of the
    /// program at the other end, which the program here sees as DSR and DCD.
    fn set_peer_dtr(&self, _dtr: bool) {}
}
pub use PortState as ControlState;
