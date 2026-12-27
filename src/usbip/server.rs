// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 Rahul Pachpind
//! USB/IP server exporting virtual CDC-ACM devices on 127.0.0.1.
//!
//! A USB/IP client (the usbip-win2 virtual host controller on Windows)
//! "imports" a device by bus ID. From then on the TCP connection carries USB
//! requests (URBs). Bulk OUT data from the host is what the program wrote to
//! the COM port; bulk IN requests stay pending until LocalPair has data for
//! the program. Neither side loses data to a full buffer while the other
//! keeps up: LocalPair holds back the program's write until it has caught
//! up, and waits for a program that is still reading.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use std::sync::{Condvar, Mutex};

use super::cdc::{self, CdcState, ControlReply};
use super::protocol::{self as p, Command, DeviceInfo, OpRequest, Submit};
use crate::driver::{ControlChannel, ControlState};
use crate::model::ControlLines;

/// Bytes buffered in each direction. Past it, the program's writes wait
/// for LocalPair, and LocalPair's writes wait for the program.
const BUFFER_LIMIT: usize = 256 * 1024;
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
/// How long LocalPair's writes wait for a program that has stopped
/// reading. After that, data for it is dropped until it reads again.
#[cfg(not(test))]
const READ_STALL: Duration = Duration::from_secs(2);
#[cfg(test)]
const READ_STALL: Duration = Duration::from_millis(300);
/// Control line changes kept for the hub. It takes them within
/// milliseconds; a program toggling faster than that loses the oldest.
const LINE_CHANGES_MAX: usize = 64;

struct Pending {
    seqnum: u32,
    length: u32,
}

struct DevState {
    cdc: CdcState,
    /// Data for the program (bulk IN).
    to_host: VecDeque<u8>,
    /// Data the program wrote (bulk OUT).
    from_host: VecDeque<u8>,
    pending_in: VecDeque<Pending>,
    pending_notify: VecDeque<Pending>,
    /// Bulk OUT requests held back while `from_host` is over the limit.
    /// Their data is already in `from_host`, in the same order. Holding the
    /// completion makes the program's write wait, as a busy device would.
    pending_out: VecDeque<Pending>,
    /// When usbser.sys last asked for data (the program is reading).
    last_read: Option<Instant>,
    /// Last SERIAL_STATE sent; `None` before the first one and after the
    /// program closed the port, so each program gets the lines at once.
    notified: Option<u16>,
    /// Writer half of the client connection while imported.
    conn: Option<TcpStream>,
    /// LocalPair has the control side open.
    control_open: bool,
    /// One end of a null-modem pair: the other program's DTR, which the
    /// program here sees as DSR and DCD. `None`: they are on while
    /// LocalPair has the control side open.
    peer_dtr: Option<bool>,
    /// A program has the COM port open. usbser.sys starts reading (bulk IN)
    /// and the notification pipe (interrupt IN) when a program opens the
    /// port, and cancels both when it closes the port. A read cancelled
    /// while the notification pipe runs is a pause: usbser.sys also stops
    /// reading while its receive buffer is full and reads again once the
    /// program does. DTR cannot tell: programs may read with DTR low.
    port_open: bool, generation:u64,
    /// usbser.sys has the notification pipe running (submitted, not cancelled).
    notify_active: bool,
    /// The last bulk IN request completed, with its data. A cancel can cross
    /// its completion; usbip-win2 then drops the data, so it is sent again.
    /// usbser.sys keeps one read outstanding, so the last one is enough.
    last_in: Option<(u32, Vec<u8>)>,
    /// The last notification request completed. Same as `last_in`.
    last_notify: Option<u32>,
    /// The program's control lines as last passed on (see [`output_lines`]).
    lines: ControlLines,
    /// Changes of `lines` the hub has not taken yet, oldest first. Kept only
    /// while LocalPair has the control side open.
    line_changes: VecDeque<ControlLines>,
}

/// One exported virtual serial device.
pub struct VirtualDevice {
    pub info: DeviceInfo,
    state: Mutex<DevState>,
    data_ready: Condvar,
    /// Signalled when data for the program leaves `to_host`, or the port closes.
    room: Condvar,
}

impl VirtualDevice {
    fn new(info: DeviceInfo, serial: &str) -> Self {
        Self {
            info,
            state: Mutex::new(DevState {
                cdc: CdcState::new(serial),
                to_host: VecDeque::new(),
                from_host: VecDeque::new(),
                pending_in: VecDeque::new(),
                pending_notify: VecDeque::new(),
                pending_out: VecDeque::new(),
                last_read: None,
                notified: None,
                conn: None,
                control_open: false,
                peer_dtr: None,
                port_open: false, generation:0,
                notify_active: false,
                last_in: None,
                last_notify: None,
                lines: ControlLines::OFF,
                line_changes: VecDeque::new(),
            }),
            data_ready: Condvar::new(),
            room: Condvar::new(),
        }
    }

    pub fn busid(&self) -> &str {
        &self.info.busid
    }

    /// Imported by a USB/IP client (i.e. plugged into Windows).
    pub fn is_attached(&self) -> bool {
        self.state.lock().expect("pair synchronisation failed").conn.is_some()
    }

    /// A program has the COM port open.
    pub fn is_port_open(&self) -> bool {
        self.state.lock().expect("pair synchronisation failed").port_open
    }

    /// Closes the client connection, which unplugs the device.
    pub fn disconnect(&self) {
        if let Some(conn) = self.state.lock().expect("pair synchronisation failed").conn.take() {
            let _ = conn.shutdown(Shutdown::Both);
        }
    }

    /// Opens the LocalPair side. Only one at a time.
    pub fn open_control(self: &Arc<Self>) -> io::Result<DeviceChannel> {
        self.open(None)
    }

    /// Opens the LocalPair side as one end of a null-modem pair: DSR and
    /// DCD stay off until [`ControlChannel::set_peer_dtr`] says otherwise.
    pub fn open_paired(self: &Arc<Self>) -> io::Result<DeviceChannel> {
        self.open(Some(false))
    }

    fn open(self: &Arc<Self>, peer_dtr: Option<bool>) -> io::Result<DeviceChannel> {
        let mut st = self.state.lock().expect("pair synchronisation failed");
        if st.control_open {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the port is already attached to another LocalPair hub",
            ));
        }
        st.control_open = true;
        st.peer_dtr = peer_dtr;
        st.from_host.clear();
        // Changes from before the hub was there are history, not a pulse to replay.
        st.line_changes.clear();
        st.lines = output_lines(&st);
        flush_notify(&mut st);
        Ok(DeviceChannel(Arc::clone(self)))
    }

    fn attach(&self, conn: TcpStream) {
        let mut st = self.state.lock().expect("pair synchronisation failed");
        st.conn = Some(conn);
        st.notified = None;
        st.to_host.clear();
        st.from_host.clear();
        st.pending_out.clear();
    }

    fn detach(&self) {
        let mut st = self.state.lock().expect("pair synchronisation failed");
        st.conn = None;
        st.pending_in.clear();
        st.pending_notify.clear();
        st.pending_out.clear();
        st.last_read = None;
        self.room.notify_all();
        st.port_open = false;
        st.notify_active = false;
        st.last_in = None;
        st.last_notify = None;
        st.cdc.dtr = false;
        st.cdc.rts = false;
        st.cdc.configured = false;
        note_lines(&mut st);
        // The other end of a pair sees DTR drop.
        self.data_ready.notify_all();
    }

    fn on_submit(&self, s: Submit) {
        let mut st = self.state.lock().expect("pair synchronisation failed");
        match s.ep {
            0 => {
                let reply = st.cdc.control(&s.setup, &s.data);
                if note_lines(&mut st) {
                    // RTS or DTR for the other end of a pair or a serial
                    // port: wake the hub, which waits in `read`.
                    self.data_ready.notify_all();
                }
                let msg = match reply {
                    ControlReply::Data(d) if s.direction == p::DIR_IN => {
                        p::encode_ret_submit(s.seqnum, 0, &d, d.len())
                    }
                    ControlReply::Data(_) => p::encode_ret_submit(s.seqnum, 0, &[], s.data.len()),
                    ControlReply::Stall => p::encode_ret_submit(s.seqnum, p::EPIPE, &[], 0),
                };
                send(&mut st, &msg);
                flush_notify(&mut st);
            }
            cdc::EP_DATA_OUT if s.direction == p::DIR_OUT => {
                let n = s.data.len();
                if !st.control_open {
                    // Nothing on LocalPair's side: like a cable with nothing
                    // on the other end.
                    send(&mut st, &p::encode_ret_submit(s.seqnum, 0, &[], n));
                    return;
                }
                st.from_host.extend(&s.data);
                self.data_ready.notify_all();
                if st.pending_out.is_empty() && st.from_host.len() <= BUFFER_LIMIT {
                    send(&mut st, &p::encode_ret_submit(s.seqnum, 0, &[], n));
                } else {
                    // LocalPair is behind: the write completes once it catches up.
                    st.pending_out.push_back(Pending {
                        seqnum: s.seqnum,
                        length: n as u32,
                    });
                }
            }
            cdc::EP_DATA_IN if s.direction == p::DIR_IN => {
                self.mark_open(&mut st);
                st.last_read = Some(Instant::now());
                st.pending_in.push_back(Pending {
                    seqnum: s.seqnum,
                    length: s.length,
                });
                flush_in(&mut st);
                self.room.notify_all();
            }
            cdc::EP_NOTIFY if s.direction == p::DIR_IN => {
                self.mark_open(&mut st);
                st.notify_active = true;
                st.pending_notify.push_back(Pending {
                    seqnum: s.seqnum,
                    length: s.length,
                });
                flush_notify(&mut st);
            }
            _ => send(&mut st, &p::encode_ret_submit(s.seqnum, p::EPIPE, &[], 0)),
        }
    }

    fn mark_open(&self, st: &mut DevState) {
        if !st.port_open {
            st.port_open = true; st.generation+=1;
            // Its lines now count for the other end of a pair.
            note_lines(st);
            self.data_ready.notify_all();

        }
    }

    fn on_unlink(&self, seqnum: u32, victim: u32) {
        let mut st = self.state.lock().expect("pair synchronisation failed");
        let crossed_read = st.last_in.as_ref().is_some_and(|(seq, _)| *seq == victim);
        if crossed_read {
            st.last_in.take();
            if let Some(conn)=st.conn.take(){let _=conn.shutdown(Shutdown::Both);}
            return;
        }
        let cancels_read = crossed_read || st.pending_in.iter().any(|q| q.seqnum == victim);
        let cancels_notify =
            st.last_notify == Some(victim) || st.pending_notify.iter().any(|q| q.seqnum == victim);
        let held_write = st.pending_out.iter().position(|q| q.seqnum == victim);
        if let Some(i) = held_write {
            // The program cancelled a write that was held back (a write
            // timeout, or closing the port): take back what LocalPair has
            // not passed on yet. Held writes fill the end of `from_host`.
            let later: usize = st.pending_out.iter().skip(i + 1).map(|q| q.length as usize).sum();
            let end = st.from_host.len().saturating_sub(later);
            let start = end.saturating_sub(st.pending_out[i].length as usize);
            st.from_host.drain(start..end);
            st.pending_out.remove(i);
            release_out(&mut st);
        }
        let before = st.pending_in.len() + st.pending_notify.len();
        st.pending_in.retain(|q| q.seqnum != victim);
        st.pending_notify.retain(|q| q.seqnum != victim);
        let removed = held_write.is_some() || before != st.pending_in.len() + st.pending_notify.len();
        if cancels_notify && st.pending_notify.is_empty() {
            st.notify_active = false;
        }
        if (cancels_read || cancels_notify) && st.port_open && st.pending_in.is_empty() {
            if st.notify_active {
                // usbser.sys stopped reading because its buffer is full.
                // Keep the data: it reads again once the program does.

            } else {
                // The program closed the port. Its successor must not get
                // old data, and gets DSR/DCD at once.
                if !st.from_host.is_empty() || !st.to_host.is_empty() || !st.pending_out.is_empty() {
                    if let Some(c)=st.conn.take(){let _=c.shutdown(Shutdown::Both);}
                    return;
                }
                st.port_open = false;
                st.to_host.clear();
                st.notified = None;
                note_lines(&mut st);
                self.room.notify_all();
                self.data_ready.notify_all();

            }
        }
        let status = if removed { p::ECONNRESET } else { 0 };
        send(&mut st, &p::encode_ret_unlink(seqnum, status));
    }
}

fn send(st: &mut DevState, bytes: &[u8]) {
    let failed = match st.conn.as_mut() {
        Some(conn) => p::write_all(conn, bytes).is_err(),
        None => false,
    };
    if failed && let Some(conn) = st.conn.take() {
        let _ = conn.shutdown(Shutdown::Both);
    }
}

/// Completes held-back writes once LocalPair has caught up.
fn release_out(st: &mut DevState) {
    if st.from_host.len() > BUFFER_LIMIT {
        return;
    }
    while let Some(q) = st.pending_out.pop_front() {
        let msg = p::encode_ret_submit(q.seqnum, 0, &[], q.length as usize);
        send(st, &msg);
    }
}

/// Completes pending bulk IN requests with queued data.
fn flush_in(st: &mut DevState) {
    while !st.to_host.is_empty() {
        let Some(req) = st.pending_in.pop_front() else {
            break;
        };
        let n = (req.length as usize).min(st.to_host.len());
        let chunk: Vec<u8> = st.to_host.drain(..n).collect();
        let msg = p::encode_ret_submit(req.seqnum, 0, &chunk, n);
        send(st, &msg);
        st.last_in = Some((req.seqnum, chunk));
    }
}

/// The program's RTS and DTR as a cable passes them on: off while no
/// program has the port open, as on a real port.
fn output_lines(st: &DevState) -> ControlLines {
    ControlLines {
        rts: st.port_open && st.cdc.rts,
        dtr: st.port_open && st.cdc.dtr,
    }
}

/// Notes a change of [`output_lines`] for the hub. Returns whether they changed.
fn note_lines(st: &mut DevState) -> bool {
    let now = output_lines(st);
    if now == st.lines {
        return false;
    }
    st.lines = now;
    if st.control_open {
        if st.line_changes.len() == LINE_CHANGES_MAX {
            st.line_changes.pop_front();
        }
        st.line_changes.push_back(now);
    }
    true
}

/// Reports DCD/DSR when they change: on while LocalPair is attached, or
/// for one end of a pair, while the other program has DTR on.
fn flush_notify(st: &mut DevState) {
    if !st.cdc.configured {
        return;
    }
    let up = st.control_open && st.peer_dtr.unwrap_or(true);
    let bits: u16 = if up { 0x3 } else { 0x0 };
    if st.notified == Some(bits) {
        return;
    }
    if let Some(req) = st.pending_notify.pop_front() {
        let mut data = cdc::serial_state_notification(bits & 1 != 0, bits & 2 != 0);
        data.truncate(req.length as usize);
        let msg = p::encode_ret_submit(req.seqnum, 0, &data, data.len());
        send(st, &msg);
        st.notified = Some(bits);
        st.last_notify = Some(req.seqnum);
    }
}

/// The LocalPair side of a virtual USB serial device.
pub struct DeviceChannel(Arc<VirtualDevice>);

impl ControlChannel for DeviceChannel {
    fn read(&self, buf: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let mut st = self.0.state.lock().expect("pair synchronisation failed");
        if st.from_host.is_empty() {
            st = self.0.data_ready.wait_timeout(st,timeout).unwrap().0;
        }
        let n = buf.len().min(st.from_host.len());
        for (slot, b) in buf.iter_mut().zip(st.from_host.drain(..n)) {
            *slot = b;
        }
        release_out(&mut st);
        Ok(n)
    }

    fn write(&self, data: &[u8]) -> io::Result<usize> {
        self.put(data, true)
    }

    fn write_now(&self, data: &[u8]) -> io::Result<usize> {
        self.put(data, false)
    }

    fn state(&self) -> Option<ControlState> {
        let st = self.0.state.lock().expect("pair synchronisation failed");
        Some(ControlState {
            version: crate::driver::PORT_STATE_VERSION,
            com_open: u32::from(st.port_open),
            baud_rate: st.cdc.line.baud_rate,
            data_bits: st.cdc.line.data_bits,
            parity: st.cdc.line.parity,
            stop_bits: st.cdc.line.stop_bits,
            _reserved: 0,
            dtr_rts: u32::from(st.cdc.dtr) | (u32::from(st.cdc.rts) << 1),
            to_com_queued: st.to_host.len() as u32,
            from_com_queued: st.from_host.len() as u32,
            from_com_total: 0,
            to_com_total: 0,
        })
    }

    fn output_lines(&self) -> Option<ControlLines> {
        Some(output_lines(&self.0.state.lock().expect("pair synchronisation failed")))
    }

    fn next_line_change(&self) -> Option<ControlLines> {
        self.0.state.lock().expect("pair synchronisation failed").line_changes.pop_front()
    }

    fn set_peer_dtr(&self, dtr: bool) {
        let mut st = self.0.state.lock().expect("pair synchronisation failed");
        if st.peer_dtr.is_some() {
            st.peer_dtr = Some(dtr);
            flush_notify(&mut st);
        }
    }
}

impl DeviceChannel {
    // One pump, both guards held during each transfer, no queue from a previous pair.
    pub(crate) fn pump_to(&self, other:&Self)->io::Result<usize>{
        let mut tx=self.0.state.lock().unwrap();
        let mut rx=other.0.state.lock().unwrap();
        if tx.conn.is_none() || rx.conn.is_none() {return Err(io::Error::other("lost import"))}
        if !tx.port_open || !rx.port_open || tx.generation!=rx.generation {
            if tx.from_host.is_empty() && rx.from_host.is_empty() {return Ok(0)}
            return Err(io::Error::other("unmatched sessions"))
        }
        if rx.peer_dtr!=Some(tx.cdc.dtr){rx.peer_dtr=Some(tx.cdc.dtr);flush_notify(&mut rx)}
        let count=tx.from_host.len().min(4096);
        if count==0{return Ok(0)}
        if rx.to_host.len()+count>BUFFER_LIMIT {return Err(io::Error::other("consumer stalled"))}
        rx.to_host.extend(tx.from_host.drain(..count));
        flush_in(&mut rx);
        if rx.conn.is_none(){return Err(io::Error::other("lost write"))}
        release_out(&mut tx);
        Ok(count)
    }

    pub(crate) fn deliver(&self, data:&[u8]) -> io::Result<()> {
        if !self.0.is_port_open() || !self.0.is_attached() {
            return Err(io::Error::other("peer unavailable"))
        }
        if self.put(data,true)? != data.len() { return Err(io::Error::other("incomplete write")) }
        Ok(())
    }

    /// Queues data for the program. With `wait`, a full buffer waits while
    /// the program still reads now and then.
    fn put(&self, data: &[u8], wait: bool) -> io::Result<usize> {
        let mut st = self.0.state.lock().expect("pair synchronisation failed");
        loop {
            if st.conn.is_none() || !st.port_open {
                // No program has the port open: accept and drop, like a cable
                // with nothing on the other end.
                return Err(io::Error::new(io::ErrorKind::BrokenPipe,"peer closed"));
            }
            let room = BUFFER_LIMIT.saturating_sub(st.to_host.len());
            if room > 0 {
                let n = room.min(data.len());
                st.to_host.extend(&data[..n]);
                flush_in(&mut st);
                return Ok(n);
            }
            // Full: wait while the program still reads now and then. Once it
            // has not read for READ_STALL, accept nothing (the hub counts it
            // as dropped) without waiting again until it reads.
            let idle = st.last_read.map_or(READ_STALL, |t| t.elapsed());
            if !wait || idle >= READ_STALL {
                return Ok(0);
            }
            st = self.0.room.wait_timeout(st,READ_STALL - idle).unwrap().0;
        }
    }
}

impl Drop for DeviceChannel {
    fn drop(&mut self) {
        let mut st = self.0.state.lock().expect("pair synchronisation failed");
        st.control_open = false;
        st.peer_dtr = None;
        st.from_host.clear();
        st.line_changes.clear();
        release_out(&mut st);
        flush_notify(&mut st);
    }
}

/// Listens on 127.0.0.1 and serves the registered devices.
pub struct UsbipServer {
    port: u16,
    devices: Arc<Mutex<HashMap<String, Arc<VirtualDevice>>>>,
    next_devnum: AtomicU32,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl UsbipServer {
    /// Binds to a free port on the loopback interface (never the network).
    pub fn start() -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        let devices: Arc<Mutex<HashMap<String, Arc<VirtualDevice>>>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));

        let thread = {
            let devices = Arc::clone(&devices);
            let stop = Arc::clone(&stop);
            std::thread::Builder::new()
                .name("usbip-server".into())
                .spawn(move || {
                    for conn in listener.incoming().take(3) {
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        let Ok(conn) = conn else { continue };
                        let devices = Arc::clone(&devices);
                        let _ = std::thread::Builder::new()
                            .name("usbip-conn".into())
                            .spawn(move || handle_connection(conn, &devices));
                    }
                })?
        };

        Ok(Self {
            port,
            devices,
            next_devnum: AtomicU32::new(1),
            stop,
            thread: Some(thread),
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Registers a new virtual serial device and returns it.
    pub fn add_device(&self, serial: &str) -> Arc<VirtualDevice> {
        let devnum = self.next_devnum.fetch_add(1, Ordering::Relaxed);
        let busid = crate::local_bus_id();
        let info = DeviceInfo {
            path: format!("/sys/devices/localpair/{busid}"),
            busid: busid.clone(),
            busnum: 1,
            devnum,
            speed: p::SPEED_FULL,
            vendor: cdc::wire_ids().0,
            product: cdc::wire_ids().1,
            bcd_device: cdc::BCD_DEVICE,
            class: 0xEF,
            subclass: 0x02,
            protocol: 0x01,
            configuration_value: 1,
            num_configurations: 1,
            interfaces: vec![(0x02, 0x02, 0x01), (0x0A, 0x00, 0x00)],
        };
        let device = Arc::new(VirtualDevice::new(info, serial));
        self.devices.lock().expect("pair synchronisation failed").insert(busid, Arc::clone(&device));
        device
    }

    /// Unplugs and forgets a device.
    pub fn remove_device(&self, busid: &str) {
        if let Some(d) = self.devices.lock().expect("pair synchronisation failed").remove(busid) {
            d.disconnect();
        }
    }
}

impl Drop for UsbipServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for d in self.devices.lock().expect("pair synchronisation failed").values() {
            d.disconnect();
        }
        // Wake the accept loop.
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn handle_connection(mut conn: TcpStream, devices: &Mutex<HashMap<String, Arc<VirtualDevice>>>) {
    if !matches!(conn.peer_addr(), Ok(addr) if addr.ip().is_loopback()) {return}
    let _ = conn.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = conn.set_nodelay(true);
    let _ = conn.set_write_timeout(Some(WRITE_TIMEOUT));
    let request = match p::read_op_request(&mut conn) {
        Ok(r) => r,
        Err(_e) => {

            return;
        }
    };
    match request {
        OpRequest::DevList => { return; }
        OpRequest::Import { busid } => {
            let device = devices.lock().expect("pair synchronisation failed").remove(&busid);
            let Some(device) = device.filter(|d| !d.is_attached()) else {
                let _ = p::write_all(&mut conn, &p::encode_import(None));
                return;
            };
            if p::write_all(&mut conn, &p::encode_import(Some(&device.info))).is_err() {
                return;
            }
            let Ok(writer) = conn.try_clone() else { return };
            let _ = conn.set_read_timeout(None); device.attach(writer);

            loop {
                match p::read_command(&mut conn) {
                    Ok(Command::Submit(s)) => device.on_submit(s),
                    Ok(Command::Unlink { seqnum, victim }) => device.on_unlink(seqnum, victim),
                    Err(_e) => {

                        break;
                    }
                }
            }
            device.detach();
        }
    }
    let _ = conn.flush();
}


#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    /// A tiny USB/IP client playing the role of Windows.
    struct Client(TcpStream);

    impl Client {
        fn import(port: u16, busid: &str) -> Self {
            let mut c = TcpStream::connect(("127.0.0.1", port)).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut req = Vec::new();
            p::encode_op_header(&mut req, p::OP_REQ_IMPORT, 0);
            let mut b = [0u8; 32];
            b[..busid.len()].copy_from_slice(busid.as_bytes());
            req.extend_from_slice(&b);
            c.write_all(&req).unwrap();
            let mut rep = [0u8; 8 + 312];
            c.read_exact(&mut rep).unwrap();
            assert_eq!(&rep[4..8], &[0, 0, 0, 0], "import refused");
            Self(c)
        }

        fn submit(&mut self, seq: u32, dir: u32, ep: u32, len: u32, setup: [u8; 8], data: &[u8]) {
            let mut b = Vec::new();
            for v in [p::CMD_SUBMIT, seq, 0x0001_0001, dir, ep, 0, len, 0, 0, 0] {
                b.extend_from_slice(&v.to_be_bytes());
            }
            b.extend_from_slice(&setup);
            b.extend_from_slice(data);
            self.0.write_all(&b).unwrap();
        }

        /// Reads the completion of an IN transfer: (seqnum, status, data).
        fn ret(&mut self) -> (u32, i32, Vec<u8>) {
            let mut h = [0u8; 48];
            self.0.read_exact(&mut h).unwrap();
            let seq = u32::from_be_bytes(h[4..8].try_into().unwrap());
            let status = i32::from_be_bytes(h[20..24].try_into().unwrap());
            let len = i32::from_be_bytes(h[24..28].try_into().unwrap()) as usize;
            let mut data = vec![0u8; len];
            self.0.read_exact(&mut data).unwrap();
            (seq, status, data)
        }

        /// Cancels request `victim`, as the host does when a program closes the port.
        fn unlink(&mut self, seq: u32, victim: u32) {
            let mut b = Vec::new();
            for v in [p::CMD_UNLINK, seq, 0, 0, 0, victim] {
                b.extend_from_slice(&v.to_be_bytes());
            }
            b.extend_from_slice(&[0u8; 24]);
            self.0.write_all(&b).unwrap();
        }

        /// Returns once the server has handled everything sent before (GET_STATUS round trip).
        fn sync(&mut self, seq: u32) {
            self.submit(seq, p::DIR_IN, 0, 2, [0x80, 0, 0, 0, 0, 0, 2, 0], &[]);
            assert_eq!(self.ret(), (seq, 0, vec![0, 0]));
        }
    }

    /// Reads the completion of an OUT transfer (no payload follows).
    fn ret_out(c: &mut Client) -> (u32, i32) {
        let mut h = [0u8; 48];
        c.0.read_exact(&mut h).unwrap();
        (
            u32::from_be_bytes(h[4..8].try_into().unwrap()),
            i32::from_be_bytes(h[20..24].try_into().unwrap()),
        )
    }

    fn opened(server:&UsbipServer,d:&VirtualDevice)->Client{
        let mut h=Client::import(server.port(),d.busid());
        h.submit(1,p::DIR_IN,cdc::EP_DATA_IN,64,[0;8],&[]);
        h.sync(2); assert!(d.is_port_open()); h
    }
    fn send(h:&mut Client,data:&[u8]){
        h.submit(3,p::DIR_OUT,cdc::EP_DATA_OUT,data.len() as u32,[0;8],data);
        assert_eq!(ret_out(h),(3,0));
    }
    #[test] fn full_duplex_disconnect_and_clean_restart(){
        let mut previous=String::new();
        for frame in [&b"first"[..],&b"fresh"[..]]{
            let server=UsbipServer::start().unwrap();
            let a=server.add_device("SyntheticA");let b=server.add_device("SyntheticB");
            assert_ne!(a.busid(),previous);previous=a.busid().to_owned();
            assert_ne!(a.busid(),b.busid());
            let x=a.open_paired().unwrap();let y=b.open_paired().unwrap();
            let mut left=opened(&server,&a);let mut right=opened(&server,&b);
            let local=server.port();
            drop(server);
            assert!(TcpStream::connect(("127.0.0.1",local)).is_err());
            send(&mut left,frame);send(&mut right,b"reply");
            assert_eq!(crate::step(&a,&b,&x,&y).unwrap(),frame.len());
            assert_eq!(crate::step(&b,&a,&y,&x).unwrap(),5);
            assert_eq!(right.ret(),(1,0,frame.to_vec()));
            assert_eq!(left.ret(),(1,0,b"reply".to_vec()));
            send(&mut left,b"discard");drop(right);
            for _ in 0..100{if !b.is_attached(){break} std::thread::sleep(Duration::from_millis(5))}
            assert!(crate::step(&a,&b,&x,&y).is_err());
            a.disconnect();b.disconnect();
        }
    }
    #[test] fn uncertain_delivery_stops_instead_of_repeating(){
        let server=UsbipServer::start().unwrap();
        let a=server.add_device("SyntheticA");let x=a.open_paired().unwrap();
        let mut h=opened(&server,&a);x.deliver(b"fixture").unwrap();assert_eq!(h.ret().2,b"fixture");
        h.unlink(3,1);
        for _ in 0..100{if !a.is_attached(){break} std::thread::sleep(Duration::from_millis(5))}
        assert!(!a.is_attached());assert!(x.deliver(b"no").is_err());a.disconnect();
    }
    #[test] fn worker_stop_and_startup_loss(){
        let server=UsbipServer::start().unwrap();
        let a=server.add_device("SyntheticA");let b=server.add_device("SyntheticB");
        let x=a.open_paired().unwrap();let y=b.open_paired().unwrap();
        let mut left=opened(&server,&a);
        assert!(crate::step(&a,&b,&x,&y).is_err());
        let mut right=opened(&server,&b);
        drop(server);
        let stop=std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope|{
          let pump=scope.spawn(||crate::bridge(&a,&b,&x,&y,&stop));
          send(&mut left,b"abc");assert_eq!(right.ret().2,b"abc");
          send(&mut right,b"xyz");assert_eq!(left.ret().2,b"xyz");
          stop.store(true,std::sync::atomic::Ordering::Release);
          assert!(pump.join().unwrap().is_ok());
        });
        a.disconnect();b.disconnect();
    }
    #[test] fn releasing_probe_handles_does_not_kill_the_pair(){
        let server=UsbipServer::start().unwrap();
        let a=server.add_device("SyntheticA");let b=server.add_device("SyntheticB");
        let x=a.open_paired().unwrap();let y=b.open_paired().unwrap();
        let mut left=opened(&server,&a);let mut right=opened(&server,&b);
        drop(server);
        for h in [&mut left,&mut right]{
            h.0.set_nodelay(true).unwrap();h.unlink(7,1);assert_eq!(h.ret().0,7);
            assert_eq!(crate::step(&a,&b,&x,&y).unwrap(),0);
        }
        for h in [&mut left,&mut right]{
            h.submit(8,p::DIR_IN,cdc::EP_DATA_IN,64,[0;8],&[]);h.sync(9);
        }
        send(&mut left,b"fresh");assert_eq!(crate::step(&a,&b,&x,&y).unwrap(),5);
        assert_eq!(right.ret(),(8,0,b"fresh".to_vec()));
        a.disconnect();b.disconnect();
    }

#[test]
    fn connected_service_forwards_both_directions_and_closes_listener() {
        use std::sync::{atomic::{AtomicBool,Ordering},mpsc};
        let stop=AtomicBool::new(false);
        let (arrivals, clients)=mpsc::channel();
        let (ready, running)=mpsc::channel();
        std::thread::scope(|scope|{
            let flag=&stop;
            let task=scope.spawn(move||crate::serve_pair(["SyntheticA","SyntheticB"],flag,|addr,bus|{
                assert!(addr.ip().is_loopback());
                let mut h=Client::import(addr.port(),bus);
                h.submit(1,p::DIR_IN,cdc::EP_DATA_IN,64,[0;8],&[]);
                h.sync(2);
                arrivals.send((h,addr,bus.to_string())).unwrap();
                Ok(())
            },||{ready.send(()).unwrap();Ok(())}));
            running.recv_timeout(Duration::from_secs(5)).unwrap();
            let (mut a,addr,first)=clients.recv().unwrap();
            let (mut b,other,second)=clients.recv().unwrap();
            assert_eq!(addr,other);assert_ne!(first,second);
            assert!(TcpStream::connect(addr).is_err());
            // Synthetic binary fixtures only. No controller or access frames.
            send(&mut a,b"\x00left\xff");
            assert_eq!(b.ret(),(1,0,b"\x00left\xff".to_vec()));
            send(&mut b,b"\x01right\0");
            assert_eq!(a.ret(),(1,0,b"\x01right\0".to_vec()));
            stop.store(true,Ordering::Release);
            assert!(task.join().unwrap().is_ok());
        })
    }
    #[test]
    fn import_failure_never_announces_running() {
        let mut count=0;
        let mut peer=None;
        let mut addr=None;
        let stop=std::sync::atomic::AtomicBool::new(false);
        let r=crate::serve_pair(["SyntheticA","SyntheticB"],&stop,|target,bus|{
            count+=1;
            addr=Some(target);
            if count==2{return Err(std::io::Error::other("simulated second import lost"))}
            peer=Some(Client::import(target.port(),bus));
            Ok(())
        },||panic!("partial pair announced ready"));
        assert!(r.is_err());assert_eq!(count,2);
        assert!(TcpStream::connect(addr.unwrap()).is_err());
        let mut buf=[0u8;1];
        let closed=std::io::Read::read(&mut peer.unwrap().0,&mut buf);
        assert!(matches!(closed,Ok(0)) || closed.is_err_and(|e|e.kind()==std::io::ErrorKind::ConnectionReset));
    }
    #[test]
    fn duplicate_or_invalid_identity_never_imports(){
        let stop=std::sync::atomic::AtomicBool::new(false);
        for ids in [["SameEnd","sameend"],["","Other"],["/bad","Other"],["1234567890123","Other"]]{
            let r=crate::serve_pair(ids,&stop,|_,_|panic!(),||panic!());
            assert_eq!(r.unwrap_err().kind(),std::io::ErrorKind::InvalidInput);
        }
    }
}
