// SPDX-License-Identifier: MIT
//! A pair of CDC-ACM devices exported on IPv4 loopback to a local USB/IP host.
//! The caller provides the importer. This crate never installs or manages drivers.

#![forbid(unsafe_op_in_unsafe_fn)]
#![allow(dead_code)]

mod driver;
mod usbip;
use std::io;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use usbip::server::{DeviceChannel, UsbipServer, VirtualDevice};

mod model {
    #[derive(Debug, PartialEq, Clone, Copy)]
    pub struct ControlLines {
        pub dtr: bool,
        pub rts: bool,
    }
    impl ControlLines {
        pub const OFF: Self = Self { dtr: false, rts: false };
    }
}

// This source has no production identity. No runtime override is provided.
const ASSIGNMENT: Option<(u16, u16)> = None;

fn assigned() -> io::Result<(u16, u16)> {
    ASSIGNMENT.filter(|(v,p)| *v != 0 && *p != 0 && *v != u16::MAX && *p != u16::MAX)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "USB product allocation required"))
}

// A one-time bus name is local to a single import. It is not a device serial.
fn local_bus_id() -> String {
    let mut bytes = [0u8; 14];
    #[cfg(windows)]
    {
        #[link(name = "bcrypt")]
        unsafe extern "system" {
            fn BCryptGenRandom(algorithm: *mut std::ffi::c_void, output: *mut u8, size: u32, flags: u32) -> i32;
        }
        // SAFETY: the buffer is writable for its exact stated length.
        // The system-preferred RNG flag permits a null algorithm handle.
        let status = unsafe {
            BCryptGenRandom(std::ptr::null_mut(), bytes.as_mut_ptr(), bytes.len() as u32, 2)
        };
        assert_eq!(status, 0, "system entropy unavailable");
    }
    #[cfg(unix)]
    {
        use std::io::Read;
        std::fs::File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut bytes))
            .expect("system entropy unavailable");
    }
    #[cfg(not(any(windows, unix)))]
    compile_error!("A supported system entropy source is required");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn step(a: &VirtualDevice, b: &VirtualDevice, from: &DeviceChannel, to: &DeviceChannel) -> io::Result<usize> {
    if !a.is_attached() || !b.is_attached() {
        return Err(io::Error::other("virtual pair detached"));
    }
    from.pump_to(to)
}

fn bridge(a: &VirtualDevice, b: &VirtualDevice, x: &DeviceChannel, y: &DeviceChannel, stop: &AtomicBool) -> io::Result<()> {
    while !stop.load(Ordering::Acquire) {
        if step(a,b,x,y)? + step(b,a,y,x)? == 0 {
            thread::sleep(Duration::from_millis(2));
        }
    }
    Ok(())
}

/// Returns only the assigned identity compiled into this library.
/// The caller cannot override it from runtime configuration.
pub fn allocation() -> io::Result<(u16, u16)> {
    let (vendor, product) = assigned()?;
    if vendor == 0x1209 && product < 0x2000 {
        return Err(io::Error::other("reserved product number"));
    }
    Ok((vendor, product))
}

/// Connect one private cable. The service supplies its reviewed serials only.
/// The host must still verify PnP identities before using either COM handle.
pub fn connect_pair(
    serials: [&str; 2], stop: &AtomicBool,
    import: impl FnMut(SocketAddrV4, &str) -> io::Result<()>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    allocation()?;
    serve_pair(serials, stop, import, ready)
}

fn serve_pair(
    serials: [&str; 2], stop: &AtomicBool,
    mut import: impl FnMut(SocketAddrV4, &str) -> io::Result<()>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if serials[0].eq_ignore_ascii_case(serials[1])
        || serials.iter().any(|s| !(1..=12).contains(&s.len()) || !s.bytes().all(|b| b.is_ascii_alphanumeric())) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput,"invalid endpoint identities"));
    }
    let check_stop = || if stop.load(Ordering::Acquire) {
        Err(io::Error::new(io::ErrorKind::Interrupted,"stopped"))
    } else { Ok(()) };
    check_stop()?;
    let server = UsbipServer::start()?;
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, server.port());
    let a = server.add_device(serials[0]);
    let b = server.add_device(serials[1]);
    let x = a.open_paired()?;
    let y = b.open_paired()?;
    let result = (|| {
        for device in [&a, &b] {
            check_stop()?;
            let deadline = Instant::now() + Duration::from_secs(7);
            import(address, device.busid())?;
            while !device.is_attached() {
                check_stop()?;
                if Instant::now() >= deadline {
                    return Err(io::Error::new(io::ErrorKind::TimedOut,"import unavailable"));
                }
                thread::sleep(Duration::from_millis(30));
            }
        }
        drop(server);
        check_stop()?;
        if !a.is_attached() || !b.is_attached() {return Err(io::Error::other("incomplete pair"))}
        ready()?;
        bridge(&a,&b,&x,&y,stop)
    })();
    a.disconnect();
    b.disconnect();
    result
}
