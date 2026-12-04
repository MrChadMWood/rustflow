//! Source-built, one-shot PostgreSQL retained placement reader.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "retained_placement/linux.rs"]
mod linux;

fn main() {
    #[cfg(target_os = "linux")]
    {
        // The synchronous driver's connect timeout is not an end-to-end
        // deadline (startup exchange and connection drop can also wait).
        std::thread::spawn(|| {
            std::thread::sleep(std::time::Duration::from_secs(15));
            std::process::exit(124);
        });
        if let Err(code) = linux::run() {
            eprintln!("{code}");
            std::process::exit(1);
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        eprintln!("retained_placement_requires_linux");
        std::process::exit(1);
    }
}
