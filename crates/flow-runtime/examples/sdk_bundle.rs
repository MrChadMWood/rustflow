//! Physical SDK handle probe; not task execution or acceptance authority.
use flow_model::profile;
use flow_runtime::sdk_bundle::{SdkPackage, send_descriptor};
use std::{io::Write, os::unix::net::UnixStream};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )?;
    let package = SdkPackage::shipped(&profile)?;
    let fd = rustix::io::dup(std::io::stdin())?;
    let mut stream = UnixStream::from(fd);
    let description = serde_json::to_vec(package.description())?;
    assert!(description.len() < 16384);
    let file = package.sealed_file()?;
    stream.write_all(&(description.len() as u32).to_be_bytes())?;
    stream.write_all(&description)?;
    send_descriptor(&stream, &file)?;
    Ok(())
}
