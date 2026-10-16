#![forbid(unsafe_code)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use rustix::fs::{Mode, OFlags, fstat, fstatfs, fstatvfs, open};
    let fd = open(
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    let stat = fstat(&fd)?;
    let filesystem = fstatfs(&fd)?;
    let capacity = fstatvfs(&fd)?;
    println!(
        "directory_inode={} filesystem_type={} available_blocks={} block_size={} effective_uid={}",
        stat.st_ino,
        filesystem.f_type,
        capacity.f_bavail,
        capacity.f_frsize,
        rustix::process::geteuid().as_raw()
    );
    let connection = rusqlite::Connection::open_in_memory()?;
    connection.load_extension_disable()?;
    let result = connection.query_row("SELECT load_extension('not-a-library')", [], |row| {
        row.get::<_, String>(0)
    });
    assert!(result.unwrap_err().to_string().contains("not authorized"));
    println!("explicit_extension_disable=verified");
    Ok(())
}
