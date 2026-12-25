//! Finding the `ferrokv-server` binary.

use std::io;
use std::path::PathBuf;

/// Returns `explicit` if given, else `ferrokv-server` next to the running
/// program, which is where `cargo build --workspace` puts it.
///
/// # Errors
///
/// Returns an error that says how to build it if the file does not exist.
pub fn find(explicit: Option<PathBuf>) -> io::Result<PathBuf> {
    let path = match explicit {
        Some(path) => path,
        None => {
            let name = format!("ferrokv-server{}", std::env::consts::EXE_SUFFIX);
            std::env::current_exe()?.with_file_name(name)
        }
    };
    if path.is_file() {
        // Absolute, so that it does not depend on any later working directory.
        return std::path::absolute(path);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "no node binary at {}; build it with `cargo build -p ferrokv-server` \
             (same profile) or pass --server-bin",
            path.display()
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_binary_explains_how_to_build_it() {
        let error = find(Some("/no/such/server".into())).unwrap_err();
        assert!(error.to_string().contains("cargo build -p ferrokv-server"));
        let this = std::env::current_exe().unwrap();
        assert!(find(Some(this)).unwrap().is_absolute());
    }
}
