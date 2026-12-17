//! Synchronous ConPTY and process-tree ownership for in-process Windows clients.
//! Drain output independently of input, resize and console shutdown: any of
//! these operations can block while the pseudoconsole flushes output.

mod native;
pub use native::{Console, Process, cancel_write};

use std::{
    cmp::Ordering,
    collections::BTreeMap,
    env,
    ffi::{OsStr, OsString},
    io,
    os::windows::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
};

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

fn wide(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut units: Vec<_> = value.encode_wide().collect();
    if units.contains(&0) {
        return Err(invalid("embedded NUL in process input"));
    }
    units.push(0);
    Ok(units)
}

fn executable(command: &str, cwd: Option<&Path>) -> io::Result<PathBuf> {
    if command.contains(['\0', '"']) || command.ends_with(['/', '\\', ' ', '.']) {
        return Err(invalid("invalid Windows executable path"));
    }
    let mut path = PathBuf::from(command);
    let name = path
        .file_name()
        .ok_or_else(|| invalid("missing executable name"))?;
    if name.as_encoded_bytes().contains(&b':') {
        return Err(invalid("invalid executable name"));
    }
    let extension = path.extension().and_then(OsStr::to_str).unwrap_or_default();
    if extension.eq_ignore_ascii_case("bat") || extension.eq_ignore_ascii_case("cmd") {
        return Err(invalid(
            "batch files require an explicit command interpreter",
        ));
    }
    if !extension.eq_ignore_ascii_case("exe") {
        path.as_mut_os_string().push(".exe");
    }
    if path.is_absolute() {
        return Ok(path);
    }
    if path.has_root() || matches!(path.components().next(), Some(Component::Prefix(_))) {
        return Err(invalid("ambiguous drive-relative executable path"));
    }
    if command.contains(['/', '\\']) {
        return match cwd {
            Some(dir) => Ok(dir.join(path)),
            None => std::path::absolute(path),
        };
    }
    // Never let CreateProcessW search the current directory, or use an
    // untrusted child environment override to choose the executable.
    if let Some(search) = env::var_os("PATH") {
        for dir in env::split_paths(&search).filter(|dir| dir.is_absolute()) {
            let candidate = dir.join(&path);
            match candidate.metadata() {
                Ok(info) if info.is_file() => return Ok(candidate),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "executable not found on parent PATH",
    ))
}

// Leave simple switches such as /d and /c unquoted, as std::process::Command
// does. For quoted arguments double trailing slashes and escape inner quotes.
fn command_line(image: &Path, args: &[String]) -> io::Result<Vec<u16>> {
    let mut line = OsString::from("\"");
    line.push(image);
    line.push("\"");
    for arg in args {
        if !arg.is_empty() && !arg.contains([' ', '\t', '"', '\r', '\n', '&', '|', '<', '>', '^']) {
            line.push(" ");
            line.push(arg);
            continue;
        }
        let mut quoted = String::from(" \"");
        let mut slashes = 0;
        for ch in arg.chars() {
            if ch == '\\' {
                slashes += 1;
                continue;
            }
            if ch == '"' {
                slashes = 2 * slashes + 1;
            }
            quoted.extend(std::iter::repeat_n('\\', slashes));
            quoted.push(ch);
            slashes = 0;
        }
        quoted.extend(std::iter::repeat_n('\\', 2 * slashes));
        quoted.push('"');
        line.push(quoted);
    }
    wide(&line)
}

fn environment(env: &BTreeMap<String, OsString>) -> io::Result<Vec<u16>> {
    // Rust's map order is case-sensitive UTF-8; Windows needs case-insensitive
    // ordinal ordering of UTF-16 names. Reject aliases instead of picking one.
    let mut entries: Vec<(Vec<u16>, &OsString)> = Vec::with_capacity(env.len());
    for (key, value) in env {
        if key.is_empty() || key.contains('=') {
            return Err(invalid("invalid environment variable name"));
        }
        let key = wide(OsStr::new(key))?;
        let (mut low, mut high) = (0usize, entries.len());
        while low < high {
            let mid = low.midpoint(high);
            match native::compare_names(&entries[mid].0, &key)? {
                Ordering::Less => low = mid + 1,
                Ordering::Greater => high = mid,
                Ordering::Equal => return Err(invalid("duplicate environment variable name")),
            }
        }
        entries.insert(low, (key, value));
    }
    let mut block = Vec::new();
    for (mut key, value) in entries {
        key.pop();
        block.extend(key);
        block.push(b'=' as u16);
        block.extend(wide(value)?);
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    Ok(block)
}
