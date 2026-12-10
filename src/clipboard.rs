use std::{
    io::Write,
    process::{Command, Stdio},
};

/// Copies a newline-separated URL list to the desktop clipboard.
///
/// Wayland is preferred (`wl-copy`), followed by X11-compatible tools
/// (`xclip`, then `xsel`). No shell is used, so URL contents are passed as
/// stdin and are never interpreted as commands.
pub fn copy_urls(urls: &[String]) -> Result<&'static str, String> {
    if urls.is_empty() {
        return Err("There are no URLs to copy".to_owned());
    }

    let contents = format_url_list(urls);

    let attempts: [(&str, &[&str], bool, &str); 3] = [
        ("wl-copy", &[], true, "Wayland"),
        ("xclip", &["-selection", "clipboard"], false, "X11 (xclip)"),
        ("xsel", &["--clipboard", "--input"], false, "X11 (xsel)"),
    ];

    let mut errors = Vec::new();
    for (program, args, wait_for_exit, method) in attempts {
        match write_with_command(program, args, &contents, wait_for_exit) {
            Ok(()) => return Ok(method),
            Err(error) => errors.push(format!("{program}: {error}")),
        }
    }

    Err(errors.join("; "))
}

fn format_url_list(urls: &[String]) -> String {
    let mut contents = urls.join("\n");
    contents.push('\n');
    contents
}

fn write_with_command(
    program: &str,
    args: &[&str],
    contents: &str,
    wait_for_exit: bool,
) -> Result<(), String> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| error.to_string())?;

    let Some(mut stdin) = child.stdin.take() else {
        let _ = child.kill();
        return Err("could not open the clipboard command's standard input".to_owned());
    };

    if let Err(error) = stdin.write_all(contents.as_bytes()) {
        drop(stdin);
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("could not send URLs to clipboard: {error}"));
    }
    // Closing stdin signals end-of-input to wl-copy/xclip/xsel.
    drop(stdin);

    if wait_for_exit {
        let output = child
            .wait_with_output()
            .map_err(|error| format!("could not finish clipboard command: {error}"))?;
        if output.status.success() {
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            if stderr.is_empty() {
                Err(format!("command exited with {}", output.status))
            } else {
                Err(stderr)
            }
        }
    } else {
        // X11 clipboard owners normally remain alive until another application
        // replaces the selection. Reap the child in a detached thread later.
        match child.try_wait() {
            Ok(Some(status)) if status.success() => Ok(()),
            Ok(Some(status)) => Err(format!("command exited with {status}")),
            Ok(None) => {
                std::thread::spawn(move || {
                    let _ = child.wait();
                });
                Ok(())
            }
            Err(error) => Err(format!("could not inspect clipboard command: {error}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::format_url_list;

    #[test]
    fn clipboard_payload_uses_one_url_per_line() {
        let urls = [
            "http://127.0.0.1:8787/download/first".to_owned(),
            "http://127.0.0.1:8787/download/second".to_owned(),
        ];
        assert_eq!(
            format_url_list(&urls),
            "http://127.0.0.1:8787/download/first\nhttp://127.0.0.1:8787/download/second\n"
        );
    }
}
