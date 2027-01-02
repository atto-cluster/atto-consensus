use std::{
    net::SocketAddr,
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};
pub struct Node {
    child: Child,
    pub container: Option<String>,
}
impl Drop for Node {
    fn drop(&mut self) {
        if let Some(name) = &self.container {
            let _ = Command::new("docker").args(["rm", "-f", name]).status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
pub fn mixed() -> bool {
    std::env::var_os("ATTO_MIXED").is_some()
}
pub fn native(id: usize) -> bool {
    mixed() && id <= 2
}
pub fn start(dir: &Path, id: usize, addr: SocketAddr, paired: bool) -> Node {
    spawn_voter(dir, id, addr, paired.then_some("--paired"))
}
pub fn spawn_voter(dir: &Path, id: usize, addr: SocketAddr, mode: Option<&str>) -> Node {
    let mut container = None;
    let mut cmd = if let Some(net) = std::env::var("ATTO_BRIDGE").ok().filter(|_| !native(id)) {
        let name = format!("{net}-{id}{}", mode.filter(|s| *s != "--paired").unwrap_or("").replace('=', "-"));
        let mut c = Command::new("docker");
        #[cfg(unix)]
        let user = {
            use std::os::unix::fs::MetadataExt;
            let m = dir.metadata().unwrap();
            format!("{}:{}", m.uid(), m.gid())
        };
        #[cfg(not(unix))]
        let user = "65532:65532".to_string();
        c.args([
            "run",
            "--rm",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--user",
            &user,
            "--name",
            &name,
            "--network",
            &net,
            "--ip",
            &addr.ip().to_string(),
            "-v",
            &format!("{}:/data", dir.display()),
            "-w",
            "/data",
            "atto-quorum:ci",
        ]);
        container = Some(name);
        c
    } else {
        let bin=option_env!("CARGO_BIN_EXE_atto-quorum").map(std::ffi::OsString::from)
            .or_else(||std::env::var_os("ATTO_QUORUM_BIN"))
            .expect("set ATTO_QUORUM_BIN for an external conformance harness");
        Command::new(bin)
    };
    cmd.arg(id.to_string());
    if let Some(flag) = mode { cmd.arg(flag); }
    let child = cmd.current_dir(dir).spawn().unwrap();
    println!(
        "voter={id} addr={addr} pid={} container={container:?}",
        child.id()
    );
    Node { child, container }
}
pub fn wait<T>(reason: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let t = Instant::now();
    loop {
        if let Some(x) = check() {
            return x;
        }
        assert!(t.elapsed() < Duration::from_secs(25), "timeout: {reason}");
        thread::sleep(Duration::from_millis(100));
    }
}
