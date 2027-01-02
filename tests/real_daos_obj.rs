// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The pool, container, object, key-value, array and transaction API against
//! a real DAOS system. Skipped unless `DAOS_POOL` is set (optional
//! `DAOS_SYS`); with `RUST_DAOS_REQUIRE_REAL=1` a missing variable is a
//! failure.
//!
//! The suite creates containers in `DAOS_POOL`, labelled
//! `rust-daos-test-<pid>-<case>`, and destroys each by the UUID its creation
//! returned at the end of the case, also when the case fails. The first case
//! removes leftovers whose label starts with `rust-daos-test-`; no other
//! container is touched. With `RUST_DAOS_NAMED_FIXTURES=1` (for a pool that
//! other users share) that first case removes nothing, and
//! `container_lifecycle` leaves out its two unlabelled containers.
//!
//! ```text
//! CRT_MRC_ENABLE=0 DAOS_POOL=tank cargo test --test real_daos_obj
//! cargo test --test real_daos_obj -- --ignored     # also the multi-engine cases
//! ```

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use daos::array::ArrayRange;
use daos::cont::{ContainerCreate, Layout, RedundancyLevel};
use daos::kv::KV_AKEY;
use daos::obj::{
    key_u64, u64_key, ClassHints, Cond, Extreme, KeyLevel, KeyQuery, ObjectClass, ObjectId,
    ObjectType, OpenMode, Recx,
};
use daos::pool::{Access, PoolOptions};
use daos::tx::{TxMode, TxOptions};
use daos::{
    Array, Consistency, Container, EffectiveConsistency, Error, InitOptions, Kv, MountOptions,
    Object, Pool, Uuid,
};

const PREFIX: &str = "rust-daos-test-";
const T: Duration = Duration::from_secs(60);

struct Env {
    pool: String,
    sys: Option<String>,
}

fn env() -> Env {
    match std::env::var("DAOS_POOL") {
        Ok(pool) => Env {
            pool,
            sys: std::env::var("DAOS_SYS").ok(),
        },
        Err(_) => {
            if std::env::var("RUST_DAOS_REQUIRE_REAL").as_deref() == Ok("1") {
                panic!("RUST_DAOS_REQUIRE_REAL=1 but DAOS_POOL is not set");
            }
            skip("DAOS_POOL is not set");
        }
    }
}

/// Init (first statement of every case, before threads) and connect.
fn setup() -> (Env, Pool) {
    let e = env();
    // SAFETY: called first in a single-threaded test subprocess.
    unsafe { daos::init(&InitOptions::default()) }.expect("daos::init");
    let pool = connect(&e, Access::ReadWrite);
    (e, pool)
}

fn connect(e: &Env, access: Access) -> Pool {
    let mut o = PoolOptions::new(&e.pool).access(access);
    if let Some(s) = &e.sys {
        o = o.sys_name(s);
    }
    Pool::connect_with(&o).expect("pool connect")
}

/// True when the pool is shared with others: only containers this run
/// created by name are touched.
fn named_fixtures_only() -> bool {
    std::env::var("RUST_DAOS_NAMED_FIXTURES").as_deref() == Ok("1")
}

/// Append one line to the file named by `RUST_DAOS_FIXTURE_LEDGER`, written
/// in one call; nothing without the variable. A script that runs the suite
/// reads it to destroy the containers a killed case left, by their UUIDs.
fn ledger(line: &str) {
    use std::io::Write;
    let Some(path) = std::env::var_os("RUST_DAOS_FIXTURE_LEDGER") else {
        return;
    };
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap_or_else(|e| panic!("ledger {path:?}: {e}"));
    f.write_all(format!("{line}\n").as_bytes())
        .and_then(|()| f.flush())
        .unwrap_or_else(|e| panic!("ledger {path:?}: {e}"));
}

/// The file that takes the output of a create by the tool for `label`:
/// beside the ledger, or in the directory of the test binary without one.
fn tool_output_path(label: &str) -> std::path::PathBuf {
    let dir = match std::env::var_os("RUST_DAOS_FIXTURE_LEDGER") {
        Some(l) => std::path::PathBuf::from(l)
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_default(),
        None => std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf(),
    };
    dir.join(format!("{label}.out"))
}

/// Run `daos container create` (the tool of `RUST_DAOS_TOOL`, default
/// `daos`) for `label` with its standard output and error in the file of
/// [`tool_output_path`], so that the UUID it prints is on disk at once.
/// The ledger gets `intent <label> <file>` first. Returns the exit status
/// and the text of the file. The tool gets the path of the file in
/// `RUST_DAOS_TOOL_OUTPUT`.
fn create_with_tool(label: &str, args: &[&str]) -> (std::process::ExitStatus, String) {
    let path = tool_output_path(label);
    ledger(&format!("intent {label} {}", path.display()));
    let out = std::fs::File::create(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    let err = out.try_clone().unwrap();
    let tool = std::env::var("RUST_DAOS_TOOL").unwrap_or_else(|_| "daos".into());
    let status = std::process::Command::new(&tool)
        .args(args)
        .env("RUST_DAOS_TOOL_OUTPUT", &path)
        .stdin(std::process::Stdio::null())
        .stdout(out)
        .stderr(err)
        .status();
    let status = match status {
        Ok(s) => s,
        Err(e) => {
            if std::env::var("RUST_DAOS_REQUIRE_REAL").as_deref() == Ok("1") {
                panic!("RUST_DAOS_REQUIRE_REAL=1 but `{tool}` cannot be run: {e}");
            }
            skip(&format!("the `{tool}` tool cannot be run: {e}"));
        }
    };
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    (status, text)
}

/// The UUID after "Successfully created container " in `text`.
fn printed_uuid(text: &str) -> Option<Uuid> {
    text.split("Successfully created container ")
        .nth(1)
        .and_then(|rest| rest.get(..36))
        .and_then(Uuid::parse)
}

/// A test container that is destroyed when dropped (also on panic), by the
/// UUID recorded when it was made.
struct TestCont {
    pool: Pool,
    label: String,
    uuid: Uuid,
    /// The container is destroyed; the drop has nothing left to do.
    destroyed: bool,
}

impl TestCont {
    /// The label of a container of the running case.
    fn label_for(suffix: &str) -> String {
        let case = std::env::var("RUST_DAOS_CASE").unwrap_or_default();
        format!("{PREFIX}{}-{case}{suffix}", std::process::id())
    }

    fn create(pool: &Pool, suffix: &str, spec: ContainerCreate) -> TestCont {
        let label = Self::label_for(suffix);
        ledger(&format!("intent {label}"));
        let uuid = pool
            .create_container(&spec.label(label.clone()))
            .unwrap_or_else(|e| panic!("create {label}: {e}"));
        ledger(&format!("made {uuid} {label}"));
        TestCont {
            pool: pool.clone(),
            label,
            uuid,
            destroyed: false,
        }
    }

    fn open(&self) -> Container {
        self.pool.open_container(&self.label).unwrap()
    }

    /// Destroy the container before the case ends and return the result, for
    /// a case that ends the process itself. After a failure the drop tries
    /// once more.
    fn destroy(mut self) -> Result<(), Error> {
        self.remove()
    }

    fn remove(&mut self) -> Result<(), Error> {
        self.pool.destroy_container(&self.uuid.to_string(), true)?;
        self.gone();
        Ok(())
    }

    /// The container has been destroyed.
    fn gone(&mut self) {
        self.destroyed = true;
        ledger(&format!("gone {}", self.uuid));
    }
}

impl Drop for TestCont {
    fn drop(&mut self) {
        if self.destroyed {
            return;
        }
        if let Err(e) = self.remove() {
            eprintln!("cleanup of {} ({}) failed: {e}", self.label, self.uuid);
        }
    }
}

fn oid(c: &Container, t: ObjectType, class: ObjectClass) -> ObjectId {
    c.oid_allocator()
        .next(t, class, ClassHints::default())
        .unwrap()
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[2] ^ seed)
        .collect()
}

// ---------------------------------------------------------------------------

fn sweep_leftovers() {
    let (_e, pool) = setup();
    if named_fixtures_only() {
        println!("RUST_DAOS_NAMED_FIXTURES=1: no container is removed by label");
        return;
    }
    for c in pool.list_containers().unwrap() {
        if c.label.starts_with(PREFIX) {
            match pool.destroy_container(&c.label, true) {
                Ok(()) => println!("removed leftover {}", c.label),
                Err(e) => println!("could not remove {}: {e}", c.label),
            }
        }
    }
}

/// Every required symbol resolves through the libdfs handle; which names the
/// loader used. With `RUST_DAOS_SYMBOLS_OUT=<file>` the lines are written
/// there too (abi/symbols-installed.txt).
fn symbols() {
    let _ = env();
    let r = unsafe { daos::init(&InitOptions::default()) }.unwrap();
    println!("library: {:?}", r.library);
    assert!(
        r.library.plain_names.is_empty(),
        "{:?}",
        r.library.plain_names
    );
    assert!(
        r.library.missing_symbols.is_empty(),
        "{:?}",
        r.library.missing_symbols
    );
    let lib = unsafe {
        libloading::os::unix::Library::open(
            Some("libdfs.so"),
            libloading::os::unix::RTLD_NOW | libloading::os::unix::RTLD_LOCAL,
        )
    }
    .unwrap();
    let names = include_str!("../abi/symbols.txt");
    let mut out = String::new();
    let mut missing = Vec::new();
    for name in names
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let found = unsafe { lib.get::<*mut libc::c_void>(name.as_bytes()) }.is_ok();
        out.push_str(&format!(
            "{name} {}\n",
            if found { "found" } else { "absent" }
        ));
        if !found {
            missing.push(name);
        }
    }
    print!("{out}");
    if let Ok(p) = std::env::var("RUST_DAOS_SYMBOLS_OUT") {
        std::fs::write(p, &out).unwrap();
    }
    assert!(missing.is_empty(), "absent: {missing:?}");
}

fn pool_query() {
    let (e, pool) = setup();
    let info = pool.query().unwrap();
    println!("pool info: {info:#?}");
    assert!(info.targets > 0);
    assert!(info.nodes > 0);
    assert!(info.space.scm.total > 0 || info.space.nvme.total > 0);
    if !pool.uuid().is_nil() {
        assert_eq!(info.uuid, pool.uuid());
    }
    let by_uuid = Pool::connect_with(&PoolOptions::new(info.uuid.to_string())).unwrap();
    assert_eq!(by_uuid.query().unwrap().uuid, info.uuid);
    let t = pool.query_target(0, 0).unwrap();
    println!("rank 0 target 0: {t:?}");
    let list = pool.list_containers().unwrap();
    println!("{} containers", list.len());
    if let Ok(c) = std::env::var("DAOS_CONT") {
        assert!(list.iter().any(|x| x.label == c), "{c} not listed");
    }
    let _ = e;
}

/// The first objects of a new POSIX container are not those of DFS: they
/// begin without a key, and the container mounts after they were punched.
fn first_objects_of_a_posix_container() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().layout(Layout::Posix));
    let c = tc.open();
    let ids = c.oid_allocator();
    for class in [ObjectClass::UNKNOWN, ObjectClass::S1] {
        let id = ids
            .next(ObjectType::MultiHashed, class, ClassHints::default())
            .unwrap();
        println!("{class:?}: {id}");
        assert_ne!(id.lo, 0);
        let o = c.object(id, OpenMode::ReadWrite).unwrap();
        let keys: Vec<_> = o.dkeys().unwrap().map(Result::unwrap).collect();
        assert!(keys.is_empty(), "a new object has the keys {keys:?}");
        o.put_single(None, b"d", b"a", b"v").unwrap();
        o.punch(None).unwrap();
        o.close().unwrap();
    }
    let dfs = c.mount_dfs().unwrap();
    dfs.write("/f", b"x").unwrap();
    assert_eq!(dfs.read("/f").unwrap(), b"x");
    dfs.close(T).unwrap();
    c.close(T).unwrap();
}

fn container_lifecycle() {
    let (_e, pool) = setup();
    let generic = TestCont::create(
        &pool,
        "-g",
        ContainerCreate::new()
            .redundancy_factor(0)
            .redundancy_level(RedundancyLevel::Rank),
    );
    let posix = TestCont::create(&pool, "-p", ContainerCreate::new().layout(Layout::Posix));
    let c = generic.open();
    let info = c.query().unwrap();
    assert_eq!(info.uuid, c.uuid());
    assert_eq!(info.open_handles, 1);
    let by_uuid = pool.open_container(&c.uuid().to_string()).unwrap();
    assert_eq!(by_uuid.uuid(), c.uuid());
    let props = c.properties().unwrap();
    println!(
        "properties: {props:#?} checksum {:?}",
        props.checksum_name()
    );
    assert_eq!(props.label.as_deref(), Some(generic.label.as_str()));
    assert_eq!(props.layout, Some(Layout::Unknown));
    assert_eq!(props.redundancy_factor, Some(0));
    assert_eq!(props.redundancy_level, Some(1));
    let p = posix.open();
    assert_eq!(p.properties().unwrap().layout, Some(Layout::Posix));
    // Destroy with an open handle under the same strings: Busy, no call.
    assert!(matches!(
        pool.destroy_container(&generic.label, true),
        Err(Error::Busy { .. })
    ));
    // Under another string DAOS itself refuses without force.
    let e = pool
        .destroy_container(&c.uuid().to_string(), false)
        .unwrap_err();
    println!("destroy by uuid with an open handle: {e}");
    c.close(T).unwrap();
    by_uuid.close(T).unwrap();
    p.close(T).unwrap();
    if named_fixtures_only() {
        println!("RUST_DAOS_NAMED_FIXTURES=1: the unlabelled containers are left out");
        return;
    }
    // Unlabelled routes: destroyed by UUID string.
    let anon_g = pool.create_container(&ContainerCreate::new()).unwrap();
    let anon_p = pool
        .create_container(&ContainerCreate::new().layout(Layout::Posix))
        .unwrap();
    let d = pool
        .open_container(&anon_p.to_string())
        .unwrap()
        .mount_dfs()
        .unwrap();
    d.write("/x", b"1").unwrap();
    d.close(T).unwrap();
    drop(d);
    pool.destroy_container(&anon_g.to_string(), false).unwrap();
    pool.destroy_container(&anon_p.to_string(), false).unwrap();
    let e = pool.open_container(&anon_g.to_string()).unwrap_err();
    assert!(e.is_not_found(), "{e}");
    println!(
        "open of a destroyed container: {e}, missing_resource {:?}",
        e.missing_resource()
    );
    assert_eq!(e.class(), daos::ErrorClass::NotFound, "{e}");
    assert_eq!(e.scope(), daos::ErrorScope::Container, "{e}");
}

/// Take over the container that one `daos container create` call made under
/// `label`, from the output of that call ([`create_with_tool`]).
///
/// The tool prints the UUID as soon as the container exists and can still
/// fail afterwards. So the UUID it printed is put under a [`TestCont`]
/// before anything is checked: whatever fails later, the container is
/// destroyed by that UUID. A call that printed no UUID fails the case and
/// nothing is removed for it: the UUID of a container comes from its own
/// creation only. A failed exit status is accepted in one case: some
/// releases report a failed query of the new container. A failed open of
/// it is not accepted.
fn adopt_created_container(
    pool: &Pool,
    label: &str,
    status: std::process::ExitStatus,
    text: &str,
) -> TestCont {
    let Some(uuid) = printed_uuid(text) else {
        assert!(
            !status.success(),
            "the tool printed no UUID for {label}\n{text}"
        );
        panic!("the tool did not create {label}: {status:?}\n{text}");
    };
    let tc = TestCont {
        pool: pool.clone(),
        label: label.to_string(),
        uuid,
        destroyed: false,
    };
    ledger(&format!("made {uuid} {label}"));
    if !status.success() {
        println!("daos container create: {status:?}\n{text}");
        assert!(
            text.contains("failed to query new container")
                && !text.contains("failed to open new container"),
            "the tool failed after it created {label}"
        );
    }
    let listed = pool
        .list_containers()
        .unwrap()
        .into_iter()
        .find(|c| c.label == label)
        .map(|c| c.uuid);
    assert_eq!(listed, Some(uuid), "{label} is not listed with that UUID");
    tc
}

/// Hidden: create a balanced container through the tool and take it over.
/// The parent case puts a wrapper in place of the tool.
fn helper_balanced_create_fails() {
    let (e, pool) = setup();
    let label = std::env::var("RUST_DAOS_FIXTURE_LABEL").expect("RUST_DAOS_FIXTURE_LABEL");
    let (status, text) = create_with_tool(
        &label,
        &[
            "container",
            "create",
            &e.pool,
            &label,
            "--type",
            "POSIX",
            "--mode",
            "balanced",
        ],
    );
    let _tc = adopt_created_container(&pool, &label, status, &text);
}

/// A create that reports success and then fails leaves no container behind,
/// whether the failure is one the suite accepts or not. The real tool
/// writes into the file that takes the output of the create, and the UUID
/// can be read from it while the tool that the suite started still runs.
fn container_left_by_a_failed_create_is_removed() {
    use std::os::unix::fs::PermissionsExt;
    let (_e, pool) = setup();
    // Skips (or fails, when a real system is required) without the tool.
    let _ = daos_tool(&["version"]);
    let real = std::env::var("RUST_DAOS_TOOL").unwrap_or_else(|_| "daos".into());
    let exe = std::env::current_exe().unwrap();
    let dir = exe
        .parent()
        .unwrap()
        .join(format!("failed-create-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let wrapper = dir.join("daos-wrapper.sh");
    let checker = dir.join("daos-check.sh");
    // Stands in for the tool: runs the checking script with the output it
    // was given, records the size of the output file, keeps the UUID,
    // waits until the parent has seen it, then adds one error line of its
    // own to its output and fails. Every exit is recorded.
    std::fs::write(
        &wrapper,
        concat!(
            "#!/bin/sh\n",
            "finish() { printf 'exit %s\\n' \"$1\" >>\"$RUST_DAOS_WRAPPER_STATUS\"; exit \"$1\"; }\n",
            "[ -n \"${RUST_DAOS_TOOL_OUTPUT:-}\" ] && [ -f \"$RUST_DAOS_TOOL_OUTPUT\" ] || finish 5\n",
            "[ -f /proc/$$/fd/1 ] || finish 5\n",
            "\"$RUST_DAOS_REAL_TOOL\" \"$@\"\n",
            "printf 'size %s\\n' \"$(stat -c %s \"$RUST_DAOS_TOOL_OUTPUT\")\" >>\"$RUST_DAOS_WRAPPER_STATUS\"\n",
            "uuid=$(sed -n 's/.*Successfully created container \\([0-9a-f-]\\{36\\}\\).*/\\1/p' \"$RUST_DAOS_TOOL_OUTPUT\" | head -n 1)\n",
            "[ -n \"$uuid\" ] || finish 3\n",
            "printf '%s\\n' \"$uuid\" >\"$RUST_DAOS_CREATED_UUID\"\n",
            "i=0\n",
            "while [ ! -e \"$RUST_DAOS_SEEN\" ]; do\n",
            "    i=$((i + 1)); [ \"$i\" -le 600 ] || finish 4\n",
            "    sleep 0.1\n",
            "done\n",
            "printf '%s\\n' \"$RUST_DAOS_FAIL_LINE\"\n",
            "finish 1\n",
        ),
    )
    .unwrap();
    // Becomes the real tool only when its standard output and error are
    // the output file itself.
    std::fs::write(
        &checker,
        concat!(
            "#!/bin/sh\n",
            "a=$(stat -L -c '%d:%i' /proc/$$/fd/1 2>&1)\n",
            "b=$(stat -L -c '%d:%i' /proc/$$/fd/2 2>&1)\n",
            "c=$(stat -L -c '%d:%i' \"$RUST_DAOS_TOOL_OUTPUT\" 2>&1)\n",
            "if [ \"$a\" = \"$c\" ] && [ \"$b\" = \"$c\" ]; then\n",
            "    printf 'same' >\"$RUST_DAOS_OUTPUT_CHECK\"\n",
            "    exec \"$RUST_DAOS_TRUE_TOOL\" \"$@\"\n",
            "fi\n",
            "printf 'different: %s %s %s' \"$a\" \"$b\" \"$c\" >\"$RUST_DAOS_OUTPUT_CHECK\"\n",
            "exit 6\n",
        ),
    )
    .unwrap();
    for f in [&wrapper, &checker] {
        std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut failures = Vec::new();
    for (suffix, line, must_pass) in [
        ("-open", "ERROR: daos: failed to open new container", false),
        ("-query", "ERROR: daos: failed to query new container", true),
    ] {
        let label = TestCont::label_for(suffix);
        let out_path = tool_output_path(&label);
        let uuid_file = dir.join(format!("uuid{suffix}"));
        let status_file = dir.join(format!("status{suffix}"));
        let check_file = dir.join(format!("check{suffix}"));
        let seen_file = dir.join(format!("seen{suffix}"));
        for f in [&status_file, &check_file] {
            std::fs::write(f, "").unwrap();
        }
        let _ = std::fs::remove_file(&seen_file);
        // Reads the output file while the helper runs, until it holds a
        // UUID; then lets the wrapper go on.
        let stop = Arc::new(AtomicBool::new(false));
        let reader = {
            let (out_path, seen_file, stop) = (out_path.clone(), seen_file.clone(), stop.clone());
            thread::spawn(move || {
                let t0 = Instant::now();
                loop {
                    let found = std::fs::read_to_string(&out_path)
                        .ok()
                        .and_then(|t| printed_uuid(&t));
                    if let Some(u) = found {
                        std::fs::write(&seen_file, "").unwrap();
                        return Some(u);
                    }
                    if stop.load(Ordering::SeqCst) || t0.elapsed() > T {
                        return None;
                    }
                    thread::sleep(Duration::from_millis(50));
                }
            })
        };
        let passed = run_helper(
            "balanced_create_fails",
            &[
                ("RUST_DAOS_TOOL", wrapper.to_str().unwrap()),
                ("RUST_DAOS_REAL_TOOL", checker.to_str().unwrap()),
                ("RUST_DAOS_TRUE_TOOL", &real),
                ("RUST_DAOS_CREATED_UUID", uuid_file.to_str().unwrap()),
                ("RUST_DAOS_FAIL_LINE", line),
                ("RUST_DAOS_FIXTURE_LABEL", &label),
                ("RUST_DAOS_WRAPPER_STATUS", status_file.to_str().unwrap()),
                ("RUST_DAOS_OUTPUT_CHECK", check_file.to_str().unwrap()),
                ("RUST_DAOS_SEEN", seen_file.to_str().unwrap()),
            ],
        );
        stop.store(true, Ordering::SeqCst);
        let seen = reader.join().unwrap();
        println!("{line}: helper passed = {passed}");
        let check = std::fs::read_to_string(&check_file).unwrap_or_default();
        let status = std::fs::read_to_string(&status_file).unwrap_or_default();
        let status_lines: Vec<&str> = status.lines().collect();
        println!("{line}: check {check:?}, wrapper {status_lines:?}");
        // The real tool was refused before it started: no container can
        // exist for this label.
        if check.starts_with("different") || status_lines.contains(&"exit 5") {
            ledger(&format!("never {label}"));
        }
        if check != "same" {
            failures.push(format!(
                "{line}: the real tool was not started on the output file: {check:?}"
            ));
        }
        let created = std::fs::read_to_string(&uuid_file)
            .ok()
            .and_then(|t| Uuid::parse(t.trim()));
        if seen.is_none() || seen != created {
            failures.push(format!(
                "{line}: UUID read while the tool ran {seen:?}, recorded by the wrapper {created:?}"
            ));
        }
        if !matches!(status_lines[..], [s, "exit 1"] if s.starts_with("size ")) {
            failures.push(format!("{line}: wrapper record {status_lines:?}"));
        }
        // Everything the real tool wrote lies before the size the wrapper
        // recorded when it had ended; what follows, to the end of the file,
        // is the wrapper's own. Without a size there is nothing to compare,
        // and that fails too.
        let size = status_lines
            .iter()
            .find_map(|l| l.strip_prefix("size "))
            .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|n| n.parse::<usize>().ok());
        let text = std::fs::read(&out_path).unwrap_or_default();
        match size.and_then(|n| text.get(n..)) {
            Some(tail) if tail == format!("{line}\n").as_bytes() => {}
            Some(tail) => failures.push(format!(
                "{line}: the output after the real tool is {:?}",
                String::from_utf8_lossy(tail)
            )),
            None => failures.push(format!(
                "{line}: no size of the real tool's output in {:?} that lies within its {} bytes",
                status_lines,
                text.len()
            )),
        }
        if let Some(l) = std::env::var_os("RUST_DAOS_FIXTURE_LEDGER") {
            let want = format!("intent {label} {}", out_path.display());
            let text = std::fs::read_to_string(&l).unwrap_or_default();
            if !text.lines().any(|x| x == want) {
                failures.push(format!("{line}: the ledger has no line {want:?}"));
            }
        }
        if passed != must_pass {
            failures.push(format!("{line}: helper passed = {passed}"));
        }
        let listed = pool.list_containers().unwrap();
        let Some(uuid) = created else {
            // Nothing is removed by label: only report what is there.
            let found: Vec<_> = listed.iter().filter(|c| c.label == label).collect();
            failures.push(format!("{line}: no UUID was recorded; listed: {found:?}"));
            continue;
        };
        if listed.iter().any(|c| c.uuid == uuid) {
            let removed = pool.destroy_container(&uuid.to_string(), true);
            if removed.is_ok() {
                ledger(&format!("made {uuid} {label}"));
                ledger(&format!("gone {uuid}"));
            }
            failures.push(format!(
                "{line}: container {uuid} was left behind (removed now: {removed:?})"
            ));
        }
        if std::env::var_os("RUST_DAOS_FIXTURE_LEDGER").is_none() {
            let _ = std::fs::remove_file(&out_path);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A container created in the balanced mode mounts with the default
/// request and runs with DTX; a relaxed request is refused by libdfs.
fn balanced_container_mounts() {
    let (e, pool) = setup();
    let label = TestCont::label_for("");
    let (status, text) = create_with_tool(
        &label,
        &[
            "container",
            "create",
            &e.pool,
            &label,
            "--type",
            "POSIX",
            "--mode",
            "balanced",
        ],
    );
    let tc = adopt_created_container(&pool, &label, status, &text);
    let c = tc.open();
    let auto = c.mount_dfs().unwrap();
    assert_eq!(auto.requested_consistency(), Consistency::Auto);
    assert_eq!(auto.effective_consistency(), EffectiveConsistency::Dtx);
    let explicit = c
        .mount_dfs_with(&MountOptions::new().consistency(Consistency::Balanced))
        .unwrap();
    assert_eq!(explicit.effective_consistency(), EffectiveConsistency::Dtx);
    assert_eq!(
        auto.attributes().unwrap().consistency,
        Consistency::Balanced
    );
    let err = c
        .mount_dfs_with(&MountOptions::new().consistency(Consistency::Relaxed))
        .unwrap_err();
    println!("relaxed request on a balanced container: {err}");
    assert!(
        matches!(
            err,
            Error::Dfs {
                op: "dfs_mount",
                errno: libc::EPERM,
                ..
            }
        ),
        "{err}"
    );
    auto.write("/dir/f", b"balanced").unwrap();
    assert_eq!(explicit.read("/dir/f").unwrap(), b"balanced");
    // The default request replaces a file there, in a transaction.
    auto.write("/dir/g", b"replacement").unwrap();
    auto.rename("/dir/g", "/dir/f").unwrap();
    assert_eq!(explicit.read("/dir/f").unwrap(), b"replacement");
    assert!(!auto.exists("/dir/g").unwrap());
    auto.rename_dir("/dir", "/moved").unwrap();
    assert_eq!(explicit.read("/moved/f").unwrap(), b"replacement");
    explicit.close(T).unwrap();
    auto.close(T).unwrap();
    c.close(T).unwrap();
}

/// Creation hints decide the classes DFS picks: files with one group,
/// directories spread over the pool.
fn container_hints() {
    let (_e, pool) = setup();
    let hints = "file:single,dir:max";
    // Offered from DAOS 2.6.4 on.
    if !daos::library_info().unwrap().has_reinit {
        let spec = ContainerCreate::new().layout(Layout::Posix).hints(hints);
        let r = pool.create_container(&spec);
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
        return;
    }
    let tc = TestCont::create(
        &pool,
        "",
        ContainerCreate::new()
            .layout(Layout::Posix)
            .redundancy_factor(0)
            .hints(hints),
    );
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    let attributes = dfs.attributes().unwrap();
    println!("attributes: {attributes:?}");
    assert_eq!(attributes.hints, hints);
    dfs.write("/dir/file", b"hinted").unwrap();
    let file = dfs.layout("/dir/file").unwrap();
    let dir = dfs.layout("/dir").unwrap();
    println!("file: {file:?}\ndirectory: {dir:?}");
    assert_eq!(file.object_id.groups(), 1, "file:single");
    assert_eq!(file.object_id.shards_per_group(), Some(1));
    let targets = pool.query().unwrap().targets;
    if targets >= 2 {
        assert!(dir.object_id.groups() > 1, "dir:max on {targets} targets");
    } else {
        println!("one target: dir:max cannot show");
    }
    // The root directory was made with the hints as well.
    let root = dfs.layout("/").unwrap();
    println!("root: {root:?}");
    assert_eq!(root.file_default_class, dir.file_default_class);
    dfs.close(T).unwrap();
    c.close(T).unwrap();
}

/// An erasure-code class as the default of a directory, on a system that
/// can place it (three engines, `rd_fac` 1 at rank level).
fn multi_engine_directory_ec_defaults() {
    let (_e, pool) = setup();
    require_engines(&pool, 3, "EC_2P1G1 as a directory default");
    let tc = TestCont::create(
        &pool,
        "",
        ContainerCreate::new()
            .layout(Layout::Posix)
            .redundancy_factor(1)
            .redundancy_level(RedundancyLevel::Rank),
    );
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    let ec = ObjectClass::EC_2P1G1;
    dfs.write("/d/old", b"old").unwrap();
    // The mount holds a handle of the directory.
    dfs.metadata("/d/old").unwrap();
    let old = dfs.layout("/d/old").unwrap();
    let before = dfs.layout("/d").unwrap();
    let mut defaults = daos::DirDefaults::default();
    defaults.object_class = Some(ec);
    let unsupported = |r: Result<(), Error>| matches!(r, Err(Error::Unsupported { .. }));
    // A directory object of that class is refused on every release.
    assert!(unsupported(dfs.create_dir_with("/ecdir", ec)));
    assert!(!dfs.exists("/ecdir").unwrap());
    if !daos::library_info().unwrap().has_connect_snap {
        // DAOS 2.6: 2.6.4 would use the class for sub-directories too.
        assert!(unsupported(dfs.set_dir_defaults("/d", &defaults)));
        assert_eq!(dfs.layout("/d").unwrap(), before);
        println!("DAOS 2.6: an erasure-code default is refused");
    } else {
        dfs.set_dir_defaults("/d", &defaults).unwrap();
        let data = pattern(3 << 20, 9);
        dfs.write("/d/new", &data).unwrap();
        dfs.create_dir("/d/sub").unwrap();
        let new = dfs.layout("/d/new").unwrap();
        let sub = dfs.layout("/d/sub").unwrap();
        println!("new file: {new:?} {:?}", new.object_id.geometry());
        println!("new directory: {sub:?} {:?}", sub.object_id.geometry());
        assert_eq!(new.object_class, ec);
        assert_eq!(
            new.object_id.geometry().unwrap().redundancy,
            daos::obj::ClassRedundancy::ErasureCode { data: 2, parity: 1 }
        );
        assert_eq!(new.object_id.shards_per_group(), Some(3));
        assert!(dfs.read("/d/new").unwrap() == data);
        // The sub-directory itself is not erasure coded, and hands the
        // default on to its files.
        assert!(!sub.object_id.is_erasure_coded());
        assert_eq!(sub.file_default_class, Some(ec));
        dfs.write("/d/sub/deep", b"deep").unwrap();
        assert_eq!(dfs.layout("/d/sub/deep").unwrap().object_class, ec);
        assert_eq!(dfs.layout("/d/old").unwrap(), old);
        assert_eq!(dfs.read_dir_plus("/d").unwrap().count(), 3);
    }
    dfs.close(T).unwrap();
    c.close(T).unwrap();
}

/// `RUST_DAOS_EXPECT_DAOS` when it names an exact release (`2.8.1`).
fn exact_release() -> Option<String> {
    let v = std::env::var("RUST_DAOS_EXPECT_DAOS").ok()?;
    (v.split('.').count() == 3).then_some(v)
}

/// `daos_array_set_size` of the loaded library, for raw calls.
fn library_set_size_fn() -> unsafe extern "C" fn(RawHandle, RawHandle, u64, *mut libc::c_void) -> i32
{
    // SAFETY: the prototype of daos_array_set_size.
    unsafe {
        *loaded_library()
            .get::<unsafe extern "C" fn(RawHandle, RawHandle, u64, *mut libc::c_void) -> i32>(
                b"daos_array_set_size",
            )
            .expect("daos_array_set_size")
    }
}

/// A size one cell past the start of a chunk. `Array::set_size` refuses
/// it on every release and changes nothing. What `daos_array_set_size` of
/// the library does with it is checked by a direct call: libdaos before
/// 2.8.1 keeps the rest of that chunk and zeroes the cell that was to
/// stay, which is why `Array::set_size`, `File::set_len` and `File::punch`
/// refuse such sizes.
fn array_set_size_one_past_chunk_start() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().redundancy_factor(0));
    let c = tc.open();
    let content = b"ABCDEFGHIJ";
    let fresh = || {
        let a = c
            .array_create(oid(&c, ObjectType::Array, ObjectClass::S1), 1, 4)
            .unwrap();
        a.write_at(None, 0, content).unwrap();
        assert_eq!(a.size(None).unwrap(), 10);
        a
    };
    let read_all = |a: &daos::Array| {
        let size = a.size(None).unwrap();
        let mut buf = vec![0xffu8; size as usize];
        if size > 0 {
            a.read_at(None, 0, &mut buf).unwrap();
        }
        (size, buf)
    };
    // A size in the middle of a chunk is right on every release.
    let a = fresh();
    a.set_size(None, 6).unwrap();
    let (size, bytes) = read_all(&a);
    println!(
        "set_size(6): size {size}, bytes {:?}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!((size, bytes.as_slice()), (6, &b"ABCDEF"[..]));
    a.close().unwrap();
    // One cell past the start of the second chunk: refused, nothing changed.
    let a = fresh();
    let r = a.set_size(None, 5);
    println!("set_size(5) on chunks of 4: {r:?}");
    assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    let (size, bytes) = read_all(&a);
    assert_eq!((size, bytes.as_slice()), (10, &content[..]));
    // The same size through the library itself.
    // SAFETY: the prototype of daos_array_set_size; a live array handle;
    // no transaction; ev NULL.
    let rc = unsafe {
        library_set_size_fn()(
            RawHandle { cookie: a.as_raw() },
            RawHandle { cookie: 0 },
            5,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0, "daos_array_set_size");
    let (size, bytes) = read_all(&a);
    println!(
        "daos_array_set_size(5) on chunks of 4: size {size}, bytes {:?}",
        bytes.iter().map(|b| *b as char).collect::<String>()
    );
    let got = (size, bytes.as_slice());
    match exact_release().as_deref() {
        Some("2.8.1") => assert_eq!(got, (5, &b"ABCDE"[..]), "DAOS 2.8.1 sets this size"),
        // The rest of the second chunk stays and the cell that was to be
        // kept reads as zero.
        Some("2.6.0" | "2.6.1" | "2.6.2" | "2.6.3" | "2.6.4" | "2.6.5" | "2.8.0") => assert_eq!(
            got,
            (8, &b"ABCD\0FGH"[..]),
            "the result the sizes the crate refuses rest on"
        ),
        _ => println!("no exact release in RUST_DAOS_EXPECT_DAOS: only recorded"),
    }
    a.close().unwrap();
    c.close(T).unwrap();
}

fn posix_container_mount_and_objects() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().layout(Layout::Posix));
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    dfs.write("/dir/f", b"dfs").unwrap();
    let names: Vec<String> = dfs
        .read_dir("/")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(names, ["/dir"]);
    let h = dfs.container_handle().unwrap();
    assert_eq!(h.as_raw(), c.as_raw());
    let kv = h
        .kv(
            oid(&h, ObjectType::KvHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    kv.put(None, "k", b"v").unwrap();
    assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"v"[..]));
    let names: Vec<String> = dfs
        .read_dir("/")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(names, ["/dir"], "DFS listing unaffected");
    drop(kv);
    c.close(T).unwrap();
    assert!(dfs.is_closed());
}

/// Before a call empties an existing file or returns `EEXIST`, it sends a
/// conditional update of the entry to learn whether there is free space.
/// Nothing of that update is stored.
fn the_look_for_space_leaves_an_entry_alone() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().layout(Layout::Posix));
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    for path in ["/f", "/dir/f"] {
        dfs.write(path, b"old").unwrap();
        let parent = path.strip_suffix("/f").unwrap();
        let parent = if parent.is_empty() { "/" } else { parent };
        let id = dfs.layout(parent).unwrap().object_id;
        let dir = c.object(id, OpenMode::ReadOnly).unwrap();
        let akeys = || -> Vec<Vec<u8>> { dir.akeys(b"f").unwrap().map(Result::unwrap).collect() };
        let entry = akeys();
        assert!(!entry.is_empty());
        let mut new = daos::OpenOptions::new();
        new.write(true).create_new(true);
        assert_eq!(
            dfs.open_with(path, &new).unwrap_err().raw_os_error(),
            Some(libc::EEXIST)
        );
        assert_eq!(
            dfs.create_dir(path).unwrap_err().raw_os_error(),
            Some(libc::EEXIST)
        );
        assert_eq!(dfs.read(path).unwrap(), b"old");
        dfs.write(path, b"new").unwrap();
        assert_eq!(dfs.read(path).unwrap(), b"new");
        let mut empty = daos::OpenOptions::new();
        empty.write(true).truncate(true);
        drop(dfs.open_with(path, &empty).unwrap());
        assert_eq!(dfs.read(path).unwrap(), b"");
        assert_eq!(akeys(), entry, "{path}");
    }
    drop(dfs);
    c.close(T).unwrap();
}

fn shared_connection_handles() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().layout(Layout::Posix));
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    let again = daos::Dfs::connect(pool.name(), &tc.label).unwrap();
    assert_eq!(again.container_handle().unwrap().as_raw(), c.as_raw());
    assert_eq!(
        c.query().unwrap().open_handles,
        1,
        "one handle for Dfs and Container"
    );
    let ro = daos::Container::open_with(
        &daos::cont::ContainerOptions::new(pool.name(), &tc.label).access(Access::ReadOnly),
    )
    .unwrap();
    assert_eq!(
        c.query().unwrap().open_handles,
        2,
        "read-only is its own handle"
    );
    ro.close(T).unwrap();
    dfs.close(T).unwrap();
    drop(again);
    c.close(T).unwrap();
}

fn objects() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::UNKNOWN),
            OpenMode::ReadWrite,
        )
        .unwrap();
    println!(
        "UNKNOWN resolved to {:?} ({:?})",
        o.id().class(),
        o.id().class().name()
    );
    // Single values of several sizes.
    assert_eq!(o.get_single_vec(None, b"d", b"absent").unwrap(), None);
    for (akey, len) in [
        (&b"one"[..], 1usize),
        (b"mib", 1 << 20),
        (b"16mib", 16 << 20),
    ] {
        let v = pattern(len, len as u8);
        o.put_single(None, b"d", akey, &v).unwrap();
        assert_eq!(o.single_size(None, b"d", akey).unwrap(), Some(len as u64));
        assert!(o.get_single_vec(None, b"d", akey).unwrap().unwrap() == v);
    }
    let mut small = [0u8; 4];
    match o.get_single(None, b"d", b"mib", &mut small) {
        Err(Error::BufferTooSmall { needed, .. }) => {
            println!("too small: needed {needed}");
            assert!(needed == 1 << 20 || needed == 0);
        }
        other => panic!("{other:?}"),
    }
    // Records with several extents and several akeys in one call.
    let data = pattern(4 * 300, 3);
    let recxs = [
        Recx::new(0, 100),
        Recx::new(1000, 100),
        Recx::new(5000, 100),
    ];
    o.update(b"r")
        .single(b"meta", b"m")
        .records(b"rec", 4, &recxs, &data)
        .execute()
        .unwrap();
    let mut back = vec![0u8; data.len()];
    let mut meta = [0u8; 8];
    let out = o
        .fetch(b"r")
        .single(b"meta", &mut meta)
        .records(b"rec", 4, &recxs, &mut back)
        .execute()
        .unwrap();
    assert_eq!(out.sizes(), &[1, 4]);
    assert!(back == data);
    let mut hole = vec![0xAAu8; 40];
    o.read_records(None, b"r", b"rec", 4, 200, &mut hole)
        .unwrap();
    println!("hole bytes after fetch: {:?}", &hole[..8]);
    // Conditions.
    let object_error = |e: Error, class: daos::ErrorClass| {
        assert_eq!(e.class(), class, "{e}");
        assert_eq!(e.scope(), daos::ErrorScope::Object, "{e}");
        e
    };
    let e = o
        .update(b"r")
        .single(b"meta", b"x")
        .cond(Cond::DKEY_INSERT)
        .execute()
        .unwrap_err();
    assert!(object_error(e, daos::ErrorClass::AlreadyExists).is_already_exists());
    let e = o
        .update(b"new")
        .single(b"meta", b"x")
        .cond(Cond::DKEY_UPDATE)
        .execute()
        .unwrap_err();
    assert!(object_error(e, daos::ErrorClass::NotFound).is_not_found());
    let mut x = [0u8; 2];
    let e = o
        .fetch(b"none")
        .single(b"a", &mut x)
        .cond(Cond::DKEY_FETCH)
        .execute()
        .unwrap_err();
    assert!(object_error(e, daos::ErrorClass::NotFound).is_not_found());
    // Punch.
    o.punch_akeys(None, b"r", &[b"meta"]).unwrap();
    assert_eq!(o.single_size(None, b"r", b"meta").unwrap(), None);
    o.punch_dkeys(None, &[b"d"]).unwrap();
    let left: Vec<Vec<u8>> = o.dkeys().unwrap().map(Result::unwrap).collect();
    assert_eq!(left, vec![b"r".to_vec()]);
    o.punch(None).unwrap();
    assert_eq!(o.dkeys().unwrap().count(), 0);
}

/// The conditions of an update, on objects whose servers keep the values
/// under akeys and on objects of the types that have one value for a dkey.
fn update_conditions() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    for ty in [
        ObjectType::MultiHashed,
        ObjectType::KvHashed,
        ObjectType::ArrayByte,
    ] {
        for in_tx in [false, true] {
            println!("{ty:?}, in a transaction: {in_tx}");
            let id = oid(&c, ty, ObjectClass::UNKNOWN);
            let o = c.object(id, OpenMode::ReadWrite).unwrap();
            check_conditions(&c, &o, in_tx, ty == ObjectType::MultiHashed);
        }
    }
    c.close(T).unwrap();
}

/// The same on an erasure-code object.
fn multi_engine_update_conditions_on_erasure_code() {
    let (_e, pool) = setup();
    require_engines(&pool, 3, "EC_2P1G1");
    let tc = TestCont::create(
        &pool,
        "",
        ContainerCreate::new()
            .redundancy_factor(1)
            .redundancy_level(RedundancyLevel::Rank),
    );
    let c = tc.open();
    for in_tx in [false, true] {
        let id = oid(&c, ObjectType::MultiHashed, ObjectClass::EC_2P1G1);
        let o = c.object(id, OpenMode::ReadWrite).unwrap();
        check_conditions(&c, &o, in_tx, true);
        // The records of `a` are on one data shard. The insert names records on
        // the other one first, of `a` and of an akey that does not exist.
        let cell = 1 << 20;
        let (first, second) = ([Recx::new(0, 3)], [Recx::new(cell, 3)]);
        let array = oid(&c, ObjectType::ArrayByte, ObjectClass::EC_2P1G1);
        let array = c.object(array, OpenMode::ReadWrite).unwrap();
        let int = u64_key(1);
        type Item<'a> = (&'a [u8], &'a [Recx]);
        let one: &[Item<'_>] = &[(b"a", &first)];
        let two: &[Item<'_>] = &[(b"b", &first), (b"a", &second)];
        for (o, d, items) in [(&o, &b"d"[..], one), (&o, b"d", two), (&array, &int, one)] {
            for cond in [Cond::DKEY_INSERT, Cond::AKEY_INSERT] {
                let what = format!("{cond:?} of {} akeys, in a tx: {in_tx}", items.len());
                o.punch(None).unwrap();
                o.write_records(None, d, b"a", 1, cell, b"old").unwrap();
                let tx = in_tx.then(|| c.tx(TxMode::ReadWrite).unwrap());
                let mut u = o.update(d).cond(cond);
                for (akey, recxs) in items {
                    u = u.records(akey, 1, recxs, b"new");
                }
                if let Some(tx) = &tx {
                    u = u.tx(tx);
                }
                let r = u.execute();
                assert!(
                    matches!(&r, Err(e) if e.is_already_exists()),
                    "{what}: {r:?}"
                );
                if let Some(mut tx) = tx {
                    tx.commit().unwrap();
                    tx.close().unwrap();
                }
                let mut b = *b"---";
                o.read_records(None, d, b"a", 1, cell, &mut b).unwrap();
                assert_eq!(&b, b"old", "{what}");
            }
        }
        for ty in [ObjectType::MultiHashed, ObjectType::ArrayByte] {
            check_other_kind(&c, ty, oid(&c, ty, ObjectClass::EC_2P1G1));
        }
        check_array_create(&c, ObjectClass::EC_2P1G1);
    }
    c.close(T).unwrap();
}

/// Servers of DAOS 2.6.0 to 2.8.1 take a key for absent that one transaction
/// removed and wrote again (DAOS-20232).
fn conditions_on_replaced_keys() {
    const N: usize = 20;
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let object = |ty| {
        c.object(oid(&c, ty, ObjectClass::UNKNOWN), OpenMode::ReadWrite)
            .unwrap()
    };
    let kv = c
        .kv(
            oid(&c, ObjectType::KvHashed, ObjectClass::UNKNOWN),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let (many, one) = (
        object(ObjectType::MultiHashed),
        object(ObjectType::KvHashed),
    );
    for i in 0..N {
        let key = format!("k{i}");
        let k = key.as_bytes();
        // `many` has the key as a dkey and as an akey.
        let put = |tx: Option<&daos::Tx<'_>>, v: &[u8]| {
            kv.put(tx, &key, v)?;
            one.put_single(tx, k, KV_AKEY, v)?;
            many.put_single(tx, k, b"a", v)?;
            many.put_single(tx, b"d", k, v)
        };
        put(None, b"old").unwrap();
        c.transaction(TxMode::ReadWrite, |tx| {
            kv.remove(Some(tx), &key)?;
            one.punch_dkeys(Some(tx), &[k])?;
            many.punch_dkeys(Some(tx), &[k])?;
            many.punch_akeys(Some(tx), b"d", &[k])?;
            put(Some(tx), b"new")
        })
        .unwrap();
        for in_tx in [false, true] {
            let tx = in_tx.then(|| c.tx(TxMode::ReadWrite).unwrap());
            let tx = tx.as_ref();
            assert!(!kv.put_if_absent(tx, &key, b"lost").unwrap());
            for (o, dkey, akey, cond) in [
                (&one, k, KV_AKEY, Cond::DKEY_INSERT),
                (&one, k, KV_AKEY, Cond::AKEY_INSERT),
                (&many, k, b"a", Cond::DKEY_INSERT),
                (&many, b"d", k, Cond::AKEY_INSERT),
            ] {
                let mut u = o.update(dkey).single(akey, b"lost").cond(cond);
                if let Some(tx) = tx {
                    u = u.tx(tx);
                }
                let r = u.execute();
                assert!(
                    matches!(&r, Err(e) if e.is_already_exists()),
                    "{key} {cond:?}: {r:?}"
                );
            }
        }
        let new = Some(b"new".to_vec());
        assert_eq!(kv.get(None, &key).unwrap(), new);
        assert_eq!(one.get_single_vec(None, k, KV_AKEY).unwrap(), new);
        assert_eq!(many.get_single_vec(None, k, b"a").unwrap(), new);
        assert_eq!(many.get_single_vec(None, b"d", k).unwrap(), new);
        // They are found for a punch as well.
        one.punch_dkey_with(None, Cond::PUNCH, k).unwrap();
        many.punch_dkey_with(None, Cond::PUNCH, k).unwrap();
        many.punch_akeys_with(None, Cond::PUNCH, b"d", &[k])
            .unwrap();
        for (o, dkey, akey) in [(&one, k, KV_AKEY), (&many, k, b"a"), (&many, b"d", k)] {
            assert_eq!(o.get_single_vec(None, dkey, akey).unwrap(), None);
        }
    }
    c.close(T).unwrap();
}

/// A condition on the dkey alone, in a transaction, on objects with one value
/// for a dkey: a request of libdaos that names no akey ends the engine there
/// (DAOS-20014).
fn dkey_conditions_in_a_transaction() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let kv = c
        .kv(
            oid(&c, ObjectType::KvHashed, ObjectClass::UNKNOWN),
            OpenMode::ReadWrite,
        )
        .unwrap();
    kv.put(None, "there", b"old").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    assert!(!kv.put_if_absent(Some(&tx), "there", b"new").unwrap());
    assert!(kv.put_if_absent(Some(&tx), "new", b"new").unwrap());
    // The transaction does not find what it wrote itself.
    assert!(kv.put_if_absent(Some(&tx), "new", b"newer").unwrap());
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(kv.get(None, "there").unwrap().unwrap(), b"old");
    assert_eq!(kv.get(None, "new").unwrap().unwrap(), b"newer");

    for ty in [
        ObjectType::KvHashed,
        ObjectType::KvUint64,
        ObjectType::ArrayByte,
        ObjectType::MultiHashed,
    ] {
        let o = c
            .object(oid(&c, ty, ObjectClass::UNKNOWN), OpenMode::ReadWrite)
            .unwrap();
        for in_tx in [false, true] {
            check_conditional_punches(&c, &o, in_tx);
        }
    }
    c.close(T).unwrap();
}

/// A key exists whatever kind of value it holds.
fn a_key_with_the_other_kind_of_value_exists() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    for ty in [
        ObjectType::MultiHashed,
        ObjectType::KvHashed,
        ObjectType::ArrayByte,
    ] {
        println!("{ty:?}");
        let new = || oid(&c, ty, ObjectClass::UNKNOWN);
        check_other_kind(&c, ty, new());
        check_reads_of_the_other_kind(&c, ty, new());
    }
    c.close(T).unwrap();
}

fn handles_after_a_forced_destroy() {
    let (_e, pool) = setup();
    let posix = ContainerCreate::new().layout(Layout::Posix);
    let tc = TestCont::create(&pool, "", posix.chunk_size(4 << 20));
    let c = tc.open();
    let id = oid(&c, ObjectType::MultiHashed, ObjectClass::UNKNOWN);
    check_after_a_forced_destroy(c, id, || tc.destroy().unwrap());
}

fn evicted_handles_do_not_count() {
    let (_e, pool) = setup();
    // Skips the case without the tool, before there is a container.
    daos_tool(&["version"]);
    let mut tc = TestCont::create(&pool, "", ContainerCreate::new());
    check_an_evicted_handle(&pool, &tc.label, tc.uuid, || {
        let uuid = tc.uuid.to_string();
        let args = ["container", "evict", "--all", pool.name(), &uuid];
        let out = start_daos_tool(&args).expect("starting the daos tool");
        assert!(out.status.success(), "{out:?}");
    });
    tc.gone();
}

fn updates_that_the_servers_refuse() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let id = oid(&c, ObjectType::MultiHashed, ObjectClass::UNKNOWN);
    check_refused_updates(&c, &c.object(id, OpenMode::ReadWrite).unwrap());
    let array = || oid(&c, ObjectType::Array, ObjectClass::UNKNOWN);
    check_a_punch_of_cells(&c, array());
    check_another_cell_size(&c, array());
    check_the_last_cells(&c, array);
    c.close(T).unwrap();
}

/// `array_create` leaves an array alone, also one whose sizes a transaction
/// removed and wrote again, and one of several threads creates a new one.
fn an_array_is_created_once() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    check_array_create(&c, ObjectClass::UNKNOWN);
    c.close(T).unwrap();
}

fn check_array_create(c: &Container, class: ObjectClass) {
    // libdaos keeps the sizes under this dkey and akey.
    let (d, akey) = (u64_key(0), b"0");
    for i in 0..20u64 {
        let id = oid(c, ObjectType::Array, class);
        let a = c.array_create(id, 4, 1024).unwrap();
        a.write_at(None, 0, b"data").unwrap();
        let o = c.object(id, OpenMode::ReadWrite).unwrap();
        let sizes = o.get_single_vec(None, &d, akey).unwrap().unwrap();
        c.transaction(TxMode::ReadWrite, |tx| {
            o.punch_dkeys(Some(tx), &[&d])?;
            o.put_single(Some(tx), &d, akey, &sizes)
        })
        .unwrap();
        let r = c.array_create(id, 1, 64).map(drop);
        assert!(matches!(&r, Err(e) if e.is_already_exists()), "{i}: {r:?}");
        let a = c.array_open(id, OpenMode::ReadOnly).unwrap();
        assert_eq!((a.cell_size(), a.chunk_size()), (4, 1024), "{i}");
        let mut b = [0u8; 4];
        a.read_at(None, 0, &mut b).unwrap();
        assert_eq!(&b, b"data", "{i}");
        // A new one.
        let id = oid(c, ObjectType::Array, class);
        let start = Barrier::new(4);
        let made: Vec<u64> = std::thread::scope(|s| {
            let threads: Vec<_> = (1..=4u64)
                .map(|cell| {
                    let (c, start) = (&c, &start);
                    s.spawn(move || {
                        start.wait();
                        match c.array_create(id, cell, 16) {
                            Ok(a) => Some(a.cell_size()),
                            Err(e) if e.is_already_exists() => None,
                            Err(e) => panic!("{e}"),
                        }
                    })
                })
                .collect();
            threads
                .into_iter()
                .filter_map(|t| t.join().unwrap())
                .collect()
        });
        let a = c.array_open(id, OpenMode::ReadOnly).unwrap();
        assert_eq!(made, [a.cell_size()], "{i}");
    }
}

/// Objects of the key-value and array types have one value for a dkey.
fn one_value_for_a_dkey() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    for ty in [
        ObjectType::KvHashed,
        ObjectType::KvUint64,
        ObjectType::KvLexical,
        ObjectType::ArrayByte,
    ] {
        println!("{ty:?}");
        let id = oid(&c, ty, ObjectClass::UNKNOWN);
        check_one_value(&c.object(id, OpenMode::ReadWrite).unwrap());
        let id = oid(&c, ty, ObjectClass::UNKNOWN);
        let o = c.object(id, OpenMode::ReadWrite).unwrap();
        check_akey_listing_in_a_transaction(&c, &o, true);
    }
    let id = oid(&c, ObjectType::MultiHashed, ObjectClass::UNKNOWN);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    check_akey_listing_in_a_transaction(&c, &o, false);
    c.close(T).unwrap();
}

/// Of several threads that insert a key one stores it, and none loses what it put
/// under another key.
fn concurrent_inserts() {
    const KEYS: usize = 40;
    const THREADS: u8 = 6;
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let id = oid(&c, ObjectType::KvHashed, ObjectClass::UNKNOWN);
    let many = oid(&c, ObjectType::MultiHashed, ObjectClass::UNKNOWN);
    let start = Barrier::new(THREADS.into());
    let won: Vec<(usize, Option<u8>)> = thread::scope(|s| {
        let threads: Vec<_> = (0..THREADS)
            .map(|t| {
                let (c, start) = (&c, &start);
                s.spawn(move || {
                    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
                    let o = c.object(many, OpenMode::ReadWrite).unwrap();
                    let mine = [t];
                    let mut won = Vec::new();
                    for i in 0..KEYS {
                        start.wait();
                        kv.put(None, &format!("own-{t}-{i}"), &[t]).unwrap();
                        let key = format!("k{i}");
                        if kv.put_if_absent(None, &key, &[t]).unwrap() {
                            won.push((i, Some(t)));
                        }
                        let u = o.update(b"d").single(key.as_bytes(), &mine);
                        match u.cond(Cond::AKEY_INSERT).execute() {
                            Ok(()) => won.push((KEYS + i, Some(t))),
                            Err(e) => assert!(e.is_already_exists(), "{key}: {e}"),
                        }
                    }
                    won
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    let o = c.object(many, OpenMode::ReadWrite).unwrap();
    for i in 0..KEYS {
        let key = format!("k{i}");
        for (n, stored) in [
            (i, kv.get(None, &key).unwrap()),
            (
                KEYS + i,
                o.get_single_vec(None, b"d", key.as_bytes()).unwrap(),
            ),
        ] {
            let by: Vec<_> = won.iter().filter(|w| w.0 == n).map(|w| w.1).collect();
            assert_eq!(by, [stored.map(|v| v[0])], "{key}");
        }
    }
    assert_eq!(
        kv.keys().unwrap().count(),
        KEYS * (usize::from(THREADS) + 1)
    );
    drop((kv, o));
    c.close(T).unwrap();
}

/// Correctness of key enumeration on a populated object. Inserts run on
/// several threads sharing one `Object`, which also covers concurrent updates
/// on one handle. `RUST_DAOS_ENUM_KEYS` raises the key count (default 2,000;
/// the long variant used on the VM is 20,000). Each listing pass is timed.
fn enumeration() {
    const THREADS: usize = 8;
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let n: usize = std::env::var("RUST_DAOS_ENUM_KEYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2_000);
    // Formatted outside the timed region; zero padded, so already sorted.
    let want: Vec<Vec<u8>> = (0..n).map(|i| format!("k{i:07}").into_bytes()).collect();
    for class in [ObjectClass::S1, ObjectClass::SX] {
        let o = c
            .object(oid(&c, ObjectType::MultiHashed, class), OpenMode::ReadWrite)
            .unwrap();
        let t0 = Instant::now();
        thread::scope(|s| {
            for part in want.chunks(n.div_ceil(THREADS).max(1)) {
                let o = &o;
                s.spawn(move || {
                    for k in part {
                        o.put_single(None, k, b"a", b"v").unwrap();
                    }
                });
            }
        });
        println!(
            "{class:?}: {n} puts on {THREADS} threads in {:.2}s",
            t0.elapsed().as_secs_f64()
        );
        let t0 = Instant::now();
        let mut keys: Vec<Vec<u8>> = o
            .dkeys()
            .unwrap()
            .batch_size(97, 2048)
            .map(Result::unwrap)
            .collect();
        println!(
            "{class:?}: listing at 97 keys per call in {:.3}s",
            t0.elapsed().as_secs_f64()
        );
        keys.sort();
        assert!(keys == want, "set of keys for {class:?}");
        // A key longer than the batch buffer.
        let long = vec![b'L'; 10_000];
        o.put_single(None, &long, b"a", b"v").unwrap();
        let t0 = Instant::now();
        let found = o
            .dkeys()
            .unwrap()
            .batch_size(8, 256)
            .filter(|k| k.as_ref().unwrap().len() == 10_000)
            .count();
        println!(
            "{class:?}: listing at 8 keys and 256 bytes per call in {:.3}s",
            t0.elapsed().as_secs_f64()
        );
        assert_eq!(found, 1);
        o.put_single(None, b"akeys", b"a1", b"1").unwrap();
        o.put_single(None, b"akeys", b"a2", b"2").unwrap();
        let mut ak: Vec<Vec<u8>> = o.akeys(b"akeys").unwrap().map(Result::unwrap).collect();
        ak.sort();
        assert_eq!(ak, [b"a1".to_vec(), b"a2".to_vec()]);
        o.punch(None).unwrap();
    }
}

fn integer_keys_and_types() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = c
        .object(
            oid(&c, ObjectType::MultiUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let mut storage = [0u8; 32];
    for k in [5u64, 1, 9, 3] {
        storage[1..9].copy_from_slice(&u64_key(k));
        storage[13..21].copy_from_slice(&u64_key(k + 100));
        o.put_single(None, &storage[1..9], &storage[13..21], b"v")
            .unwrap();
        o.write_records(None, &storage[1..9], &u64_key(7), 1, k * 10, b"r")
            .unwrap();
    }
    let mut ks: Vec<u64> = o
        .dkeys()
        .unwrap()
        .map(|k| key_u64(&k.unwrap()).unwrap())
        .collect();
    ks.sort();
    assert_eq!(ks, [1, 3, 5, 9]);
    assert_eq!(o.max_dkey_u64(None).unwrap(), Some(9));
    let r = o
        .query_key(None, KeyQuery::dkey(Extreme::Min).akey(KeyLevel::Find))
        .unwrap()
        .unwrap();
    println!("min dkey/akey: {r:?}");
    assert_eq!(r.dkey, 1);
    let rx = o.max_recx(None, 9, 7).unwrap().unwrap();
    println!("max recx of 9/7: {rx:?}");
    assert_eq!(rx.index + rx.count - 1, 90);
    // Every object type: open, write, read.
    for t in [
        ObjectType::MultiHashed,
        ObjectType::DkeyUint64,
        ObjectType::AkeyUint64,
        ObjectType::MultiUint64,
        ObjectType::DkeyLexical,
        ObjectType::AkeyLexical,
        ObjectType::MultiLexical,
        ObjectType::KvHashed,
        ObjectType::KvUint64,
        ObjectType::KvLexical,
    ] {
        let o = c
            .object(oid(&c, t, ObjectClass::S1), OpenMode::ReadWrite)
            .unwrap();
        let d = if t.dkey_is_u64() {
            u64_key(3).to_vec()
        } else {
            b"dk".to_vec()
        };
        let a = if t.akey_is_u64() {
            u64_key(4).to_vec()
        } else {
            b"ak".to_vec()
        };
        o.put_single(None, &d, &a, b"val").unwrap();
        assert_eq!(
            o.get_single_vec(None, &d, &a).unwrap().as_deref(),
            Some(&b"val"[..]),
            "{t:?}"
        );
        assert_eq!(o.dkeys().unwrap().count(), 1, "{t:?}");
    }
}

/// The tree used to show that a given akey narrows the search for a dkey
/// only together with the extent: dkey 5 and 9 hold only akey 3, dkey 7
/// holds akey 4 with records 2..4.
fn akey_tree(c: &Container) -> daos::obj::Object {
    let o = c
        .object(
            oid(c, ObjectType::MultiUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    for d in [5u64, 9] {
        o.put_single(None, &u64_key(d), &u64_key(3), b"v").unwrap();
    }
    o.write_records(None, &u64_key(7), &u64_key(4), 1, 2, b"ab")
        .unwrap();
    o
}

/// What a key query answers when nothing is found, on objects of class
/// `S1`, which are always asked shard by shard.
fn key_queries_that_find_nothing() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let object = |class: ObjectClass| {
        c.object(oid(&c, ObjectType::MultiUint64, class), OpenMode::ReadWrite)
            .unwrap()
    };
    let empty = object(ObjectClass::S1);
    let r = empty.max_dkey_u64(None);
    println!("no dkey, largest: {r:?}");
    assert_eq!(r.unwrap(), None);
    let r = empty.query_key(None, KeyQuery::dkey(Extreme::Min));
    println!("no dkey, smallest: {r:?}");
    assert_eq!(r.unwrap(), None);

    let zero = object(ObjectClass::S1);
    zero.write_records(None, &u64_key(0), &u64_key(3), 1, 4, b"ab")
        .unwrap();
    let r = zero.max_dkey_u64(None);
    println!("only dkey 0, largest: {r:?}");
    assert_eq!(r.unwrap(), Some(0));
    let r = zero.max_recx(None, 0, 3);
    println!("only dkey 0, extent: {r:?}");
    assert_eq!(r.unwrap(), Some(Recx::new(4, 2)));
    let r = zero.max_recx(None, 0, 4);
    println!("an akey that is not there: {r:?}");
    assert_eq!(r.unwrap(), None);
    let r = zero.max_recx(None, 1, 3);
    println!("a dkey that is not there: {r:?}");
    assert_eq!(r.unwrap(), None);
    // The first call of a transaction: answered, and the epoch is chosen.
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    let r = zero.max_dkey_u64(Some(&tx));
    let epoch = tx.epoch();
    println!("only dkey 0, in a new transaction: {r:?}, epoch {epoch:?}");
    assert_eq!(r.unwrap(), Some(0));
    assert!(epoch.is_ok());
    tx.close().unwrap();

    let tree = akey_tree(&c);
    for (which, dkey) in [(Extreme::Max, 9), (Extreme::Min, 5)] {
        let q = KeyQuery::dkey(which).akey(KeyLevel::Given(4));
        let r = tree.query_key(None, q).unwrap().unwrap();
        println!("{which:?}, akey 4 given, no extent: {r:?}");
        assert_eq!((r.dkey, r.akey, r.recx), (dkey, Some(4), None));
        let r = tree.query_key(None, q.recx(true)).unwrap().unwrap();
        println!("{which:?}, akey 4 given, extent: {r:?}");
        assert_eq!((r.dkey, r.recx), (7, Some(Recx::new(2, 2))));
    }
    let q = KeyQuery::dkey(Extreme::Max).akey(KeyLevel::Find).recx(true);
    assert!(matches!(
        tree.query_key(None, q),
        Err(Error::Unsupported { .. })
    ));

    // An object spread over its pool cannot be asked for its dkey.
    let wide = object(ObjectClass::SX);
    let g = wide.id().geometry().expect("the geometry of an SX object");
    let r = wide.max_dkey_u64(None);
    println!(
        "SX: {} groups of {} shards, largest dkey: {r:?}",
        g.groups, g.shards_per_group
    );
    if g.groups > 1 && g.groups * g.shards_per_group > 2 {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    } else {
        assert_eq!(r.unwrap(), None);
    }
}

/// A short binary akey.
const BYTE_AKEY: [u8; 3] = [0x00, 0x01, b'a'];

/// Dkey 5 holds records 10..14 under [`BYTE_AKEY`], dkey 7 records 3..5
/// and 40..46, dkey 9 only another akey.
fn extent_tree(c: &Container, class: ObjectClass) -> daos::obj::Object {
    let o = c
        .object(oid(c, ObjectType::DkeyUint64, class), OpenMode::ReadWrite)
        .unwrap();
    o.write_records(None, &u64_key(5), &BYTE_AKEY, 1, 10, b"abcd")
        .unwrap();
    o.write_records(None, &u64_key(7), &BYTE_AKEY, 1, 3, b"ab")
        .unwrap();
    o.write_records(None, &u64_key(7), &BYTE_AKEY, 1, 40, b"abcdef")
        .unwrap();
    o.put_single(None, &u64_key(9), b"other", b"v").unwrap();
    o
}

/// The record extent of a byte akey, on objects of class `S1`.
fn record_extent_of_a_byte_akey() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = extent_tree(&c, ObjectClass::S1);
    let find = KeyLevel::Find;
    for (which, dkey, want) in [
        (Extreme::Max, find, (7, Recx::new(40, 6))),
        (Extreme::Min, find, (5, Recx::new(10, 4))),
        (Extreme::Max, KeyLevel::Given(7), (7, Recx::new(40, 6))),
        (Extreme::Min, KeyLevel::Given(7), (7, Recx::new(3, 2))),
    ] {
        let r = o.query_recx(None, which, dkey, &BYTE_AKEY);
        println!("{which:?} {dkey:?}: {r:?}");
        assert_eq!(r.unwrap(), Some(want));
    }
    for (what, dkey, akey) in [
        (
            "an akey with a single value",
            KeyLevel::Given(9),
            &b"other"[..],
        ),
        ("an akey no dkey holds", find, &b"none"[..]),
        (
            "a dkey without the akey",
            KeyLevel::Given(9),
            &BYTE_AKEY[..],
        ),
        (
            "a dkey that is not there",
            KeyLevel::Given(6),
            &BYTE_AKEY[..],
        ),
    ] {
        let r = o.query_recx(None, Extreme::Max, dkey, akey);
        println!("{what}: {r:?}");
        assert_eq!(r.unwrap(), None, "{what}");
    }
    let empty = c
        .object(
            oid(&c, ObjectType::DkeyUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let zero = c
        .object(
            oid(&c, ObjectType::DkeyUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    zero.write_records(None, &u64_key(0), &BYTE_AKEY, 1, 4, b"ab")
        .unwrap();
    for which in [Extreme::Max, Extreme::Min] {
        let r = empty.query_recx(None, which, find, &BYTE_AKEY);
        println!("no dkey, {which:?}: {r:?}");
        assert_eq!(r.unwrap(), None);
        let r = zero.query_recx(None, which, find, &BYTE_AKEY);
        println!("only dkey 0, {which:?}: {r:?}");
        assert_eq!(r.unwrap(), Some((0, Recx::new(4, 2))));
    }
    // A write in an open transaction is seen after the commit only.
    let t = c
        .object(
            oid(&c, ObjectType::DkeyUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let largest = |tx: Option<&daos::tx::Tx<'_>>| {
        t.query_recx(tx, Extreme::Max, KeyLevel::Given(5), &BYTE_AKEY)
            .unwrap()
            .map(|(_, r)| r)
    };
    t.write_records(None, &u64_key(5), &BYTE_AKEY, 1, 0, b"abcd")
        .unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    t.write_records(Some(&tx), &u64_key(5), &BYTE_AKEY, 1, 10, b"abcd")
        .unwrap();
    let (inside, outside) = (largest(Some(&tx)), largest(None));
    println!("before the commit: in the transaction {inside:?}, outside {outside:?}");
    assert_eq!(inside, Some(Recx::new(0, 4)));
    assert_eq!(outside, Some(Recx::new(0, 4)));
    tx.commit().unwrap();
    tx.close().unwrap();
    let after = largest(None);
    println!("after the commit: {after:?}");
    assert_eq!(after, Some(Recx::new(10, 4)));
}

/// The dkey of a replicated object with one group. Such an object is asked
/// at one shard, also when the library sends the query as a collective
/// request.
fn multi_engine_largest_dkey_of_one_replicated_group() {
    let (_e, pool) = setup();
    require_engines(&pool, 3, "RP_3G1");
    let tc = rank_level_container(&pool);
    let c = tc.open();
    let object = |class: ObjectClass, dkeys: &[u64]| {
        let o = c
            .object(oid(&c, ObjectType::DkeyUint64, class), OpenMode::ReadWrite)
            .unwrap();
        for d in dkeys {
            o.write_records(None, &u64_key(*d), &BYTE_AKEY, 1, 4, b"ab")
                .unwrap();
        }
        o
    };
    for class in [ObjectClass::RP_3G1, ObjectClass::RP_2G1] {
        for (dkeys, want) in [(&[][..], None), (&[0][..], Some(0)), (&[5][..], Some(5))] {
            let o = object(class, dkeys);
            let max = o.max_dkey_u64(None);
            let min = o
                .query_key(None, KeyQuery::dkey(Extreme::Min))
                .map(|r| r.map(|r| r.dkey));
            let extent = o.query_recx(None, Extreme::Max, KeyLevel::Find, &BYTE_AKEY);
            println!(
                "{class:?} dkeys {dkeys:?}: largest {max:?}, smallest {min:?}, extent {extent:?}"
            );
            assert_eq!(max.unwrap(), want);
            assert_eq!(min.unwrap(), want);
            assert_eq!(extent.unwrap(), want.map(|d| (d, Recx::new(4, 2))));
        }
    }
    // In a transaction, three replicas: only a snapshot transaction.
    let o = object(ObjectClass::RP_3G1, &[5]);
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    let r = o.max_dkey_u64(Some(&tx));
    println!("RP_3G1, new transaction: {r:?}");
    assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    let mut buf = [0u8; 2];
    o.read_records(Some(&tx), &u64_key(5), &BYTE_AKEY, 1, 4, &mut buf)
        .unwrap();
    let r = o.max_dkey_u64(Some(&tx));
    println!("RP_3G1, the same transaction after a fetch: {r:?}");
    assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    tx.close().unwrap();
    let snapshot = c.create_snapshot().unwrap();
    o.write_records(None, &u64_key(9), &BYTE_AKEY, 1, 4, b"ab")
        .unwrap();
    let tx = c.snapshot_tx(snapshot.epoch).unwrap();
    let (through, plain) = (o.max_dkey_u64(Some(&tx)), o.max_dkey_u64(None));
    println!("RP_3G1: through the snapshot {through:?}, without a transaction {plain:?}");
    assert_eq!(through.unwrap(), Some(5));
    assert_eq!(plain.unwrap(), Some(9));
    tx.close().unwrap();
    // Two replicas are always asked shard by shard: any transaction.
    let o = object(ObjectClass::RP_2G1, &[5]);
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    let r = o.max_dkey_u64(Some(&tx));
    let epoch = tx.epoch();
    println!("RP_2G1, new transaction: {r:?}, epoch {epoch:?}");
    assert_eq!(r.unwrap(), Some(5));
    assert!(epoch.is_ok());
    tx.close().unwrap();
}

/// The largest extent of two given keys on an erasure-code object: its end
/// is exact, also where a shard reports a whole stripe.
fn multi_engine_record_extent_on_erasure_code() {
    const CELL: u64 = 1 << 16;
    let (_e, pool) = setup();
    require_engines(&pool, 3, "EC_2P1G1");
    let tc = TestCont::create(
        &pool,
        "",
        ContainerCreate::new()
            .redundancy_factor(1)
            .redundancy_level(RedundancyLevel::Rank)
            .ec_cell_size(CELL),
    );
    let c = tc.open();
    let class = ObjectClass::EC_2P1G1;
    let o = c
        .object(oid(&c, ObjectType::DkeyUint64, class), OpenMode::ReadWrite)
        .unwrap();
    let m = c
        .object(oid(&c, ObjectType::MultiUint64, class), OpenMode::ReadWrite)
        .unwrap();
    // Dkey 6: an extent in the first data cell and one in the second.
    // Dkey 3: one extent in the first cell.
    for (dkey, index) in [(6u64, 10u64), (6, CELL + 20), (3, 30)] {
        o.write_records(None, &u64_key(dkey), &BYTE_AKEY, 1, index, b"abcd")
            .unwrap();
        m.write_records(None, &u64_key(dkey), &u64_key(3), 1, index, b"abcd")
            .unwrap();
    }
    for (dkey, end) in [(6u64, CELL + 24), (3, 34)] {
        let r = o.query_recx(None, Extreme::Max, KeyLevel::Given(dkey), &BYTE_AKEY);
        println!("dkey {dkey}, byte akey: {r:?}");
        let (found, recx) = r.unwrap().unwrap();
        assert_eq!((found, recx.index + recx.count), (dkey, end));
        let r = m.max_recx(None, dkey, 3);
        println!("dkey {dkey}, integer akey: {r:?}");
        let recx = r.unwrap().unwrap();
        assert_eq!(recx.index + recx.count, end);
    }
    let r = o.query_recx(None, Extreme::Max, KeyLevel::Given(6), b"none");
    println!("an akey that is not there: {r:?}");
    assert_eq!(r.unwrap(), None);
    let r = o.query_recx(None, Extreme::Max, KeyLevel::Given(7), &BYTE_AKEY);
    println!("a dkey that is not there: {r:?}");
    assert_eq!(r.unwrap(), None);

    // One full stripe written in one call, then its last record punched.
    // Dkey 4 puts the parity cell on the first shard of the group, which
    // the query asks together with the first data cell only: the end then
    // comes from the parity extent as the newer punch cuts it.
    let stripe = 2 * CELL;
    o.write_records(
        None,
        &u64_key(4),
        &BYTE_AKEY,
        1,
        0,
        &pattern(stripe as usize, 3),
    )
    .unwrap();
    let rc = raw_punch_records(
        library_update_fn(),
        o.as_raw(),
        4,
        &BYTE_AKEY,
        stripe - 1,
        1,
    );
    assert_eq!(rc, 0, "punch of the last record of the stripe");
    let r = o.query_recx(None, Extreme::Max, KeyLevel::Given(4), &BYTE_AKEY);
    println!("a full stripe of {stripe} records without its last one: {r:?}");
    let (_, recx) = r.unwrap().unwrap();
    assert_eq!(recx.index + recx.count, stripe - 1);

    for r in [
        o.max_dkey_u64(None).map(|_| ()),
        o.query_recx(None, Extreme::Max, KeyLevel::Find, &BYTE_AKEY)
            .map(|_| ()),
        o.query_recx(None, Extreme::Min, KeyLevel::Given(6), &BYTE_AKEY)
            .map(|_| ()),
        m.query_key(None, KeyQuery::dkey(Extreme::Max).akey(KeyLevel::Find))
            .map(|_| ()),
    ] {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    }
}

/// `daos_obj_update` of the loaded library, for raw calls.
fn library_update_fn() -> RawUpdateFn {
    // SAFETY: the prototype of daos_obj_update.
    unsafe {
        *loaded_library()
            .get::<RawUpdateFn>(b"daos_obj_update")
            .expect("daos_obj_update")
    }
}

/// Conditional punch, and the punch of several dkeys.
fn conditional_punch() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let get =
        |tx: Option<&daos::tx::Tx<'_>>, d: &[u8], a: &[u8]| o.get_single_vec(tx, d, a).unwrap();
    let has = |d: &[u8], a: &[u8]| get(None, d, a).is_some();
    let not_found = |r: &Result<(), Error>| matches!(r, Err(e) if e.is_not_found() && e.class() == daos::ErrorClass::NotFound);
    for a in [&b"a"[..], b"b", b"present"] {
        o.put_single(None, b"d", a, b"v").unwrap();
    }
    o.put_single(None, b"gone", b"a", b"v").unwrap();
    // A key that is not there.
    let r = o.punch_dkey_with(None, Cond::PUNCH, b"never");
    println!("conditional punch of a missing dkey: {r:?}");
    assert!(not_found(&r), "{r:?}");
    let r = o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"never"]);
    println!("conditional punch of a missing akey: {r:?}");
    assert!(not_found(&r), "{r:?}");
    // Keys that are there.
    o.punch_dkey_with(None, Cond::PUNCH, b"gone").unwrap();
    assert!(!has(b"gone", b"a"));
    o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"a", b"b"])
        .unwrap();
    assert!(!has(b"d", b"a") && !has(b"d", b"b"));
    // One akey of the list is missing: the request fails as a whole.
    let r = o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"present", b"missing"]);
    let still = has(b"d", b"present");
    println!("conditional punch of [present, missing]: {r:?}; present is still there: {still}");
    assert!(not_found(&r), "{r:?}");
    assert!(still, "an akey before the missing one was punched");
    // Several dkeys in one call of the crate.
    for k in [&b"k1"[..], b"k2"] {
        o.put_single(None, k, b"a", b"v").unwrap();
    }
    o.punch_dkeys(None, &[b"k1", b"k2"]).unwrap();
    assert!(!has(b"k1", b"a") && !has(b"k2", b"a"));

    // In a transaction, on keys committed before it.
    o.put_single(None, b"d1", b"a", b"one").unwrap();
    o.put_single(None, b"k", b"a1", b"one").unwrap();
    o.put_single(None, b"k", b"keep", b"one").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"d1").unwrap();
    o.punch_akeys_with(Some(&tx), Cond::PUNCH, b"k", &[b"a1"])
        .unwrap();
    // The transaction does not read its own punch back, nor does anybody
    // else see it before the commit.
    let inside = (get(Some(&tx), b"d1", b"a"), get(Some(&tx), b"k", b"a1"));
    let outside = (get(None, b"d1", b"a"), get(None, b"k", b"a1"));
    println!("after the punch, in the transaction: {inside:?}, outside: {outside:?}");
    assert_eq!(inside, (Some(b"one".to_vec()), Some(b"one".to_vec())));
    assert_eq!(outside, (Some(b"one".to_vec()), Some(b"one".to_vec())));
    let r = o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"never");
    println!("conditional punch of a missing dkey in a transaction: {r:?}");
    assert!(not_found(&r), "{r:?}");
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(!has(b"d1", b"a") && !has(b"k", b"a1") && has(b"k", b"keep"));
    // A key first written in the same transaction is not found.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), b"d2", b"a", b"two").unwrap();
    let r = o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"d2");
    println!("conditional punch of a dkey written in the same transaction: {r:?}");
    assert!(not_found(&r), "{r:?}");
    o.put_single(Some(&tx), b"k", b"a2", b"two").unwrap();
    let r = o.punch_akeys_with(Some(&tx), Cond::PUNCH, b"k", &[b"a2"]);
    println!("conditional punch of an akey written in the same transaction: {r:?}");
    assert!(not_found(&r), "{r:?}");
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(get(None, b"d2", b"a"), Some(b"two".to_vec()));
    assert_eq!(get(None, b"k", b"a2"), Some(b"two".to_vec()));
}

/// Array calls with many ranges in one call, with and without empty
/// entries in the list.
fn multi_range_array_calls() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte, ObjectClass::S1),
            OpenMode::ReadWrite,
            1,
            1 << 16,
        )
        .unwrap();
    // 64 ranges of 5 cells, 100 cells apart.
    let full: Vec<ArrayRange> = (0..64).map(|i| ArrayRange::new(i * 100, 5)).collect();
    let data = pattern(64 * 5, 7);
    a.write_ranges(None, &full, &data).unwrap();
    let mut back = vec![0u8; data.len()];
    a.read_ranges(None, &full, &mut back).unwrap();
    assert!(back == data);
    // The same with every fourth entry empty.
    let holed: Vec<ArrayRange> = (0..64)
        .map(|i| ArrayRange::new(10_000 + i * 100, if i % 4 == 3 { 0 } else { 5 }))
        .collect();
    let data = pattern(48 * 5, 9);
    a.write_ranges(None, &holed, &data).unwrap();
    let mut back = vec![0u8; data.len()];
    a.read_ranges(None, &holed, &mut back).unwrap();
    assert!(back == data);
    let mut first = [0u8; 5];
    a.read_at(None, 10_000, &mut first).unwrap();
    assert_eq!(first[..], data[..5]);
    let mut fifth = [0u8; 5];
    a.read_at(None, 10_400, &mut fifth).unwrap();
    assert_eq!(fifth[..], data[15..20]);
}

/// The library the crate has loaded, opened once more by the name or path
/// it was loaded from (`RUST_DAOS_LIBDFS` or the default name). The
/// handle is kept for the life of the process.
fn loaded_library() -> &'static libloading::os::unix::Library {
    static LIB: std::sync::OnceLock<libloading::os::unix::Library> = std::sync::OnceLock::new();
    LIB.get_or_init(|| {
        let path = daos::library_info().expect("library_info").path;
        // SAFETY: the library the crate has loaded already; this takes one
        // more reference to it.
        unsafe {
            libloading::os::unix::Library::open(
                Some(&path),
                libloading::os::unix::RTLD_NOW | libloading::os::unix::RTLD_LOCAL,
            )
        }
        .unwrap_or_else(|e| panic!("{path}: {e}"))
    })
}

/// `daos_obj_query_key` of the loaded library, for raw calls.
fn library_query_fn() -> RawQueryFn {
    // SAFETY: the prototype of daos_obj_query_key.
    unsafe {
        *loaded_library()
            .get::<RawQueryFn>(b"daos_obj_query_key")
            .expect("daos_obj_query_key")
    }
}

/// The object `helper_dkey_query_of_a_wide_object` and its parent share.
fn wide_object(c: &Container) -> daos::obj::Object {
    let lo: u64 = std::env::var("RUST_DAOS_WIDE_OID")
        .expect("RUST_DAOS_WIDE_OID")
        .parse()
        .unwrap();
    let id = c
        .generate_oid(
            lo,
            0,
            ObjectType::DkeyUint64,
            ObjectClass::SX,
            ClassHints::default(),
        )
        .unwrap();
    c.object(id, OpenMode::ReadWrite).unwrap()
}

/// Hidden: one raw query that looks for the dkey of an object of class
/// `SX`, in a process of its own so that the client log of exactly this
/// call can be read. Writes what the library returned to the file named
/// by `RUST_DAOS_NOTE`.
fn helper_dkey_query_of_a_wide_object() {
    let (_e, pool) = setup();
    let label = std::env::var("RUST_DAOS_FIXTURE_LABEL").expect("RUST_DAOS_FIXTURE_LABEL");
    let c = pool.open_container(&label).unwrap();
    let o = wide_object(&c);
    let which = match std::env::var("RUST_DAOS_WHICH").as_deref() {
        Ok("min") => RAW_GET_MIN,
        _ => RAW_GET_MAX,
    };
    let out = raw_query(
        library_query_fn(),
        o.as_raw(),
        which | RAW_GET_DKEY,
        RawKey::Find,
        RawKey::Bytes(b"a"),
    );
    let g = o.id().geometry();
    let note = format!(
        "return {}, dkey length {}, dkey storage {:#x}; id: {g:?}",
        out.rc, out.dkey.0, out.dkey.1
    );
    std::fs::write(
        std::env::var("RUST_DAOS_NOTE").expect("RUST_DAOS_NOTE"),
        note,
    )
    .unwrap();
}

/// What `daos_obj_query_key` of the library itself answers for the queries
/// this crate does not pass on, and for "nothing found". Everything is
/// printed; the answers the crate's rules rest on are asserted on the
/// releases named in `RUST_DAOS_EXPECT_DAOS`.
fn multi_engine_key_query_merge_of_the_library() {
    let (_e, pool) = setup();
    let f = library_query_fn();
    let asserting = matches!(
        std::env::var("RUST_DAOS_EXPECT_DAOS").as_deref(),
        Ok("2.6.4") | Ok("2.8.1")
    );
    let mut failed = Vec::new();
    let mut check = |what: &str, out: &dyn std::fmt::Debug, good: bool| {
        println!("{what}: {out:?}{}", if good { "" } else { "  <-- differs" });
        if !good {
            failed.push(what.to_string());
        }
    };
    let (max, min) = (RAW_GET_MAX, RAW_GET_MIN);
    let (dk, ak, rx) = (RAW_GET_DKEY, RAW_GET_AKEY, RAW_GET_RECX);
    let all = max | dk | ak | rx;
    // Every container of this case is gone at the end of its scope, before
    // the case can be skipped.
    {
        let tc = TestCont::create(&pool, "", ContainerCreate::new());
        let c = tc.open();
        let object = |ty: ObjectType, class: ObjectClass| {
            c.object(oid(&c, ty, class), OpenMode::ReadWrite).unwrap()
        };

        let o = object(ObjectType::MultiUint64, ObjectClass::S1);
        for a in [3u64, 9] {
            o.put_single(None, &u64_key(5), &u64_key(a), b"v").unwrap();
        }
        let out = raw_query(f, o.as_raw(), max | ak, RawKey::Int(5), RawKey::Find);
        check(
            "largest akey under a given dkey: the akey is not written back",
            &out,
            out.rc == 0 && out.akey == RAW_MARK,
        );

        let o = object(ObjectType::DkeyUint64, ObjectClass::S1);
        let out = raw_query(f, o.as_raw(), max | dk, RawKey::Find, RawKey::Bytes(b"a"));
        check(
            "largest dkey of an object without dkeys: dkey length 0",
            &out,
            out.rc == 0 && out.dkey == (0, RAW_MARK),
        );
        o.write_records(None, &u64_key(0), b"a", 1, 4, b"ab")
            .unwrap();
        let out = raw_query(f, o.as_raw(), max | dk, RawKey::Find, RawKey::Bytes(b"a"));
        check(
            "largest dkey when the only dkey is 0: dkey 0 of length 8",
            &out,
            out.rc == 0 && out.dkey == (8, 0),
        );

        let o = akey_tree(&c);
        let out = raw_query(f, o.as_raw(), max | dk, RawKey::Find, RawKey::Int(4));
        check(
            "largest dkey with a given akey and no extent: the akey does not narrow it",
            &out,
            out.rc == 0 && out.dkey == (8, 9),
        );

        let o = object(ObjectType::MultiUint64, ObjectClass::S1);
        for k in [1u64, 3, 5, 9] {
            o.put_single(None, &u64_key(k), &u64_key(k + 100), b"v")
                .unwrap();
            o.write_records(None, &u64_key(k), &u64_key(7), 1, k * 10, b"r")
                .unwrap();
        }
        let out = raw_query(f, o.as_raw(), all, RawKey::Find, RawKey::Find);
        check(
            "largest of both keys and the extent, the largest akey of every dkey \
             holds a single value: nothing found",
            &out,
            out.rc == 0 && out.dkey == (0, RAW_MARK) && out.akey == RAW_MARK,
        );
        o.write_records(None, &u64_key(8), &u64_key(7), 1, 80, b"r")
            .unwrap();
        let out = raw_query(f, o.as_raw(), all, RawKey::Find, RawKey::Find);
        check(
            "largest of both keys and the extent, with dkey 8 that holds only records",
            &out,
            out.rc == 0 && out.dkey == (8, 8) && out.akey == 7 && out.recx == (80, 1),
        );

        // Printed only.
        let o = object(ObjectType::ArrayByte, ObjectClass::S1);
        o.write_records(None, &u64_key(1), b"0", 1, 0, b"abcd")
            .unwrap();
        let out = raw_query(
            f,
            o.as_raw(),
            max | rx,
            RawKey::Int(1),
            RawKey::Bytes(b"missing"),
        );
        println!("byte array, extent of an akey that was never written: {out:?}");

        // Printed only: the dkey of an object spread over the pool, each
        // call in a process of its own with the client log of the object
        // module, which names the request that was sent.
        let dir = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .join(format!("wide-query-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lo = format!("{}", 0x7000_0000u64 + u64::from(std::process::id()));
        std::env::set_var("RUST_DAOS_WIDE_OID", &lo);
        let wide = wide_object(&c);
        println!(
            "SX object {:?}, DAOS_OBJ_COLL_THD={:?}",
            wide.id().geometry(),
            std::env::var("DAOS_OBJ_COLL_THD").ok()
        );
        for (step, which) in [("no dkey", "max"), ("dkey 5", "min"), ("dkey 5", "max")] {
            if step == "dkey 5" && which == "min" {
                wide.put_single(None, &u64_key(5), b"a", b"v").unwrap();
            }
            let note = dir.join("note");
            let log = dir.join("client.log");
            let _ = std::fs::remove_file(&note);
            let _ = std::fs::remove_file(&log);
            let ran = run_helper(
                "dkey_query_of_a_wide_object",
                &[
                    ("RUST_DAOS_FIXTURE_LABEL", &tc.label),
                    ("RUST_DAOS_WIDE_OID", &lo),
                    ("RUST_DAOS_WHICH", which),
                    ("RUST_DAOS_NOTE", note.to_str().unwrap()),
                    ("D_LOG_FILE", log.to_str().unwrap()),
                    ("D_LOG_MASK", "ERR,object=DEBUG"),
                    ("DD_MASK", "io"),
                ],
            );
            let note = std::fs::read_to_string(&note).unwrap_or_else(|e| format!("no note: {e}"));
            let text = std::fs::read_to_string(&log).unwrap_or_default();
            let coll = text.matches("OBJ_COLL_QUERY_RPC").count();
            let plain = text.matches("OBJ_QUERY_KEY_RPC").count();
            let path = match (coll, plain) {
                (0, 0) => "not confirmed (the log names no request)".to_string(),
                _ => format!("OBJ_COLL_QUERY_RPC x{coll}, OBJ_QUERY_KEY_RPC x{plain}"),
            };
            println!("SX object, {step}, {which}: helper ran = {ran}; {note}; path: {path}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    // The erasure-code steps need three engines.
    let engines = pool.query().unwrap().nodes;
    if engines >= 3 {
        const CELL: u64 = 1 << 16;
        let ec = TestCont::create(
            &pool,
            "-ec",
            ContainerCreate::new()
                .redundancy_factor(1)
                .redundancy_level(RedundancyLevel::Rank)
                .ec_cell_size(CELL),
        );
        let c = ec.open();
        let o = c
            .object(
                oid(&c, ObjectType::MultiUint64, ObjectClass::EC_2P1G1),
                OpenMode::ReadWrite,
            )
            .unwrap();
        // One dkey: akey 9 in the first data cell, akey 3 in the second.
        o.write_records(None, &u64_key(6), &u64_key(9), 1, 10, b"r")
            .unwrap();
        o.write_records(None, &u64_key(6), &u64_key(3), 1, CELL + 10, b"r")
            .unwrap();
        let out = raw_query(f, o.as_raw(), min | rx, RawKey::Int(6), RawKey::Int(9));
        check(
            "erasure code, smallest extent of two given keys: empty",
            &out,
            out.rc == 0 && out.recx == (0, 0),
        );
        let out = raw_query(f, o.as_raw(), min | ak | rx, RawKey::Int(6), RawKey::Find);
        check(
            "erasure code, smallest akey and extent under a given dkey: \
             the akey is not written back and the extent is empty",
            &out,
            out.rc == 0 && out.akey == RAW_MARK && out.recx == (0, 0),
        );
        let out = raw_query(f, o.as_raw(), min | dk | rx, RawKey::Find, RawKey::Int(9));
        println!("erasure code, smallest extent, dkey looked for: {out:?}");
        let out = raw_query(f, o.as_raw(), all, RawKey::Find, RawKey::Find);
        check(
            "erasure code, largest of both keys and the extent: the end of the extent",
            &out,
            out.rc == 0 && out.dkey == (8, 6) && out.recx.0 + out.recx.1 == CELL + 11,
        );
        let out = raw_query(f, o.as_raw(), max | dk | ak, RawKey::Find, RawKey::Find);
        println!("erasure code, largest of both keys without the extent: {out:?}");
    }
    if asserting {
        assert!(failed.is_empty(), "steps that differ: {failed:?}");
    } else {
        println!(
            "no release named in RUST_DAOS_EXPECT_DAOS: nothing asserted; differing: {failed:?}"
        );
    }
    if engines < 3 {
        skip(&format!(
            "the erasure-code steps need 3 engines, the pool has {engines}"
        ));
    }
}

fn kv_and_arrays() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let kv = c
        .kv(
            oid(&c, ObjectType::KvHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    println!(
        "absent key: get={:?} size={:?}",
        kv.get(None, "nope"),
        kv.size(None, "nope")
    );
    println!("remove of an absent key: {:?}", kv.remove(None, "nope"));
    for i in 0..500 {
        kv.put(None, &format!("key{i}"), format!("value{i}").as_bytes())
            .unwrap();
    }
    assert_eq!(
        kv.get(None, "key7").unwrap().as_deref(),
        Some(&b"value7"[..])
    );
    assert!(!kv.put_if_absent(None, "key7", b"x").unwrap());
    assert!(kv.put_if_absent(None, "fresh", b"x").unwrap());
    let mut buf = [0u8; 3];
    assert!(matches!(
        kv.get_into(None, "key7", &mut buf),
        Err(Error::BufferTooSmall { .. })
    ));
    match kv.get_into(None, "key7", &mut []) {
        Err(Error::BufferTooSmall { needed, .. }) => assert_eq!(needed, 6),
        other => panic!("{other:?}"),
    }
    let mut keys: Vec<String> = kv
        .keys()
        .unwrap()
        .batch_size(50, 512)
        .map(Result::unwrap)
        .collect();
    keys.sort();
    assert_eq!(keys.len(), 501);
    kv.remove(None, "key7").unwrap();
    assert_eq!(kv.get(None, "key7").unwrap(), None);
    // Integer KV through the object API, the layout daos_kv_* uses.
    let ku = c
        .object(
            oid(&c, ObjectType::KvUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    ku.put_single(None, &u64_key(42), KV_AKEY, b"answer")
        .unwrap();
    assert_eq!(
        ku.get_single_vec(None, &u64_key(42), KV_AKEY)
            .unwrap()
            .as_deref(),
        Some(&b"answer"[..])
    );

    // Ordinary array: holes keep the buffer content, no counters.
    let id = oid(&c, ObjectType::Array, ObjectClass::S1);
    let a = c.array_create(id, 4, 1024).unwrap();
    a.write_at(None, 0, &[1u8; 16]).unwrap();
    a.write_at(None, 100, &[2u8; 4]).unwrap();
    assert_eq!(a.size(None).unwrap(), 101);
    let mut b = vec![0xEEu8; 404];
    let r = a.read_at(None, 0, &mut b).unwrap();
    assert_eq!(r.counts(), None);
    assert_eq!(&b[..16], &[1u8; 16]);
    assert!(
        b[16..400].iter().all(|x| *x == 0xEE),
        "ordinary array hole untouched"
    );
    assert_eq!(&b[400..], &[2u8; 4]);
    let reopened = c.array_open(id, OpenMode::ReadOnly).unwrap();
    assert_eq!((reopened.cell_size(), reopened.chunk_size()), (4, 1024));
    a.punch(None, &[ArrayRange::new(0, 2)]).unwrap();
    a.set_size(None, 50).unwrap();
    assert_eq!(a.stat(None).unwrap().size, 50);
    // Byte array: counters and zero-filled holes.
    let bid = oid(&c, ObjectType::ArrayByte, ObjectClass::S1);
    let ba = c
        .array_open_with_attr(bid, OpenMode::ReadWrite, 1, 1 << 20)
        .unwrap();
    ba.write_at(None, 0, b"head").unwrap();
    ba.write_at(None, 3 << 20, b"tail").unwrap();
    let mut b = vec![0xEEu8; 64];
    let r = ba.read_at(None, (3 << 20) - 60, &mut b).unwrap();
    let counts = r.counts().unwrap();
    assert_eq!(counts.cells_read, 64);
    assert!(b[..60].iter().all(|x| *x == 0), "hole zero-filled");
    assert_eq!(&b[60..], b"tail");
    let mut past = vec![0xEEu8; 32];
    let r = ba.read_at(None, (3 << 20) + 2, &mut past).unwrap();
    println!("past the end: {:?}, buffer {:?}", r.counts(), &past[..8]);
    assert_eq!(r.counts().unwrap().cells_read, 2);
    assert_eq!(
        ba.read_at_to_end(None, (3 << 20) + 2, &mut past).unwrap(),
        2
    );
    // Zero cells make no call (checked in the mocks), and succeed here.
    ba.read_at(None, 0, &mut []).unwrap();
    ba.write_at(None, 0, &[]).unwrap();
    reopened.close().unwrap();
    a.destroy(None).unwrap();
}

fn transactions() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let id = oid(&c, ObjectType::KvHashed, ObjectClass::S1);
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "a", b"1").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(kv.get(None, "a").unwrap().as_deref(), Some(&b"1"[..]));
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "b", b"2").unwrap();
    tx.abort().unwrap();
    drop(tx);
    assert_eq!(kv.get(None, "b").unwrap(), None);
    // Two threads increment one counter: conflicts restart and converge.
    kv.put(None, "counter", &0u64.to_le_bytes()).unwrap();
    let rounds = 20;
    let barrier = Arc::new(Barrier::new(2));
    let hs: Vec<_> = (0..2)
        .map(|_| {
            let c = c.clone();
            let kv = kv.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                let mut restarts = 0;
                for _ in 0..rounds {
                    c.transaction(TxMode::ReadWrite, |tx| {
                        let v = kv.get(Some(tx), "counter")?.unwrap();
                        let n = u64::from_le_bytes(v[..8].try_into().unwrap());
                        let r = kv.put(Some(tx), "counter", &(n + 1).to_le_bytes());
                        if let Err(e) = &r {
                            if e.is_tx_restart() {
                                assert_eq!(e.class(), daos::ErrorClass::TxRestart, "{e}");
                                assert!(!e.is_transient(), "{e}");
                                restarts += 1;
                            }
                        }
                        r
                    })
                    .unwrap();
                }
                restarts
            })
        })
        .collect();
    let restarts: Vec<u32> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    let v = kv.get(None, "counter").unwrap().unwrap();
    println!("restarts seen in the closures: {restarts:?}");
    assert_eq!(
        u64::from_le_bytes(v[..8].try_into().unwrap()),
        2 * rounds as u64
    );
    // The same by hand: a thread that sees a restart error closes its
    // transaction and opens a new one. libdaos refuses daos_tx_abort after
    // DER_TX_RESTART, so close must not report an error then.
    kv.put(None, "manual", &0u64.to_le_bytes()).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let hs: Vec<_> = (0..2)
        .map(|_| {
            let c = c.clone();
            let kv = kv.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                let mut gave_up = 0u32;
                let mut done = 0;
                while done < rounds {
                    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
                    let r = kv.get(Some(&tx), "manual").and_then(|v| {
                        let n = u64::from_le_bytes(v.unwrap()[..8].try_into().unwrap());
                        kv.put(Some(&tx), "manual", &(n + 1).to_le_bytes())?;
                        tx.commit()
                    });
                    match r {
                        Ok(()) => done += 1,
                        Err(e) if e.is_tx_restart() => {
                            assert!(tx.needs_restart());
                            assert_eq!(e.class(), daos::ErrorClass::TxRestart, "{e}");
                            assert!(!e.is_transient(), "{e}");
                            gave_up += 1;
                        }
                        Err(e) => panic!("{e}"),
                    }
                    tx.close().unwrap();
                }
                gave_up
            })
        })
        .collect();
    let gave_up: Vec<u32> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    println!("transactions closed after a restart error: {gave_up:?}");
    let v = kv.get(None, "manual").unwrap().unwrap();
    assert_eq!(
        u64::from_le_bytes(v[..8].try_into().unwrap()),
        2 * rounds as u64
    );
    // Snapshots and a snapshot transaction.
    kv.put(None, "s", b"old").unwrap();
    let snap = c.create_snapshot().unwrap();
    kv.put(None, "s", b"new").unwrap();
    let st = c.snapshot_tx(snap.epoch).unwrap();
    assert_eq!(
        kv.get(Some(&st), "s").unwrap().as_deref(),
        Some(&b"old"[..])
    );
    assert!(matches!(
        kv.put(Some(&st), "s", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    st.close().unwrap();
    assert!(c.list_snapshots().unwrap().contains(&snap));
    c.destroy_snapshot(snap.epoch).unwrap();
    assert!(!c.list_snapshots().unwrap().contains(&snap));
    // Container::close from another thread while a transaction is open.
    let tx = c.tx(TxMode::ReadWrite).unwrap();
    let c2 = c.clone();
    let r = thread::spawn(move || c2.close(Duration::from_millis(200)))
        .join()
        .unwrap();
    assert!(
        matches!(
            r,
            Err(Error::Busy {
                transactions: 1,
                ..
            })
        ),
        "{r:?}"
    );
    tx.close().unwrap();
    c.close(T).unwrap();
}

/// More restarts than any of these tests needs, so that none goes on for ever.
fn at_most() -> TxOptions {
    TxOptions::new().max_restarts(100)
}

/// What a transaction writes that has to start again. The names of the writes are
/// those in the tests of `src/slots.rs`, and there are some more.
struct Written {
    o: Object,
    kv: Kv,
    a: Array,
    /// For reads and writes that make the transaction restart.
    other: Object,
    /// The number of runs. It gives the small and the large value of each run other bytes, so
    /// that those of an earlier one would be noticed.
    runs: std::cell::Cell<u8>,
    bytes: Vec<u8>,
    /// The write of the last run, other than the one to `other`, was refused.
    refused: std::cell::Cell<bool>,
}

/// The single values, the cells of the array and the records.
type Stored = (Vec<Option<Vec<u8>>>, Vec<u8>, Vec<u8>);

impl Written {
    fn new(c: &Container) -> Written {
        let object = || {
            let id = oid(c, ObjectType::MultiHashed, ObjectClass::S1);
            c.object(id, OpenMode::ReadWrite).unwrap()
        };
        let w = Written {
            o: object(),
            kv: c
                .kv(
                    oid(c, ObjectType::KvHashed, ObjectClass::S1),
                    OpenMode::ReadWrite,
                )
                .unwrap(),
            a: c.array_create(oid(c, ObjectType::Array, ObjectClass::S1), 1, 1 << 16)
                .unwrap(),
            other: object(),
            runs: 0.into(),
            bytes: pattern((1 << 20) + 255, 7),
            refused: false.into(),
        };
        for akey in [b"a", b"b"] {
            w.o.put_single(None, b"old", akey, b"v").unwrap();
        }
        w.o.put_single(None, b"stays", b"a", b"v").unwrap();
        w.kv.put(None, "k", b"before").unwrap();
        w.a.write_at(None, 0, &[0xAA; 2 << 16]).unwrap();
        for dkey in [b"start", b"meets", b"later"] {
            w.other.put_single(None, dkey, b"a", b"0").unwrap();
        }
        w
    }

    /// A small value of the last run.
    fn small(&self) -> [u8; 16] {
        [self.runs.get(); 16]
    }

    /// 1 MiB of the last run.
    fn large(&self) -> &[u8] {
        &self.bytes[usize::from(self.runs.get())..][..1 << 20]
    }

    fn next_run(&self) {
        self.runs.set(self.runs.get().wrapping_add(1));
    }

    fn write(&self, tx: &daos::Tx<'_>, name: &str) -> daos::Result<()> {
        let (o, a, l) = (&self.o, &self.a, self.large());
        let two = o.update(b"n").single(b"b", b"1").single(b"c", b"2").tx(tx);
        let tx = Some(tx);
        match name {
            "small" => o.put_single(tx, b"new", b"a", &self.small()),
            "4k" => o.put_single(tx, b"new", b"a", &l[..4096]),
            "8k" => o.put_single(tx, b"new", b"a", &l[..8192]),
            "large" => o.put_single(tx, b"new", b"a", l),
            "akey" => o.punch_akeys(tx, b"old", &[b"a"]),
            "dkey" => o.punch_dkeys(tx, &[b"old"]),
            "object" => o.punch(tx),
            "kvput" => self.kv.put(tx, "k", &self.small()),
            "kvrm" => self.kv.remove(tx, "k"),
            "apunch" => a.punch(tx, &[ArrayRange::new(0, 16)]),
            "asmall" => a.write_at(tx, 0, &self.small()),
            "alarge" => a.write_at(tx, 0, &l[..1 << 16]),
            "across" => a.write_at(tx, (1 << 16) - 8, &self.small()),
            "size" => a.set_size(tx, (1 << 16) + 100),
            "two" => two.execute(),
            "records" => o.write_records(tx, b"n", b"r", 4, 0, l),
            _ => panic!("{name}"),
        }
    }

    fn stored(&self) -> Stored {
        let single = |dkey: &[u8], akey: &[u8]| self.o.get_single_vec(None, dkey, akey).unwrap();
        let values = vec![
            single(b"new", b"a"),
            single(b"old", b"a"),
            self.kv.get(None, "k").unwrap(),
            single(b"n", b"b"),
            single(b"n", b"c"),
            self.other.get_single_vec(None, b"meets", b"a").unwrap(),
            single(b"old", b"b"),
            single(b"stays", b"a"),
        ];
        // The cells that are not there stay as they are here.
        let mut cells = vec![b'-'; self.a.size(None).unwrap() as usize];
        self.a.read_at(None, 0, &mut cells).unwrap();
        let mut records = vec![0; 1 << 20];
        self.o
            .read_records(None, b"n", b"r", 4, 0, &mut records)
            .unwrap();
        (values, cells, records)
    }

    /// `before` with what the last run stores, whose write is `name`.
    fn after(&self, before: &Stored, name: &str) -> Stored {
        let (mut values, mut cells, mut records) = before.clone();
        let (small, l) = (self.small(), self.large());
        // Every run writes this one.
        values[5] = Some(b"mine".to_vec());
        match name {
            "small" => values[0] = Some(small.to_vec()),
            "4k" => values[0] = Some(l[..4096].to_vec()),
            "8k" => values[0] = Some(l[..8192].to_vec()),
            "large" => values[0] = Some(l.to_vec()),
            "akey" => values[1] = None,
            "dkey" => (values[1], values[6]) = (None, None),
            "kvput" => values[2] = Some(small.to_vec()),
            "two" => (values[3], values[4]) = (Some(b"1".to_vec()), Some(b"2".to_vec())),
            "apunch" => cells[..16].fill(b'-'),
            "alarge" => cells[..1 << 16].copy_from_slice(&l[..1 << 16]),
            "across" => cells[(1 << 16) - 8..(1 << 16) + 8].copy_from_slice(&small),
            "records" => records.copy_from_slice(l),
            _ => panic!("{name}"),
        }
        (values, cells, records)
    }

    /// One run of the transaction: a read, `name` and a value that is the same in
    /// every run.
    fn run(&self, tx: &daos::Tx<'_>, name: &str) -> daos::Result<()> {
        self.next_run();
        self.refused.set(false);
        self.other.get_single_vec(Some(tx), b"start", b"a")?;
        let r = self.write(tx, name);
        self.refused.set(r.is_err());
        r?;
        self.other.put_single(Some(tx), b"meets", b"a", b"mine")
    }

    /// Another transaction reads what a run is going to write. It is a later one, so
    /// the run has to start again at its commit.
    fn read_later(&self, c: &Container) {
        c.transaction_with(TxMode::ReadWrite, &at_most(), |tx| {
            self.other.get_single_vec(Some(tx), b"meets", b"a")?;
            self.other.put_single(Some(tx), b"later", b"a", b"1")
        })
        .unwrap();
    }

    /// The runs of `case`. All of them but the last one have to start again at their
    /// commit. Returns the error of a write that is refused.
    fn restarts(&self, c: &Container, case: &str) -> daos::Result<()> {
        let names: Vec<&str> = case.split('/').collect();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        let mut n = 0;
        for _ in 0..100 {
            let last = n + 1 == names.len();
            match self.run(&tx, names[n]) {
                Ok(()) => {}
                // A read can ask for it too. Then the same run comes again.
                Err(e) if e.is_tx_restart() => {
                    tx.restart().unwrap();
                    continue;
                }
                Err(e) => {
                    assert!(last && self.refused.get(), "{case}: run {n}: {e}");
                    tx.close().unwrap();
                    return Err(e);
                }
            }
            if !last {
                self.read_later(c);
            }
            match tx.commit() {
                Ok(()) => {
                    assert!(last, "{case}: run {n} was committed");
                    tx.close().unwrap();
                    return Ok(());
                }
                Err(e) => assert!(e.is_tx_restart(), "{case}: {e}"),
            }
            tx.restart()
                .unwrap_or_else(|e| panic!("{case}: {e}. Has the pool map changed?"));
            n += usize::from(!last);
        }
        panic!("{case}: the last run was not committed");
    }
}

/// A transaction that starts again after its commit can make other writes than
/// before. `daos_tx_restart` leaves parts of the old ones in libdaos (DAOS-20224).
/// Those with which the commit would not end, crash the process or store something
/// else are refused, and so are some that the crate cannot tell from them. All others
/// are stored as they are. The pool map, and what else libdaos gives with the pool handle,
/// must stay the same during the test, or a large write can be refused a second restart.
fn other_writes_after_a_commit() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    for case in [
        "small/small",
        "kvput/kvput",
        "kvrm/kvput",
        "small/large",
        "4k/small",
        "large/large",
        // The second commit asks for a restart too, and must have prepared the value.
        "large/large/large/large",
        "alarge/alarge/alarge",
        "large/8k",
        "alarge/alarge",
        "small/akey",
        "large/akey",
        "akey/akey",
        "akey/small",
        "dkey/small",
        "dkey/akey",
        "dkey/dkey",
        "small/apunch",
        "apunch/apunch",
        "apunch/akey",
        "apunch/alarge",
        "apunch/large",
        "across/across",
        "two/records",
    ] {
        let w = Written::new(&c);
        let before = w.stored();
        w.restarts(&c, case).unwrap();
        let last = case.rsplit('/').next().unwrap();
        assert!(w.stored() == w.after(&before, last), "{case}");
    }
    for case in [
        "apunch/asmall",
        "apunch/small",
        "apunch/kvput",
        "apunch/akey/small",
        "small/dkey",
        "small/object",
        "kvput/kvrm",
        "akey/dkey",
        "akey/object",
        "large/dkey",
        "apunch/dkey",
        "large/4k",
        "8k/small",
        "alarge/asmall",
        "large/apunch",
        "large/akey/small",
        "across/asmall",
        "small/size",
        "size/size",
        "size/asmall",
    ] {
        let w = Written::new(&c);
        let before = w.stored();
        let e = w.restarts(&c, case).unwrap_err();
        assert!(e.is_unconfirmed(), "{case}: {e}");
        assert!(w.stored() == before, "{case}");
    }

    // The closure form.
    let w = Written::new(&c);
    let before = w.stored();
    let transaction = |then: &str| {
        let mut again = false;
        c.transaction_with(TxMode::ReadWrite, &at_most(), |tx| {
            w.run(tx, if again { then } else { "small" })?;
            if !again {
                w.read_later(&c);
                again = true;
            }
            Ok(())
        })
    };
    assert!(transaction("dkey").unwrap_err().is_unconfirmed());
    assert!(w.stored() == before);
    transaction("4k").unwrap();
    assert!(w.stored() == w.after(&before, "4k"));

    // Each run opens its own handles and reads with them. The first three that make both
    // writes meet another client at the commit.
    drop(w);
    let w = Written::new(&c);
    let before = w.stored();
    let mut written = 0;
    c.transaction_with(TxMode::ReadWrite, &at_most(), |tx| {
        let o = c.object(w.o.id(), OpenMode::ReadWrite)?;
        let other = c.object(w.other.id(), OpenMode::ReadWrite)?;
        w.next_run();
        other.get_single_vec(Some(tx), b"start", b"a")?;
        o.get_single_vec(Some(tx), b"new", b"a")?;
        o.put_single(Some(tx), b"new", b"a", w.large())?;
        other.put_single(Some(tx), b"meets", b"a", b"mine")?;
        written += 1;
        if written < 4 {
            w.read_later(&c);
        }
        Ok(())
    })
    .unwrap();
    assert!(written >= 4, "{written} runs");
    assert!(w.stored() == w.after(&before, "large"));
    drop(w);
    c.close(T).unwrap();
}

/// When a read asks for the restart, and no commit has done so before, nothing of the
/// old writes is left, and every other write can come.
fn other_writes_before_a_commit() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let mut no_restart = Vec::new();
    // For all tries together, well below the limit for the test.
    let until = Instant::now() + Duration::from_secs(240);
    for (first, then) in [
        ("small", "dkey"),
        ("large", "small"),
        ("large", "apunch"),
        ("apunch", "small"),
        ("size", "across"),
    ] {
        let w = Written::new(&c);
        let before = w.stored();
        // A value that was stored just after the start of the transaction. DAOS cannot
        // tell which of the two was first while this is within the error of its clocks.
        // A slow run can miss this time.
        let asks = |_| {
            let tx = c.tx(TxMode::ReadWrite).unwrap();
            if let Err(e) = w.run(&tx, first) {
                assert!(e.is_tx_restart(), "{first}: {e}");
                return None;
            }
            w.other.put_single(None, b"later", b"a", b"1").unwrap();
            match w.other.get_single_vec(Some(&tx), b"later", b"a") {
                Ok(_) => {
                    tx.close().unwrap();
                    None
                }
                Err(e) => {
                    assert!(e.is_tx_restart(), "{first}: {e}");
                    Some(tx)
                }
            }
        };
        let mut tries = (0..100).take_while(|_| Instant::now() < until);
        let Some(mut tx) = tries.find_map(asks) else {
            no_restart.push(format!("{first}/{then}"));
            continue;
        };
        tx.restart().unwrap();
        let committed = (0..100).any(|_| {
            let r = w.run(&tx, then).and_then(|()| tx.commit());
            if let Err(e) = &r {
                assert!(e.is_tx_restart(), "{first}/{then}: {e}");
                tx.restart().unwrap();
            }
            r.is_ok()
        });
        assert!(committed, "{first}/{then}");
        tx.close().unwrap();
        assert!(w.stored() == w.after(&before, then), "{first}/{then}");
    }
    c.close(T).unwrap();
    drop(tc);
    if !no_restart.is_empty() {
        skip(&format!(
            "no read asked for a restart in time, for {no_restart:?}"
        ));
    }
}

fn threads_and_close() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let kv = c
        .kv(
            oid(&c, ObjectType::KvHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte, ObjectClass::S1),
            OpenMode::ReadWrite,
            1,
            1 << 16,
        )
        .unwrap();
    let hs: Vec<_> = (0..8u32)
        .map(|t| {
            let (o, kv, a) = (o.clone(), kv.clone(), a.clone());
            thread::spawn(move || {
                for i in 0..100u32 {
                    let k = format!("t{t}-{i}");
                    let v = pattern(1000 + i as usize, t as u8);
                    o.put_single(None, k.as_bytes(), b"a", &v).unwrap();
                    assert!(o.get_single_vec(None, k.as_bytes(), b"a").unwrap().unwrap() == v);
                    kv.put(None, &k, &v).unwrap();
                    assert!(kv.get(None, &k).unwrap().unwrap() == v);
                    let off = u64::from(t) * 100_000 + u64::from(i) * 1000;
                    a.write_at(None, off, &v[..1000]).unwrap();
                    let mut b = vec![0u8; 1000];
                    a.read_at(None, off, &mut b).unwrap();
                    assert!(b == v[..1000]);
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    // Close while workers run: workers see Closed, nobody crashes.
    let (tx, rx) = mpsc::channel();
    let workers: Vec<_> = (0..4u32)
        .map(|t| {
            let (o, tx) = (o.clone(), tx.clone());
            thread::spawn(move || loop {
                match o.put_single(None, format!("w{t}").as_bytes(), b"a", b"v") {
                    Ok(()) => {}
                    Err(Error::Closed) => {
                        tx.send(()).unwrap();
                        return;
                    }
                    Err(e) => panic!("{e}"),
                }
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(200));
    c.close(T).unwrap();
    for w in workers {
        w.join().unwrap();
    }
    assert_eq!(rx.try_iter().count(), 4);
}

/// `Container::close` while DFS reads of its mount run on another thread:
/// each close is `Busy` (the container and its objects stay usable) or
/// closes everything; never a `daos_cont_close` error with the mount left
/// behind.
fn container_close_with_dfs_io() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().layout(Layout::Posix));
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    let data = pattern(8 << 20, 3);
    dfs.write("/big", &data).unwrap();
    let o = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let started = Arc::new(Barrier::new(2));
    let stop = Arc::new(AtomicBool::new(false));
    let reader = {
        let (dfs, started, stop) = (dfs.clone(), started.clone(), stop.clone());
        thread::spawn(move || {
            let f = dfs.open("/big").unwrap();
            let mut buf = vec![0u8; 8 << 20];
            let mut reads = 0u64;
            started.wait();
            while !stop.load(Ordering::SeqCst) {
                match f.read_exact_at(&mut buf, 0) {
                    Ok(()) => reads += 1,
                    Err(Error::Closed) => break,
                    Err(e) => panic!("{e}"),
                }
            }
            reads
        })
    };
    started.wait();
    let mut busy = 0;
    let mut closed = false;
    for _ in 0..20 {
        match c.close(Duration::from_millis(1)) {
            Err(Error::Busy { .. }) => {
                busy += 1;
                assert!(!c.is_closed());
                assert!(!dfs.is_closed());
                assert_eq!(
                    o.get_single_vec(None, b"d", b"a").unwrap().as_deref(),
                    Some(&b"v"[..])
                );
            }
            Ok(()) => {
                closed = true;
                break;
            }
            Err(e) => panic!("close during DFS reads: {e}"),
        }
    }
    stop.store(true, Ordering::SeqCst);
    let reads = reader.join().unwrap();
    println!("Busy closes: {busy}, closed during reads: {closed}, reads: {reads}");
    c.close(T).unwrap();
    assert!(c.is_closed());
    assert!(dfs.is_closed());
    assert!(matches!(
        o.get_single_vec(None, b"d", b"a"),
        Err(Error::Closed)
    ));
    drop((o, dfs, c));
    // The old handle is really closed: a new open is the only one.
    let again = tc.open();
    assert_eq!(again.query().unwrap().open_handles, 1);
    again.close(T).unwrap();
}

/// MR cache stress on the object and array read paths (see real_daos.rs
/// mr_stress); run with and without CRT_MRC_ENABLE=0.
fn mr_stress_objects() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte, ObjectClass::S1),
            OpenMode::ReadWrite,
            1,
            1 << 20,
        )
        .unwrap();
    let size = 16 << 20;
    let data = pattern(size, 5);
    o.write_records(None, b"d", b"a", 1, 0, &data).unwrap();
    a.write_at(None, 0, &data).unwrap();
    let iters: usize = std::env::var("RUST_DAOS_MR_STRESS_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let hs: Vec<_> = (0..8)
        .map(|_| {
            let (o, a, check) = (o.clone(), a.clone(), data[..4096].to_vec());
            thread::spawn(move || {
                for _ in 0..iters {
                    let mut b = vec![0u8; size];
                    o.read_records(None, b"d", b"a", 1, 0, &mut b).unwrap();
                    assert!(b[..4096] == check[..]);
                    drop(b);
                    let mut b = vec![0u8; size];
                    a.read_at(None, 0, &mut b).unwrap();
                    assert!(b[..4096] == check[..]);
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
}

/// A closed object cookie used through a raw call returns DER_NO_HDL: the
/// gate orders calls, it is not the only protection.
fn stale_handle() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let o = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let cookie = o.as_raw();
    o.close().unwrap();
    let lib = unsafe {
        libloading::os::unix::Library::open(
            Some("libdfs.so"),
            libloading::os::unix::RTLD_NOW | libloading::os::unix::RTLD_LOCAL,
        )
    }
    .unwrap();
    // SAFETY: daos_obj_close(daos_handle_t, daos_event_t *); the handle is a
    // u64 cookie passed by value.
    let close: libloading::os::unix::Symbol<unsafe extern "C" fn(u64, *mut libc::c_void) -> i32> =
        unsafe { lib.get(b"daos_obj_close") }.unwrap();
    let rc = unsafe { close(cookie, std::ptr::null_mut()) };
    println!("daos_obj_close on a closed cookie: {rc}");
    assert_eq!(rc, -1002);
}

fn defaults_record() {
    let (_e, pool) = setup();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    for t in [
        ObjectType::MultiHashed,
        ObjectType::Array,
        ObjectType::KvHashed,
    ] {
        let id = c
            .generate_oid(7, 0, t, ObjectClass::UNKNOWN, ClassHints::default())
            .unwrap();
        println!(
            "{t:?} with OC_UNKNOWN: {:?} {:?}",
            id.class(),
            id.class().name()
        );
    }
    let p = c.properties().unwrap();
    println!(
        "default container: checksum {:?} ({:?}), rf {:?}, level {:?}",
        p.checksum,
        p.checksum_name(),
        p.redundancy_factor,
        p.redundancy_level
    );
    let posix = TestCont::create(&pool, "-p", ContainerCreate::new().layout(Layout::Posix));
    let pp = posix.open().properties().unwrap();
    println!("default POSIX container: {pp:?}");
}

// -- multi-engine cases (run with --ignored) ---------------------------------------
//
// Every container here uses redundancy at rank level: on a single host the
// default level (node) has one fault domain. A case whose class needs more
// engines than the pool spans is skipped with the reason, not passed.

/// Skip the case unless the pool spans at least `n` engines.
fn require_engines(pool: &Pool, n: u32, what: &str) {
    let have = pool.query().unwrap().nodes;
    if have < n {
        skip(&format!("{what} needs {n} engines, the pool has {have}"));
    }
}

/// A container with `rd_fac` 1 at rank level.
fn rank_level_container(pool: &Pool) -> TestCont {
    TestCont::create(
        pool,
        "",
        ContainerCreate::new()
            .redundancy_factor(1)
            .redundancy_level(RedundancyLevel::Rank),
    )
}

/// Two replicas (2 engines): update, fetch, punch, enumeration, KV, array.
fn multi_engine_rp2_objects() {
    replicated(2, &[ObjectClass::RP_2G1, ObjectClass::RP_2GX]);
}

/// Three replicas (3 engines).
fn multi_engine_rp3_objects() {
    replicated(3, &[ObjectClass::RP_3G1, ObjectClass::RP_3GX]);
}

fn replicated(width: u32, classes: &[ObjectClass]) {
    let (_e, pool) = setup();
    require_engines(&pool, width, &format!("{classes:?}"));
    let tc = rank_level_container(&pool);
    let c = tc.open();
    for &class in classes {
        let o = c
            .object(oid(&c, ObjectType::MultiHashed, class), OpenMode::ReadWrite)
            .unwrap();
        // "GX" classes come back with the concrete group count.
        println!("{class:?} -> {:?}", o.id().class());
        assert_eq!(o.id().class().id() >> 24, class.id() >> 24);
        for i in 0..100 {
            o.put_single(
                None,
                format!("k{i}").as_bytes(),
                b"a",
                &pattern(4096, i as u8),
            )
            .unwrap();
        }
        assert!(o.get_single_vec(None, b"k7", b"a").unwrap().unwrap() == pattern(4096, 7));
        assert_eq!(o.dkeys().unwrap().count(), 100, "{class:?}");
        o.punch_dkeys(None, &[b"k1"]).unwrap();
        assert_eq!(o.dkeys().unwrap().count(), 99, "{class:?}");
        o.punch(None).unwrap();
        let kv = c
            .kv(oid(&c, ObjectType::KvHashed, class), OpenMode::ReadWrite)
            .unwrap();
        kv.put(None, "k", b"v").unwrap();
        assert_eq!(kv.keys().unwrap().count(), 1);
        let a = c
            .array_open_with_attr(
                oid(&c, ObjectType::ArrayByte, class),
                OpenMode::ReadWrite,
                1,
                1 << 20,
            )
            .unwrap();
        let v = pattern(3 << 20, 9);
        a.write_at(None, 0, &v).unwrap();
        let mut b = vec![0u8; v.len()];
        a.read_at(None, 0, &mut b).unwrap();
        assert!(b == v, "{class:?}");
    }
}

/// `EC_2P1G1`: 3 engines (2 data, 1 parity).
fn multi_engine_ec_objects_ec_2p1() {
    ec_objects(ObjectClass::EC_2P1G1, 3);
}

/// `EC_4P1G1`: 5 engines (4 data, 1 parity).
fn multi_engine_ec_objects_ec_4p1() {
    ec_objects(ObjectClass::EC_4P1G1, 5);
}

/// Update and fetch on an erasure-code object, KV and array. The object and
/// the KV both list their key, or both return `Unsupported` where the crate
/// does not offer that on the DAOS release; a run that asked for these
/// listings fails then.
fn ec_objects(class: ObjectClass, width: u32) {
    let (_e, pool) = setup();
    require_engines(&pool, width, &format!("{class:?}"));
    let tc = rank_level_container(&pool);
    let c = tc.open();
    let o = c
        .object(oid(&c, ObjectType::MultiHashed, class), OpenMode::ReadWrite)
        .unwrap();
    println!("{class:?} -> {:?}", o.id().class());
    let v = pattern(1 << 20, 1);
    o.put_single(None, b"d", b"a", &v).unwrap();
    assert!(o.get_single_vec(None, b"d", b"a").unwrap().unwrap() == v);
    let dkeys = match o.dkeys() {
        Ok(keys) => {
            assert_eq!(keys.map(Result::unwrap).collect::<Vec<_>>(), [b"d"]);
            true
        }
        Err(e) => refused_listing("dkeys", e),
    };
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed, class), OpenMode::ReadWrite)
        .unwrap();
    kv.put(None, "k", b"v").unwrap();
    assert!(kv.get(None, "k").unwrap().unwrap() == b"v");
    let kv_keys = match kv.keys() {
        Ok(keys) => {
            assert_eq!(keys.map(Result::unwrap).collect::<Vec<_>>(), ["k"]);
            true
        }
        Err(e) => refused_listing("KV keys", e),
    };
    assert_eq!(dkeys, kv_keys, "{class:?}: only one of the two is listed");
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte, class),
            OpenMode::ReadWrite,
            1,
            1 << 20,
        )
        .unwrap();
    let v = pattern(3 << 20, 5);
    a.write_at(None, 0, &v).unwrap();
    let mut b = vec![0u8; v.len()];
    a.read_at(None, 0, &mut b).unwrap();
    assert!(b == v, "{class:?}");
}

// Listings of erasure-code objects. libdaos keeps memory for such a listing
// until its end; `Stats::enumerations_leaked` counts the listings whose memory
// the crate could not have freed. Each case stores less than 2 MiB.

/// Threads that insert the keys of a fixture.
const FILL_THREADS: usize = 8;

/// True when the run asked for these listings: then a case that cannot run
/// fails instead of being skipped.
fn ec_listing_required() -> bool {
    std::env::var("RUST_DAOS_REQUIRE_EC_LISTING").as_deref() == Ok("1")
}

/// `false` for a listing that the crate refused. Any other error fails the
/// case, and so does a refusal when the run asked for these listings.
fn refused_listing(listing: &str, e: Error) -> bool {
    assert!(
        matches!(e, Error::Unsupported { .. }) && !ec_listing_required(),
        "{listing}: {e:?}"
    );
    println!("{listing}: {e}");
    false
}

/// Skip the case, or fail it when the run asked for these listings. Called
/// while no container of the case exists: a skip ends the process.
fn skip_ec_listing(reason: &str) -> ! {
    if ec_listing_required() {
        panic!("RUST_DAOS_REQUIRE_EC_LISTING=1: {reason}");
    }
    skip(reason)
}

/// Open the container of the case. Where the crate does not list the keys
/// of erasure-code objects on this DAOS release, check that it says so,
/// remove the container and skip the case.
fn open_for_ec_listing(tc: TestCont) -> (TestCont, Container) {
    let c = tc.open();
    let id = c
        .generate_oid(
            1,
            0,
            ObjectType::MultiHashed,
            ObjectClass::EC_2P1G1,
            ClassHints::default(),
        )
        .unwrap();
    let o = c.object(id, OpenMode::ReadOnly).unwrap();
    match o.dkeys() {
        Ok(_) => {}
        Err(Error::Unsupported { what, .. }) => {
            println!("{what}");
            assert!(matches!(o.akeys(b"d"), Err(Error::Unsupported { .. })));
            drop(o);
            c.close(T).unwrap();
            // The output of a skipped case is not shown: a container that
            // stays behind fails the case.
            let (label, uuid) = (tc.label.clone(), tc.uuid);
            if let Err(e) = tc.destroy() {
                panic!("the container {label} ({uuid}) could not be destroyed: {e}");
            }
            skip_ec_listing("not offered on this line");
        }
        Err(e) => panic!("{e:?}"),
    }
    drop(o);
    (tc, c)
}

/// The pool, and a container with `rd_fac` 1 at rank level in which
/// erasure-code objects can be listed.
fn ec_listing_setup() -> (Pool, TestCont, Container) {
    let (_e, pool) = setup();
    require_engines(&pool, 3, "EC_2P1G1");
    let (tc, c) = open_for_ec_listing(rank_level_container(&pool));
    (pool, tc, c)
}

/// Targets in use.
fn targets(pool: &Pool) -> u32 {
    let info = pool.query().unwrap();
    info.targets - info.disabled_targets
}

fn numbered_keys(from: usize, n: usize) -> Vec<Vec<u8>> {
    (from..from + n)
        .map(|i| format!("key-{i:05}").into_bytes())
        .collect()
}

/// Run `f` for every key, on [`FILL_THREADS`] threads.
fn for_each_key(keys: &[Vec<u8>], f: impl Fn(&[u8]) + Sync) {
    thread::scope(|s| {
        for part in keys.chunks(keys.len().div_ceil(FILL_THREADS).max(1)) {
            let f = &f;
            s.spawn(move || part.iter().for_each(|k| f(k)));
        }
    });
}

/// An object of `class` with `keys` as its dkeys, akey `a`, one byte each.
fn object_with_dkeys(
    c: &Container,
    ty: ObjectType,
    class: ObjectClass,
    keys: &[Vec<u8>],
) -> daos::Object {
    let o = c.object(oid(c, ty, class), OpenMode::ReadWrite).unwrap();
    let t0 = Instant::now();
    for_each_key(keys, |k| o.put_single(None, k, b"a", b"v").unwrap());
    println!(
        "{class:?} {ty:?} -> {:?}: {} dkeys in {:.2}s",
        o.id().class(),
        keys.len(),
        t0.elapsed().as_secs_f64()
    );
    o
}

/// The listing `got` returned every key of `want` and no other. Returns how
/// many keys came more than once.
fn check_listing(what: &str, mut got: Vec<Vec<u8>>, want: &[Vec<u8>]) -> usize {
    let returned = got.len();
    got.sort();
    got.dedup();
    let mut want = want.to_vec();
    want.sort();
    println!(
        "{what}: {returned} keys returned, {} distinct of {}",
        got.len(),
        want.len()
    );
    assert!(got == want, "{what}: set of keys");
    returned - got.len()
}

fn leaked() -> u64 {
    daos::stats().enumerations_leaked
}

/// The time after which the drop of a listing starts no further call.
const DROP_TIME: Duration = Duration::from_secs(2);

/// Drop an unfinished listing. True when the drop ran it out. False when it
/// was counted after 2 seconds or more: on a busy system the time of the drop
/// can be over. A call that failed that late looks the same from here. A
/// listing counted earlier fails the case.
fn drop_runs_out<T>(it: T) -> bool {
    let start = leaked();
    let t0 = Instant::now();
    drop(it);
    let (took, counted) = (t0.elapsed(), leaked() - start);
    if counted > 0 {
        println!("counted after {:.3}s", took.as_secs_f64());
    }
    assert!(
        counted == 0 || (counted == 1 && took >= DROP_TIME),
        "{counted} listings counted after {took:?}"
    );
    counted == 0
}

/// Make a listing with `f`, which reads one batch, and drop it: again, up to
/// three times, when it was counted after 2 seconds or more.
fn one_drop_runs_out<T>(mut f: impl FnMut() -> T) {
    assert!(
        (0..3).any(|_| drop_runs_out(f())),
        "three drops out of three were counted"
    );
}

/// Read one batch of `it`, which must not be the whole listing.
fn read_one_batch(it: &mut daos::obj::KeyIter, all: usize) {
    let n = it.next_batch().unwrap().unwrap().count();
    assert!(n > 0 && n < all, "{n} keys in the first batch");
}

/// A listing of the dkeys of `o` in `tx` with one batch read, which must not
/// be the whole listing.
fn one_batch_in<'tx>(
    o: &daos::Object,
    tx: &'tx daos::tx::Tx<'tx>,
    all: usize,
) -> daos::obj::TxKeyIter<'tx> {
    let mut it = o.dkeys_in(tx).unwrap();
    let n = it.next_batch().unwrap().unwrap().count();
    assert!(n > 0 && n < all, "{n} keys in the first batch");
    it
}

/// Every key comes back, for hashed and integer dkeys, akeys and KV keys, at
/// three batch sizes; the key types that libdaos merges wrongly are refused.
fn multi_engine_ec_listing_complete() {
    let (pool, _tc, c) = ec_listing_setup();
    let ec = ObjectClass::EC_2P1G1;
    let start = leaked();
    let keys = numbered_keys(0, 1000);
    // Three ways to cut the listing into calls; `None` is the default.
    let sizes = [Some((8, 256)), Some((97, 2048)), None];

    let list = |o: &daos::Object, size: Option<(u32, usize)>| -> Vec<Vec<u8>> {
        let mut it = o.dkeys().unwrap();
        if let Some((n, bytes)) = size {
            it = it.batch_size(n, bytes);
        }
        it.map(Result::unwrap).collect()
    };
    let mut classes = vec![ec];
    if targets(&pool) >= 6 {
        classes.push(ObjectClass::from_name("EC_2P1G2").unwrap());
    } else {
        println!("EC_2P1G2: left out, it needs 6 targets");
    }
    for class in classes {
        let o = object_with_dkeys(&c, ObjectType::MultiHashed, class, &keys);
        for size in sizes {
            let what = format!("{class:?} {size:?}");
            assert_eq!(check_listing(&what, list(&o, size), &keys), 0, "{what}");
        }
    }
    let ints: Vec<Vec<u8>> = (0..1000u64).map(|i| u64_key(i * 3).to_vec()).collect();
    let o = object_with_dkeys(&c, ObjectType::DkeyUint64, ec, &ints);
    for size in sizes {
        let what = format!("integer dkeys {size:?}");
        assert_eq!(check_listing(&what, list(&o, size), &ints), 0, "{what}");
    }
    assert!(matches!(
        o.akeys(&u64_key(3)),
        Err(Error::Unsupported { .. })
    ));

    let akeys = &keys[..300];
    let o = c
        .object(oid(&c, ObjectType::MultiHashed, ec), OpenMode::ReadWrite)
        .unwrap();
    for_each_key(akeys, |k| o.put_single(None, b"d", k, b"v").unwrap());
    for size in sizes {
        let mut it = o.akeys(b"d").unwrap();
        if let Some((n, bytes)) = size {
            it = it.batch_size(n, bytes);
        }
        let what = format!("akeys {size:?}");
        let got = it.map(Result::unwrap).collect();
        assert_eq!(check_listing(&what, got, akeys), 0, "{what}");
    }

    let kv = c
        .kv(oid(&c, ObjectType::KvHashed, ec), OpenMode::ReadWrite)
        .unwrap();
    for_each_key(&keys, |k| {
        kv.put(None, std::str::from_utf8(k).unwrap(), b"v").unwrap()
    });
    for size in sizes {
        let mut it = kv.keys().unwrap();
        if let Some((n, bytes)) = size {
            it = it.batch_size(n, bytes);
        }
        let what = format!("KV keys {size:?}");
        let got = it.map(|k| k.unwrap().into_bytes()).collect();
        assert_eq!(check_listing(&what, got, &keys), 0, "{what}");
    }

    let lexical = c
        .kv(oid(&c, ObjectType::KvLexical, ec), OpenMode::ReadWrite)
        .unwrap();
    assert!(matches!(lexical.keys(), Err(Error::Unsupported { .. })));
    let lexical = c
        .object(oid(&c, ObjectType::DkeyLexical, ec), OpenMode::ReadWrite)
        .unwrap();
    assert!(matches!(lexical.dkeys(), Err(Error::Unsupported { .. })));

    // Of a large batch each of the five shards is asked for a part only, so a
    // key can come from two of them in different calls.
    if pool.query().unwrap().nodes >= 5 {
        let class = ObjectClass::EC_4P1G1;
        let o = object_with_dkeys(&c, ObjectType::MultiHashed, class, &keys);
        // A buffer of one byte as well: the crate asks for one key then,
        // because libdaos cannot divide such a buffer between the shards.
        for size in sizes.into_iter().chain([Some((128, 1))]) {
            let what = format!("{class:?} {size:?}");
            let repeats = check_listing(&what, list(&o, size), &keys);
            println!("{what}: {repeats} repeats");
        }
        // Keys that fit the limit of the buffer, but not the part of a shard
        // in the first request (192), or in any (128).
        let long: Vec<Vec<u8>> = (0..5).map(|i| vec![b'a' + i; 100]).collect();
        let o = object_with_dkeys(&c, ObjectType::MultiHashed, class, &long);
        for limit in [192, 128] {
            let it = o.dkeys().unwrap().batch_size(128, 128);
            let got = it.max_key_buffer(limit).map(Result::unwrap).collect();
            check_listing(&format!("{class:?} limit {limit}"), got, &long);
        }
    } else {
        println!("EC_4P1G1: left out, it needs 5 engines");
    }
    assert_eq!(leaked(), start);
}

/// libdaos keeps memory for an unfinished dkey listing of an erasure-code
/// object, and none for one of a replicated object: shown by a listing that
/// is dropped when the container is closed, which cannot free it.
fn multi_engine_ec_listing_attaches_memory() {
    let (_pool, tc, c) = ec_listing_setup();
    let keys = numbered_keys(0, 1000);
    let mut c = Some(c);
    for (class, want) in [(ObjectClass::EC_2P1G1, 1), (ObjectClass::RP_2G1, 0)] {
        let open = c.take().unwrap_or_else(|| tc.open());
        let o = object_with_dkeys(&open, ObjectType::MultiHashed, class, &keys);
        let mut it = o.dkeys().unwrap();
        read_one_batch(&mut it, keys.len());
        let start = leaked();
        open.close(T).unwrap();
        drop(it);
        println!("{class:?}: {} left", leaked() - start);
        assert_eq!(leaked() - start, want, "{class:?}");
    }
    // Akeys: a full group asks one shard. Printed only.
    let open = tc.open();
    let class = ObjectClass::EC_2P1G1;
    let o = open
        .object(
            oid(&open, ObjectType::MultiHashed, class),
            OpenMode::ReadWrite,
        )
        .unwrap();
    for_each_key(&keys[..300], |k| o.put_single(None, b"d", k, b"v").unwrap());
    let mut it = o.akeys(b"d").unwrap();
    read_one_batch(&mut it, 300);
    let start = leaked();
    open.close(T).unwrap();
    drop(it);
    println!("akeys of {class:?}: {} left", leaked() - start);
}

/// Resident memory of the process in KiB.
fn vm_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.trim().strip_suffix("kB"))
        .and_then(|v| v.trim().parse().ok())
        .expect("VmRSS")
}

/// Listings dropped after one batch free their memory: 300 of them would
/// leave about 60 MiB. A few may be counted after 2 seconds or more.
fn multi_engine_ec_listing_drop_drains() {
    let (_pool, _tc, c) = ec_listing_setup();
    let keys = numbered_keys(0, 1000);
    let o = object_with_dkeys(&c, ObjectType::MultiHashed, ObjectClass::EC_2P1G1, &keys);
    // The number of drops counted after 2 seconds or more.
    let rounds = |n: usize| {
        let late = |_: &usize| {
            let mut it = o.dkeys().unwrap();
            read_one_batch(&mut it, keys.len());
            !drop_runs_out(it)
        };
        (0..n).filter(late).count()
    };
    // What the library allocates once is there before the first reading.
    rounds(20);
    let before = vm_rss_kib();
    let t0 = Instant::now();
    let late = rounds(300);
    let after = vm_rss_kib();
    println!(
        "300 rounds in {:.2}s, {late} counted late, VmRSS {before} KiB before, {after} KiB after",
        t0.elapsed().as_secs_f64()
    );
    assert!(late <= 15, "{late} of 300 drops were counted");
    assert!(after.saturating_sub(before) < 16 << 10);
}

/// A listing with more keys than the drop lists: the drop leaves its memory
/// and counts it, `finish` runs to the end.
fn multi_engine_ec_listing_budget() {
    let (_pool, _tc, c) = ec_listing_setup();
    let keys = numbered_keys(0, 9000);
    let o = object_with_dkeys(&c, ObjectType::MultiHashed, ObjectClass::EC_2P1G1, &keys);
    let start = leaked();
    let mut it = o.dkeys().unwrap();
    read_one_batch(&mut it, keys.len());
    let t0 = Instant::now();
    drop(it);
    println!("drop: {:.3}s", t0.elapsed().as_secs_f64());
    assert_eq!(leaked() - start, 1);
    let mut it = o.dkeys().unwrap();
    read_one_batch(&mut it, keys.len());
    let t0 = Instant::now();
    it.finish().unwrap();
    println!("finish: {:.3}s", t0.elapsed().as_secs_f64());
    assert_eq!(leaked() - start, 1);
    let got = o.dkeys().unwrap().map(Result::unwrap).collect();
    check_listing("9,000 keys", got, &keys);
    assert_eq!(leaked() - start, 1);
}

/// With two groups the memory is freed at the end of the first one, which a
/// drop reaches although the whole listing has more calls than it makes.
fn multi_engine_ec_listing_groups() {
    let (_e, pool) = setup();
    require_engines(&pool, 3, "EC_2P1G2");
    let have = targets(&pool);
    if have < 6 {
        skip(&format!("EC_2P1G2 needs 6 targets, the pool has {have}"));
    }
    let (_tc, c) = open_for_ec_listing(rank_level_container(&pool));
    let class = ObjectClass::from_name("EC_2P1G2").unwrap();
    let keys = numbered_keys(0, 9000);
    let o = object_with_dkeys(&c, ObjectType::MultiHashed, class, &keys);
    assert_eq!(o.id().geometry().unwrap().groups, 2);
    one_drop_runs_out(|| {
        let mut it = o.dkeys().unwrap();
        read_one_batch(&mut it, keys.len());
        it
    });
}

/// A key that fills the buffer exactly is listed, and the listing ends.
fn multi_engine_ec_listing_exact_fit() {
    let (_pool, _tc, c) = ec_listing_setup();
    let start = leaked();
    let keys = [vec![b'k'; 64], vec![b'l'; 64]];
    for class in [ObjectClass::EC_2P1G1, ObjectClass::RP_2G1] {
        for n in [1, 2] {
            let o = object_with_dkeys(&c, ObjectType::MultiHashed, class, &keys[..n]);
            let it = o.dkeys().unwrap().batch_size(4, 64);
            let got = it.map(Result::unwrap).collect();
            let what = format!("{class:?}, {n} keys of 64 bytes");
            assert_eq!(check_listing(&what, got, &keys[..n]), 0);
        }
    }
    assert_eq!(leaked(), start);
}

/// Listings in a transaction are run out by the drop as well, and the
/// transaction goes on.
fn multi_engine_ec_listing_in_transaction() {
    let (_pool, _tc, c) = ec_listing_setup();
    let keys = numbered_keys(0, 1000);
    let o = object_with_dkeys(&c, ObjectType::MultiHashed, ObjectClass::EC_2P1G1, &keys);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    one_drop_runs_out(|| one_batch_in(&o, &tx, keys.len()));
    o.put_single(Some(&tx), b"in-tx", b"a", b"v").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(
        o.get_single_vec(None, b"in-tx", b"a").unwrap().as_deref(),
        Some(&b"v"[..])
    );

    // A snapshot: the drop lists the keys of now, twice as many.
    let snapshot = c.create_snapshot().unwrap();
    for_each_key(&numbered_keys(1000, 1000), |k| {
        o.put_single(None, k, b"a", b"v").unwrap()
    });
    let tx = c.snapshot_tx(snapshot.epoch).unwrap();
    one_drop_runs_out(|| one_batch_in(&o, &tx, keys.len()));
    let start = leaked();
    let mut want = keys.clone();
    want.push(b"in-tx".to_vec());
    let got = o.dkeys_in(&tx).unwrap().map(Result::unwrap).collect();
    check_listing("through the snapshot", got, &want);
    tx.close().unwrap();
    assert_eq!(leaked(), start);
}

/// Both directory listings of a directory of an erasure-code class: complete,
/// run out by a drop, and counted when the mount is closed first. The
/// directory is made by a C program, since the crate makes none.
fn multi_engine_ec_directory_listing() {
    const FILES: usize = 2000;
    let (e, pool) = setup();
    require_engines(&pool, 3, "a directory of EC_2P1G1");
    let program = build_ec_dir().unwrap_or_else(|reason| skip_ec_listing(&reason));
    let (tc, c) = open_for_ec_listing(TestCont::create(
        &pool,
        "",
        ContainerCreate::new()
            .layout(Layout::Posix)
            .redundancy_factor(1)
            .redundancy_level(RedundancyLevel::Rank),
    ));
    let mut command = std::process::Command::new(&program);
    command.args([&e.pool, &tc.label, "ec"]).args(&e.sys);
    let made = command.output().unwrap();
    assert!(
        made.status.success(),
        "{}: {}",
        made.status,
        String::from_utf8_lossy(&made.stderr)
    );
    let dfs = c.mount_dfs().unwrap();
    let layout = dfs.layout("/ec").unwrap();
    println!("/ec: {layout:?}");
    assert_eq!(layout.object_class, ObjectClass::EC_2P1G1);
    let names: Vec<Vec<u8>> = (0..FILES).map(|i| format!("f{i:04}").into()).collect();
    for_each_key(&names, |n| {
        let path = format!("/ec/{}", std::str::from_utf8(n).unwrap());
        dfs.write(&path, b"").unwrap()
    });
    let start = leaked();
    let got = dfs
        .read_dir("/ec")
        .unwrap()
        .map(|e| e.unwrap().name_bytes().to_vec())
        .collect();
    assert_eq!(check_listing("read_dir", got, &names), 0);
    let got = dfs
        .read_dir_plus("/ec")
        .unwrap()
        .map(|e| {
            let (entry, md) = e.unwrap();
            assert!(md.is_file() && md.len() == 0);
            entry.name_bytes().to_vec()
        })
        .collect();
    assert_eq!(check_listing("read_dir_plus", got, &names), 0);
    assert_eq!(leaked(), start);
    // One batch, then a drop.
    one_drop_runs_out(|| {
        let mut listing = dfs.read_dir("/ec").unwrap();
        listing.next().unwrap().unwrap();
        listing
    });
    one_drop_runs_out(|| {
        let mut listing = dfs.read_dir_plus("/ec").unwrap();
        listing.next().unwrap().unwrap();
        listing
    });
    // One batch, then the end of the mount.
    let mut names_only = dfs.read_dir("/ec").unwrap();
    names_only.next().unwrap().unwrap();
    let mut with_metadata = dfs.read_dir_plus("/ec").unwrap();
    with_metadata.next().unwrap().unwrap();
    let start = leaked();
    dfs.close(T).unwrap();
    drop(names_only);
    assert_eq!(leaked() - start, 1);
    drop(with_metadata);
    assert_eq!(leaked() - start, 2);
    c.close(T).unwrap();
}

/// `rd_fac` 1 at rank level (2 engines).
fn multi_engine_container_redundancy_rank() {
    let (_e, pool) = setup();
    require_engines(&pool, 2, "rd_fac 1 at rank level");
    container_redundancy(&pool, 1, RedundancyLevel::Rank);
}

/// `rd_fac` 2 at node level: 3 engines on 3 different nodes. The engine
/// count does not show the node count, so the case runs only when
/// `RUST_DAOS_TEST_NODES` says the system has at least 3 nodes.
fn multi_engine_container_redundancy_node() {
    let nodes: u32 = std::env::var("RUST_DAOS_TEST_NODES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    if nodes < 3 {
        skip(&format!(
            "rd_fac 2 at node level needs 3 nodes, RUST_DAOS_TEST_NODES is {nodes}"
        ));
    }
    let (_e, pool) = setup();
    require_engines(&pool, 3, "rd_fac 2 at node level");
    container_redundancy(&pool, 2, RedundancyLevel::Node);
}

fn container_redundancy(pool: &Pool, rf: u8, level: RedundancyLevel) {
    let tc = TestCont::create(
        pool,
        &format!("-rf{rf}"),
        ContainerCreate::new()
            .redundancy_factor(rf)
            .redundancy_level(level),
    );
    let c = tc.open();
    let p = c.properties().unwrap();
    assert_eq!(p.redundancy_factor, Some(u64::from(rf)));
    let id = c
        .generate_oid(
            1,
            0,
            ObjectType::MultiHashed,
            ObjectClass::UNKNOWN,
            ClassHints::default(),
        )
        .unwrap();
    println!(
        "rf {rf} at {level:?}: default class {:?}",
        id.class().name()
    );
}

// ---------------------------------------------------------------------------
// Event queues (feature `eq`)

#[cfg(feature = "eq")]
fn eq_done<T: std::fmt::Debug, B>(op: daos::eq::Op<T, B>) -> daos::eq::Done<T, B> {
    match op.wait(T) {
        daos::eq::Waited::Done(d) => d,
        other => panic!("{other:?}"),
    }
}

/// The checks that every case with queues makes, as in `real_daos`.
#[cfg(feature = "eq")]
mod eq_checks {
    use super::*;
    use daos::eq::{Eq, EqOptions, EqStats};
    use std::path::PathBuf;

    /// The client log of the case, when `RUST_DAOS_EQ_LOG_DIR` is set.
    fn log_file() -> Option<PathBuf> {
        let dir = std::env::var_os("RUST_DAOS_EQ_LOG_DIR")?;
        let case = std::env::var("RUST_DAOS_CASE").unwrap_or_default();
        Some(PathBuf::from(dir).join(format!("{case}-{}.log", std::process::id())))
    }

    /// The counts of the process when a case began.
    pub(crate) struct Start {
        queues_open: usize,
        queues_leaked: u64,
    }

    /// Before the runtime starts: a client log of this case alone at level
    /// WARN. Then init and connect, and the check that every symbol of the
    /// library was found.
    pub(crate) fn start() -> (Env, Pool, Start) {
        if let Some(log) = log_file() {
            std::env::set_var("D_LOG_FILE", &log);
            std::env::set_var("D_LOG_MASK", "WARN");
        }
        let (e, pool) = setup();
        let info = daos::library_info().unwrap();
        assert!(
            info.missing_symbols.is_empty(),
            "missing symbols: {:?}",
            info.missing_symbols
        );
        let s = daos::stats();
        let st = Start {
            queues_open: s.queues_open,
            queues_leaked: s.queues_leaked,
        };
        (e, pool, st)
    }

    /// Make a queue and print which context it got, from what the client
    /// log gained during `Eq::new`: "shared" when the warning of the
    /// fallback to the global context was added, "own" when it was not,
    /// "unknown" without a log to read.
    pub(crate) fn queue(name: &str, o: &EqOptions) -> Eq {
        let log = log_file();
        let before = log
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map(|m| m.len() as usize);
        let q = Eq::new(o).unwrap_or_else(|e| panic!("{name}: Eq::new: {e}"));
        let ctx = match (&log, before) {
            (Some(p), Some(b)) => match std::fs::read(p) {
                Ok(t) if t.len() >= b => {
                    let added = String::from_utf8_lossy(&t[b..]);
                    if added.contains("Failed to create CART context") {
                        "shared"
                    } else {
                        "own"
                    }
                }
                _ => "unknown",
            },
            _ => "unknown",
        };
        println!("{name}: context: {ctx}");
        q
    }

    /// The checks at the end of every queue, then its close. `submitted`:
    /// the submits that were given an event; `failed`: those of them that
    /// the case makes fail.
    pub(crate) fn end_queue(name: &str, q: &Eq, submitted: u64, failed: u64) -> EqStats {
        let t0 = Instant::now();
        while q.in_flight() > 0 && t0.elapsed() < T {
            thread::sleep(Duration::from_millis(1));
        }
        let s = q.stats();
        println!("{name}: {s:?}");
        println!(
            "{name}: claimed_at_submit {}, tests_beside_poll {}",
            s.claimed_at_submit, s.tests_beside_poll
        );
        assert_eq!(s.submitted, submitted, "{name}: submitted");
        assert_eq!(s.submitted, s.completed + s.failed, "{name}: reaped");
        assert_eq!(s.failed, failed, "{name}: failed");
        assert_eq!(s.poll_errors, 0, "{name}: poll_errors");
        assert_eq!(s.event_test_errors, 0, "{name}: event_test_errors");
        assert_eq!(s.fini_errors, 0, "{name}: fini_errors");
        assert_eq!(s.stuck, 0, "{name}: stuck");
        assert_eq!(q.in_flight(), 0, "{name}: in_flight");
        assert_eq!(q.abandoned(), 0, "{name}: abandoned");
        q.close(T).unwrap_or_else(|e| panic!("{name}: close: {e}"));
        s
    }

    /// Operations of the stress parts (`RUST_DAOS_EQ_OPS`, 2,000 by default,
    /// at least 4).
    pub(crate) fn ops() -> usize {
        let n = std::env::var("RUST_DAOS_EQ_OPS")
            .ok()
            .map(|v| {
                v.parse()
                    .unwrap_or_else(|_| panic!("RUST_DAOS_EQ_OPS is no number: {v:?}"))
            })
            .unwrap_or(2000);
        assert!(n >= 4, "RUST_DAOS_EQ_OPS must be at least 4, not {n}");
        n
    }

    /// Wait at most `T` until no deferred work is left, then check that
    /// none of it failed since `errors0` was read.
    pub(crate) fn deferred_done(errors0: u64) {
        let t0 = Instant::now();
        while daos::stats().deferred_pending > 0 {
            assert!(t0.elapsed() < T, "deferred work still pending");
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(daos::stats().deferred_release_errors, errors0);
    }

    /// After every queue of the case was closed.
    pub(crate) fn end(st: &Start) {
        let s = daos::stats();
        assert_eq!(s.queues_open, st.queues_open, "queues_open");
        assert_eq!(s.queues_leaked, st.queues_leaked, "queues_leaked");
    }
}

/// Byte arrays and arrays of 8-byte cells of class `S1` and `SX` through
/// queues of both reapers, in batches of 1, 64 and 256 operations submitted
/// before the first wait. Operations may complete while a batch is
/// submitted, so the batch size is not a measured number of operations in
/// flight. Each write must succeed; each read of a batch gives the result
/// and the buffer of the blocking read of the same range, and the bytes
/// read are the pattern written. A read past the end gives the result and
/// the buffer of the blocking read of the same range; for a byte array its
/// counters cover the whole length, and an array of 8-byte cells has none.
/// A length that is no multiple of
/// the cell is refused, and a write through a read-only handle resolves to the error
/// the blocking write gives on that handle. Each queue prints its context
/// and its statistics and ends with the counter checks of every queue case;
/// the only failed operation is the read-only write.
#[cfg(feature = "eq")]
fn eq_array_io() {
    use daos::eq::{EqOptions, Reaper};
    use eq_checks::{end, end_queue, queue, start};

    const LEN: usize = 4096;
    let (_e, pool, st) = start();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let open = |id: ObjectId, cell: u64, mode: OpenMode| match id.object_type() {
        Some(ObjectType::Array) => c.array_open(id, mode).unwrap(),
        _ => c.array_open_with_attr(id, mode, cell, 1 << 20).unwrap(),
    };
    for class in [ObjectClass::S1, ObjectClass::SX] {
        for (ty, cell) in [(ObjectType::ArrayByte, 1u64), (ObjectType::Array, 8)] {
            let id = oid(&c, ty, class);
            let a = match ty {
                ObjectType::Array => c.array_create(id, cell, 1 << 20).unwrap(),
                _ => open(id, cell, OpenMode::ReadWrite),
            };
            println!("{ty:?}, cell {cell}, class {:?}", class.name());
            let per = LEN as u64 / cell;
            let mut next = 0u64;
            for reaper in [Reaper::Thread, Reaper::Caller] {
                let name = format!("{ty:?} {:?} {reaper:?}", class.name());
                let q = queue(&name, &EqOptions::new().reaper(reaper));
                let mut submitted = 0u64;
                for batch in [1usize, 64, 256] {
                    let first = next;
                    next += batch as u64;
                    let seed = |i: u64| (i % 251) as u8;
                    let writes: Vec<_> = (first..next)
                        .map(|i| {
                            q.array_write_at(&a, i * per, pattern(LEN, seed(i)))
                                .unwrap()
                        })
                        .collect();
                    submitted += writes.len() as u64;
                    for w in writes {
                        eq_done(w).result.unwrap();
                    }
                    let reads: Vec<_> = (first..next)
                        .map(|i| (i, q.array_read_at(&a, i * per, vec![0u8; LEN]).unwrap()))
                        .collect();
                    submitted += reads.len() as u64;
                    for (i, r) in reads {
                        let d = eq_done(r);
                        let mut twin = vec![0u8; LEN];
                        let blocking = a.read_at(None, i * per, &mut twin).unwrap();
                        assert_eq!(d.result.unwrap(), blocking);
                        assert_eq!(d.buf, twin);
                        assert!(d.buf == pattern(LEN, seed(i)));
                    }
                }
                // A read past the end: half of it is stored.
                let at = next * per - per / 2;
                let d = eq_done(q.array_read_at(&a, at, vec![0xEEu8; LEN]).unwrap());
                submitted += 1;
                let mut twin = vec![0xEEu8; LEN];
                let blocking = a.read_at(None, at, &mut twin).unwrap();
                let got = d.result.unwrap();
                assert_eq!(got, blocking);
                assert_eq!(d.buf, twin);
                println!("{reaper:?}: past the end {:?}", got.counts());
                if ty == ObjectType::ArrayByte {
                    let n = got.counts().unwrap();
                    assert_eq!(n.cells_read + n.short_read_cells, LEN as u64);
                } else {
                    assert_eq!(got.counts(), None);
                }
                end_queue(&name, &q, submitted, 0);
            }
            let name = format!("{ty:?} {:?} refusals", class.name());
            let q = queue(&name, &EqOptions::new());
            if cell > 1 {
                let r = q.array_write_at(&a, 0, vec![0u8; 12]).unwrap_err();
                assert!(
                    matches!(r.error, Error::InvalidArgument(_)),
                    "{:?}",
                    r.error
                );
                assert_eq!(r.buf.len(), 12);
            }
            // A write through a read-only handle.
            let ro = open(id, cell, OpenMode::ReadOnly);
            let twin = ro.write_at(None, 0, &pattern(LEN, 1)).unwrap_err();
            let e = eq_done(q.array_write_at(&ro, 0, pattern(LEN, 1)).unwrap())
                .result
                .unwrap_err();
            println!("read-only write: through the queue {e}, blocking {twin}");
            assert_eq!(e.der(), twin.der());
            assert_eq!(e.class(), twin.class());
            match (&e, &twin) {
                (Error::Daos { op: a, .. }, Error::Daos { op: b, .. }) => assert_eq!(a, b),
                _ => panic!("{e:?} {twin:?}"),
            }
            // The refused length is given no event; the read-only write
            // fails at completion.
            end_queue(&name, &q, 1, 1);
            drop(ro);
            a.close().unwrap();
        }
    }
    drop(c);
    end(&st);
}

/// Key-value calls through queues of both reapers on one object. A put,
/// whose value is compared with that of the same value put by the blocking
/// call under another key. Gets into a buffer that fits, one that is too
/// small and an empty one, on a present and on a missing key, each compared
/// with the blocking `get_into` in result and buffer. A remove of a present
/// and of a missing key, compared with the blocking remove in result. A put
/// of a 1 MiB value, checked by a get through the queue and a blocking get.
/// Each put gives back its buffer unchanged. Each queue prints its context
/// and its statistics and ends with the counter checks of every queue case:
/// 13 operations given an event, of which 2 fail as meant (the present key
/// read into 10 bytes and into an empty buffer, `BufferTooSmall`), and the
/// remove of the missing key if the blocking remove fails on it.
#[cfg(feature = "eq")]
fn eq_kv_io() {
    use daos::eq::{EqOptions, Reaper};
    use eq_checks::{end, end_queue, queue, start};

    let (_e, pool, st) = start();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let kv = c
        .kv(
            oid(&c, ObjectType::KvHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let same = |what: &str, a: String, b: String| {
        println!("{what}: through the queue {a}, blocking {b}");
        assert_eq!(a, b, "{what}");
    };
    for reaper in [Reaper::Thread, Reaper::Caller] {
        let name = format!("kv {reaper:?}");
        let q = queue(&name, &EqOptions::new().reaper(reaper));
        let mut submitted = 0u64;
        let value = pattern(100, 3);
        let d = eq_done(q.kv_put(&kv, "a", value.clone()).unwrap());
        submitted += 1;
        d.result.unwrap();
        assert_eq!(d.buf, value);
        kv.put(None, "b", &value).unwrap();
        assert_eq!(kv.get(None, "a").unwrap(), kv.get(None, "b").unwrap());
        for key in ["a", "missing"] {
            for len in [128usize, 100, 10, 0] {
                let d = eq_done(q.kv_get(&kv, key, vec![0xEEu8; len]).unwrap());
                submitted += 1;
                // The two failures the case means: a present key read into
                // 10 bytes and into an empty buffer.
                let meant = match (key, len) {
                    ("a", 10 | 0) => matches!(
                        d.result,
                        Err(Error::BufferTooSmall {
                            op: "daos_kv_get",
                            ..
                        })
                    ),
                    ("a", _) => matches!(d.result, Ok(Some(100))),
                    _ => matches!(d.result, Ok(None)),
                };
                assert!(meant, "{reaper:?} get {key} into {len}: {:?}", d.result);
                let mut twin = vec![0xEEu8; len];
                let blocking = kv.get_into(None, key, &mut twin);
                same(
                    &format!("{reaper:?} get {key} into {len}"),
                    format!("{:?}", d.result),
                    format!("{blocking:?}"),
                );
                assert_eq!(d.buf, twin);
            }
        }
        let mut failed = 2;
        for key in ["a", "missing"] {
            let queued = eq_done(q.kv_remove(&kv, key).unwrap()).result;
            submitted += 1;
            let blocking = kv.remove(None, if key == "a" { "b" } else { key });
            if key == "a" {
                assert!(queued.is_ok(), "{reaper:?} remove a: {queued:?}");
            } else {
                // Whatever DAOS gives for a missing key, as the blocking call.
                failed += u64::from(blocking.is_err());
            }
            same(
                &format!("{reaper:?} remove {key}"),
                format!("{queued:?}"),
                format!("{blocking:?}"),
            );
        }
        assert_eq!(kv.get(None, "a").unwrap(), None);
        let big = pattern(1 << 20, 7);
        let d = eq_done(q.kv_put(&kv, "big", big.clone()).unwrap());
        submitted += 1;
        d.result.unwrap();
        assert!(d.buf == big);
        let d = eq_done(q.kv_get(&kv, "big", vec![0u8; 1 << 20]).unwrap());
        submitted += 1;
        assert_eq!(d.result.unwrap(), Some(1 << 20));
        assert!(d.buf == big);
        assert_eq!(kv.get(None, "big").unwrap().as_deref(), Some(&big[..]));
        kv.remove(None, "big").unwrap();
        assert_eq!(submitted, 13);
        end_queue(&name, &q, submitted, failed);
    }
    drop(kv);
    drop(c);
    end(&st);
}

/// Single values of a `MultiHashed` and a `DkeyUint64` object of class
/// `S1` through queues of both reapers. Per object: an update through the
/// queue, whose value is compared with that of the same value put by the
/// blocking call under another akey; fetches into a buffer that fits, one
/// that is too small and an empty one, on a present and on a missing akey,
/// each compared with the blocking `get_single` in result and buffer; an
/// update of a 1 MiB value, checked by a fetch through the queue and a
/// blocking read. Each reaper mode writes values of its own seeds, and each
/// stored value is compared with that mode's value, so data the other mode
/// stored cannot pass. Each update gives back its buffer unchanged. A dkey
/// of 7 bytes on the integer-dkey object is refused before the queue is
/// asked, with its buffer. Each queue prints its context and its statistics and
/// ends with the counter checks of every queue case: 22 operations given an
/// event, of which 4 fail as meant (on each object the present akey read
/// into 10 bytes and into an empty buffer, `BufferTooSmall`).
#[cfg(feature = "eq")]
fn eq_single_value_io() {
    use daos::eq::{EqOptions, Reaper};
    use eq_checks::{end, end_queue, queue, start};

    let (_e, pool, st) = start();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let hashed = c
        .object(
            oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let int = c
        .object(
            oid(&c, ObjectType::DkeyUint64, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let same = |what: &str, a: String, b: String| {
        println!("{what}: through the queue {a}, blocking {b}");
        assert_eq!(a, b, "{what}");
    };
    // Each reaper mode writes values of its own seeds, so that a value
    // the other mode stored cannot pass for its own.
    for (reaper, seed) in [(Reaper::Thread, 5u8), (Reaper::Caller, 50)] {
        let name = format!("single {reaper:?}");
        let q = queue(&name, &EqOptions::new().reaper(reaper));
        let mut submitted = 0u64;
        for (what, o, dkey) in [
            ("hashed", &hashed, b"dkey".to_vec()),
            ("int", &int, u64_key(11).to_vec()),
        ] {
            let value = pattern(100, seed);
            let d = eq_done(q.update_single(o, &dkey, b"a", value.clone()).unwrap());
            submitted += 1;
            d.result.unwrap();
            assert_eq!(d.buf, value);
            o.put_single(None, &dkey, b"b", &value).unwrap();
            assert_eq!(
                o.get_single_vec(None, &dkey, b"a").unwrap(),
                o.get_single_vec(None, &dkey, b"b").unwrap()
            );
            assert_eq!(
                o.get_single_vec(None, &dkey, b"a").unwrap(),
                Some(value.clone())
            );
            for akey in [&b"a"[..], b"missing"] {
                for len in [128usize, 100, 10, 0] {
                    let d = eq_done(q.fetch_single(o, &dkey, akey, vec![0xEEu8; len]).unwrap());
                    submitted += 1;
                    let tag = format!("{reaper:?} {what} fetch {akey:?} into {len}");
                    // The two failures the case means per object: the
                    // present akey read into 10 bytes and into an empty
                    // buffer, with the exact size.
                    let meant = match (akey, len) {
                        (b"a", 10 | 0) => matches!(
                            d.result,
                            Err(Error::BufferTooSmall {
                                op: "daos_obj_fetch",
                                needed: 100,
                                ..
                            })
                        ),
                        (b"a", _) => matches!(d.result, Ok(Some(100))),
                        _ => matches!(d.result, Ok(None)),
                    };
                    assert!(meant, "{tag}: {:?}", d.result);
                    let mut twin = vec![0xEEu8; len];
                    let blocking = o.get_single(None, &dkey, akey, &mut twin);
                    same(&tag, format!("{:?}", d.result), format!("{blocking:?}"));
                    assert_eq!(d.buf, twin, "{tag}");
                }
            }
            let big = pattern(1 << 20, seed + 1);
            let d = eq_done(q.update_single(o, &dkey, b"big", big.clone()).unwrap());
            submitted += 1;
            d.result.unwrap();
            assert!(d.buf == big);
            let d = eq_done(
                q.fetch_single(o, &dkey, b"big", vec![0u8; 1 << 20])
                    .unwrap(),
            );
            submitted += 1;
            assert_eq!(d.result.unwrap(), Some(1 << 20));
            assert!(d.buf == big);
            assert_eq!(
                o.get_single_vec(None, &dkey, b"big").unwrap().as_deref(),
                Some(&big[..])
            );
        }
        let rejected = q.stats().rejected;
        let r = match q.update_single(&int, &[1u8; 7], b"a", vec![1u8; 4]) {
            Err(r) => r,
            Ok(_) => panic!("{reaper:?}: a dkey of 7 bytes was submitted"),
        };
        assert!(
            matches!(r.error, Error::InvalidArgument(_)),
            "{:?}",
            r.error
        );
        assert_eq!(r.buf, vec![1u8; 4]);
        assert_eq!(q.stats().rejected, rejected + 1);
        assert_eq!(submitted, 22);
        end_queue(&name, &q, submitted, 4);
    }
    drop((hashed, int));
    drop(c);
    end(&st);
}

/// 32 array writes and 32 key-value puts through one caller-mode queue,
/// then every other clone of the array and the KV handles is dropped and
/// both are closed. Nothing polls between the submits and the closes, so
/// an operation whose result was not published at its submit still holds
/// its handle at the close. Every operation completes with its right result
/// and gives its buffer back; the values are read back through new handles.
/// The deferred work is done within `T` (60 s) with no new release error,
/// and the close of the case's container is `Ok`. That close shows only
/// that nothing kept the container busy: it closes the handles that are
/// left itself, so it is no proof that the helper closed them (the mock
/// cases show that). When every operation of a handle was already done at
/// its close, the late path was not taken: the case finishes its checks
/// and its cleanup and is then skipped with that reason, not passed.
#[cfg(feature = "eq")]
fn eq_object_handles_close_late() {
    use daos::eq::{EqOptions, Reaper};
    use eq_checks::{deferred_done, end, end_queue, queue, start};

    const LEN: usize = 64 << 10;
    let (_e, pool, st) = start();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let aid = oid(&c, ObjectType::ArrayByte, ObjectClass::S1);
    let kid = oid(&c, ObjectType::KvHashed, ObjectClass::S1);
    let a = c
        .array_open_with_attr(aid, OpenMode::ReadWrite, 1, 1 << 20)
        .unwrap();
    let kv = c.kv(kid, OpenMode::ReadWrite).unwrap();
    let (a2, kv2) = (a.clone(), kv.clone());
    let q = queue("close late", &EqOptions::new().reaper(Reaper::Caller));
    let errors0 = daos::stats().deferred_release_errors;
    let writes: Vec<_> = (0..32u64)
        .map(|i| {
            let v = pattern(LEN, i as u8);
            (
                i,
                v.clone(),
                q.array_write_at(&a, i * LEN as u64, v).unwrap(),
            )
        })
        .collect();
    let puts: Vec<_> = (0..32u64)
        .map(|i| {
            let v = pattern(LEN, 100 + i as u8);
            (i, v.clone(), q.kv_put(&kv, &format!("k{i}"), v).unwrap())
        })
        .collect();
    drop((a2, kv2));
    // Read without a poll: only a completion claimed at a submit is done.
    let open_writes = writes.iter().filter(|w| !w.2.is_done()).count();
    a.close().unwrap();
    let open_puts = puts.iter().filter(|p| !p.2.is_done()).count();
    kv.close().unwrap();
    println!("unfinished at the close: array {open_writes} of 32, KV {open_puts} of 32");
    for (i, v, op) in writes {
        let d = eq_done(op);
        d.result.unwrap_or_else(|e| panic!("write {i}: {e}"));
        assert!(d.buf == v, "write {i}");
    }
    for (i, v, op) in puts {
        let d = eq_done(op);
        d.result.unwrap_or_else(|e| panic!("put {i}: {e}"));
        assert!(d.buf == v, "put {i}");
    }
    end_queue("close late", &q, 64, 0);
    deferred_done(errors0);
    let a = c
        .array_open_with_attr(aid, OpenMode::ReadOnly, 1, 1 << 20)
        .unwrap();
    let kv = c.kv(kid, OpenMode::ReadOnly).unwrap();
    for i in 0..32u64 {
        let mut b = vec![0u8; LEN];
        a.read_at(None, i * LEN as u64, &mut b).unwrap();
        assert!(b == pattern(LEN, i as u8), "array at {i}");
        assert!(
            kv.get(None, &format!("k{i}")).unwrap().unwrap() == pattern(LEN, 100 + i as u8),
            "k{i}"
        );
    }
    drop((a, kv));
    c.close(T).unwrap();
    end(&st);
    if open_writes == 0 || open_puts == 0 {
        // A skip ends the process: the container goes first.
        drop(c);
        drop(tc);
        skip(&format!(
            "no late close was observed (unfinished at the close: array {open_writes}, KV {open_puts})"
        ));
    }
}

/// 64 array writes of 1 MiB through a caller-mode queue, then, with no
/// poll in between, `Container::close(Duration::ZERO)`: `Ok`, or `Busy`
/// with `async_in_flight` above 0 (without a poll no lease of an operation
/// can be given back before the close counts them). After `Busy` the
/// container and the array still work: a blocking read of 16 bytes wholly
/// past the end reads nothing, and once the write of the first MiB has
/// completed and its bytes were read back, another pattern is written over
/// that MiB through the queue, so the case stores 64 MiB at most. Every
/// write completes; a later close is `Ok`, and the bytes are read back
/// through a new open.
#[cfg(feature = "eq")]
fn eq_container_close_while_busy() {
    use daos::eq::{EqOptions, Reaper};
    use eq_checks::{deferred_done, end, end_queue, queue, start};

    const M: usize = 1 << 20;
    let (_e, pool, st) = start();
    let tc = TestCont::create(&pool, "", ContainerCreate::new());
    let c = tc.open();
    let aid = oid(&c, ObjectType::ArrayByte, ObjectClass::S1);
    let a = c
        .array_open_with_attr(aid, OpenMode::ReadWrite, 1, 1 << 20)
        .unwrap();
    let q = queue(
        "container close while busy",
        &EqOptions::new().reaper(Reaper::Caller),
    );
    let errors0 = daos::stats().deferred_release_errors;
    // The MiB and the seed of each write.
    let mut ops: Vec<_> = (0..64u64)
        .map(|i| {
            let op = q
                .array_write_at(&a, i * M as u64, pattern(M, i as u8))
                .unwrap();
            (i, i as u8, op)
        })
        .collect();
    let mut submitted = 64;
    // The seed each MiB holds at the end.
    let mut stored: Vec<u8> = (0..64u8).collect();
    let busy = match c.close(Duration::ZERO) {
        Ok(()) => {
            println!("close(0): Ok");
            false
        }
        Err(Error::Busy {
            async_in_flight, ..
        }) => {
            println!("close(0): Busy with async_in_flight {async_in_flight}");
            assert!(async_in_flight > 0);
            assert!(!c.is_closed());
            // Wholly past the end of the array, whatever has been stored.
            let mut b = vec![0xEEu8; 16];
            let got = a.read_at(None, 64 * M as u64, &mut b).unwrap();
            let n = got.counts().expect("the counters of a byte array");
            assert_eq!((n.cells_read, n.short_read_cells), (0, 16));
            assert_eq!(b, vec![0xEEu8; 16]);
            // The first MiB: its write completes, its bytes are read back,
            // then another pattern goes over it.
            let (_, seed, op) = ops.remove(0);
            let d = eq_done(op);
            d.result.unwrap_or_else(|e| panic!("write 0: {e}"));
            assert!(d.buf == pattern(M, seed), "write 0");
            let mut back = vec![0u8; M];
            a.read_at(None, 0, &mut back).unwrap();
            assert!(back == pattern(M, seed), "MiB 0 before the second write");
            ops.push((0, 200, q.array_write_at(&a, 0, pattern(M, 200)).unwrap()));
            stored[0] = 200;
            submitted += 1;
            true
        }
        Err(e) => panic!("close(0): {e}"),
    };
    for (i, seed, op) in ops {
        let d = eq_done(op);
        d.result
            .unwrap_or_else(|e| panic!("write at MiB {i}, seed {seed}: {e}"));
        assert!(d.buf == pattern(M, seed), "write at MiB {i}, seed {seed}");
    }
    end_queue("container close while busy", &q, submitted, 0);
    deferred_done(errors0);
    if busy {
        drop(a);
        c.close(T).unwrap();
    }
    assert!(c.is_closed());
    let c = tc.open();
    let a = c
        .array_open_with_attr(aid, OpenMode::ReadOnly, 1, 1 << 20)
        .unwrap();
    let mut b = vec![0u8; M];
    for (i, seed) in stored.iter().enumerate() {
        a.read_at(None, (i * M) as u64, &mut b).unwrap();
        assert!(b == pattern(M, *seed), "array at {i} MiB");
    }
    drop(a);
    c.close(T).unwrap();
    end(&st);
}

/// One group of kinds of `eq_mixed_kinds_stress`.
#[cfg(feature = "eq")]
#[derive(Clone, Copy, Debug)]
enum Group {
    File,
    Array,
    Kv,
    Single,
}

/// Ranges (4 KiB places, keys) one thread of `eq_mixed_kinds_stress`
/// stores at most: 2 queues x 4 threads x 1,024 x 4 KiB is 32 MiB, inside
/// the 64 MiB a case may store, whatever `RUST_DAOS_EQ_OPS` is.
#[cfg(feature = "eq")]
const MIXED_RANGES: usize = 1024;

/// Writes one thread of `eq_mixed_kinds_stress` makes at most: 2 queues x
/// 4 threads x 8,192 x 4 KiB is 256 MiB, the most a case may write,
/// whatever `RUST_DAOS_EQ_OPS` is. The other operations are reads.
#[cfg(feature = "eq")]
const MIXED_WRITES: usize = 8192;

/// Queued checks of `mixed_group`, oldest first.
#[cfg(feature = "eq")]
type Ring = std::collections::VecDeque<Box<dyn FnOnce()>>;

/// Queue `f` and run the oldest check once 16 are queued, so that at most
/// 16 operations are in flight.
#[cfg(feature = "eq")]
fn ring_push(ring: &mut Ring, f: Box<dyn FnOnce()>) {
    ring.push_back(f);
    if ring.len() >= 16 {
        ring.pop_front().unwrap()();
    }
}

/// Run every queued check, so that every operation submitted so far has
/// completed.
#[cfg(feature = "eq")]
fn ring_drain(ring: &mut Ring) {
    while let Some(f) = ring.pop_front() {
        f();
    }
}

/// The work of one thread of `eq_mixed_kinds_stress`: `n` operations of
/// `group` through `q`, at most 16 in flight, each result checked.
/// `min(n / 2, MIXED_WRITES)` are writes; write `i` goes to range
/// `i % MIXED_RANGES` with values of `seed` and `i`. The writes go in
/// passes of at most `MIXED_RANGES`, one write per range; after every write
/// of a pass completed, each range of the pass is read back and compared
/// with the value of that pass, and those reads complete before the next
/// pass writes over the ranges. So a write that stored nothing is seen even
/// when a later pass writes over its range. The reads left over read the
/// ranges again, each expecting the last value written to it.
#[cfg(feature = "eq")]
#[allow(clippy::too_many_arguments)]
fn mixed_group(
    group: Group,
    q: &daos::eq::Eq,
    file: &daos::File,
    a: &daos::Array,
    kv: &daos::Kv,
    o: &daos::obj::Object,
    n: usize,
    seed: u8,
) {
    const LEN: usize = 4096;
    let val = move |i: usize| pattern(LEN, seed ^ (i % 251) as u8);
    let at = |r: usize| (r * LEN) as u64;
    let key = move |r: usize| format!("{seed}-{r}");
    let writes = (n / 2).min(MIXED_WRITES);
    let ranges = writes.min(MIXED_RANGES);
    // The last write of range `r`.
    let last = |r: usize| r + (writes - 1 - r) / MIXED_RANGES * MIXED_RANGES;
    // Submit write `i` to range `i % MIXED_RANGES`.
    let write = |i: usize| -> Box<dyn FnOnce()> {
        let r = i % MIXED_RANGES;
        let v = val(i);
        let check = move |res: Result<(), Error>, b: Vec<u8>, what: &str| {
            res.unwrap_or_else(|e| panic!("{group:?} {what} {i}: {e}"));
            assert!(b == v, "{group:?} {what} {i}");
        };
        match group {
            Group::File => {
                let op = q.write_at(file, val(i), at(r)).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    check(d.result, d.buf, "write");
                })
            }
            Group::Array => {
                let op = q.array_write_at(a, at(r), val(i)).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    check(d.result, d.buf, "write");
                })
            }
            Group::Kv => {
                let op = q.kv_put(kv, &key(r), val(i)).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    check(d.result, d.buf, "put");
                })
            }
            Group::Single => {
                let op = q.update_single(o, key(r).as_bytes(), b"a", val(i)).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    check(d.result, d.buf, "update");
                })
            }
        }
    };
    // Submit a read of range `i % MIXED_RANGES` that expects the value of
    // write `i`.
    let read = |i: usize| -> Box<dyn FnOnce()> {
        let r = i % MIXED_RANGES;
        let v = val(i);
        match group {
            Group::File => {
                let op = q.read_at(file, vec![0u8; LEN], at(r)).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    assert_eq!(d.result.unwrap(), LEN, "{group:?} read {i}");
                    assert!(d.buf == v, "{group:?} read {i}");
                })
            }
            Group::Array => {
                let op = q.array_read_at(a, at(r), vec![0u8; LEN]).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    let n = d.result.unwrap().counts().unwrap();
                    assert_eq!(n.cells_read, LEN as u64, "{group:?} read {i}");
                    assert_eq!(n.short_read_cells, 0, "{group:?} read {i}");
                    assert!(d.buf == v, "{group:?} read {i}");
                })
            }
            Group::Kv => {
                let op = q.kv_get(kv, &key(r), vec![0u8; LEN]).unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    assert_eq!(d.result.unwrap(), Some(LEN), "{group:?} get {i}");
                    assert!(d.buf == v, "{group:?} get {i}");
                })
            }
            Group::Single => {
                let op = q
                    .fetch_single(o, key(r).as_bytes(), b"a", vec![0u8; LEN])
                    .unwrap();
                Box::new(move || {
                    let d = eq_done(op);
                    assert_eq!(d.result.unwrap(), Some(LEN), "{group:?} fetch {i}");
                    assert!(d.buf == v, "{group:?} fetch {i}");
                })
            }
        }
    };
    let mut ring = Ring::new();
    let mut from = 0;
    while from < writes {
        let to = (from + MIXED_RANGES).min(writes);
        for i in from..to {
            ring_push(&mut ring, write(i));
        }
        // Every write of the pass is done before its ranges are read.
        ring_drain(&mut ring);
        for i in from..to {
            ring_push(&mut ring, read(i));
        }
        // Every read of the pass is done before the next pass writes.
        ring_drain(&mut ring);
        from = to;
    }
    for k in 0..n - 2 * writes {
        ring_push(&mut ring, read(last(k % ranges)));
    }
    ring_drain(&mut ring);
}

/// Four threads, one per group of kinds (file, array, KV, single value),
/// each `max(2, RUST_DAOS_EQ_OPS / 4)` operations on one thread-mode queue,
/// and the same on one caller-mode queue with a fifth thread polling. The
/// objects and the file are in one POSIX container; each queue has values
/// of its own seed, and each thread stores at most [`MIXED_RANGES`] ranges
/// of 4 KiB and makes at most [`MIXED_WRITES`] writes. Every result is
/// checked, and each queue ends with the counter checks of every queue
/// case.
#[cfg(feature = "eq")]
fn eq_mixed_kinds_stress() {
    use daos::eq::{EqOptions, Reaper};
    use eq_checks::{end, end_queue, ops, queue, start};

    let (_e, pool, st) = start();
    let tc = TestCont::create(&pool, "", ContainerCreate::new().layout(Layout::Posix));
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    // Each thread writes at least once before it reads.
    let per = (ops() / 4).max(2);
    for (reaper, seed) in [(Reaper::Thread, 7u8), (Reaper::Caller, 70)] {
        let name = format!("mixed {reaper:?}");
        let q = queue(&name, &EqOptions::new().reaper(reaper));
        let file = Arc::new(dfs.create(&format!("/mixed-{seed}")).unwrap());
        let a = Arc::new(
            c.array_open_with_attr(
                oid(&c, ObjectType::ArrayByte, ObjectClass::S1),
                OpenMode::ReadWrite,
                1,
                1 << 20,
            )
            .unwrap(),
        );
        let kv = Arc::new(
            c.kv(
                oid(&c, ObjectType::KvHashed, ObjectClass::S1),
                OpenMode::ReadWrite,
            )
            .unwrap(),
        );
        let o = Arc::new(
            c.object(
                oid(&c, ObjectType::MultiHashed, ObjectClass::S1),
                OpenMode::ReadWrite,
            )
            .unwrap(),
        );
        let stop = Arc::new(AtomicBool::new(false));
        let poller = (reaper == Reaper::Caller).then(|| {
            let (q, stop) = (q.clone(), stop.clone());
            thread::spawn(move || {
                let mut reaped = 0usize;
                while !stop.load(Ordering::SeqCst) {
                    reaped += q.poll(Duration::from_millis(1)).unwrap();
                }
                reaped
            })
        });
        let t0 = Instant::now();
        let workers: Vec<_> = [Group::File, Group::Array, Group::Kv, Group::Single]
            .into_iter()
            .map(|g| {
                let (q, file, a, kv, o) =
                    (q.clone(), file.clone(), a.clone(), kv.clone(), o.clone());
                thread::spawn(move || mixed_group(g, &q, &file, &a, &kv, &o, per, seed))
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::SeqCst);
        if let Some(p) = poller {
            println!("{name}: the polling thread reaped {}", p.join().unwrap());
        }
        println!(
            "{name}: 4 x {per} operations in {:.1}s",
            t0.elapsed().as_secs_f64()
        );
        end_queue(&name, &q, 4 * per as u64, 0);
        drop((a, kv, o));
        Arc::try_unwrap(file).unwrap().close().unwrap();
    }
    dfs.close(T).unwrap();
    c.close(T).unwrap();
    end(&st);
}

/// Lengths of the reads and writes through a queue on every class.
#[cfg(feature = "eq")]
const EQ_SIZES: [usize; 7] = [
    0,
    1,
    4096,
    (1 << 20) - 1,
    1 << 20,
    (1 << 20) + 1,
    (16 << 20) + 1,
];

/// Whether the pool has the `need` engines or targets of a class. Without
/// them the class is left out with a printed line, or the case fails under
/// `RUST_DAOS_REQUIRE_CLASSES=1`.
#[cfg(feature = "eq")]
fn wide_enough(name: &str, what: &str, need: u32, have: u32) -> bool {
    if have < need {
        println!("{name}: skipped, it needs {need} {what}, the pool has {have}");
        let required = std::env::var("RUST_DAOS_REQUIRE_CLASSES").is_ok_and(|v| v == "1");
        assert!(
            !required,
            "RUST_DAOS_REQUIRE_CLASSES=1, and {name} cannot run"
        );
    }
    have >= need
}

/// Files of `RP_2G1`, `RP_2GX`, `RP_3G1`, `EC_2P1G1`, `EC_2P1GX` and
/// `EC_4P1G1` written and read through a queue, in a container with `rd_fac`
/// 1 at rank level. Each length of `EQ_SIZES` is written 16 times at depth
/// 16 (the largest once), read back through the queue and by the blocking
/// read. The file must have the class asked for; for a `GX` class, whose
/// group count the library fills in, the same redundancy and shards per
/// group.
#[cfg(feature = "eq")]
fn multi_engine_eq_file_classes() {
    use daos::eq::EqOptions;
    use daos::OpenOptions;
    use eq_checks::{end, end_queue, queue, start};

    let (_e, pool, st) = start();
    let engines = pool.query().unwrap().nodes;
    let classes: Vec<_> = [
        ("RP_2G1", 2),
        ("RP_2GX", 2),
        ("RP_3G1", 3),
        ("EC_2P1G1", 3),
        ("EC_2P1GX", 3),
        ("EC_4P1G1", 5),
    ]
    .into_iter()
    .filter(|&(name, need)| wide_enough(name, "engines", need, engines))
    .collect();
    if classes.is_empty() {
        skip("the pool is too narrow for every class of the case");
    }
    let tc = TestCont::create(
        &pool,
        "-files",
        ContainerCreate::new()
            .layout(Layout::Posix)
            .redundancy_factor(1)
            .redundancy_level(RedundancyLevel::Rank),
    );
    let c = tc.open();
    let dfs = c.mount_dfs().unwrap();
    for (name, _) in classes {
        let class = ObjectClass::from_name(name).unwrap_or_else(|e| panic!("{name}: {e}"));
        let q = queue(name, &EqOptions::new());
        let mut submitted = 0u64;
        for len in EQ_SIZES {
            let path = format!("/{name}-{len}");
            let mut o = OpenOptions::new();
            o.read(true).write(true).create_new(true);
            let f = dfs.open_with(&path, o.object_class(class.id())).unwrap();
            let id = f.layout().unwrap().object_id;
            let geo = id.geometry().unwrap();
            println!("{name}: {len} bytes: found {:?}, {geo:?}", id.class());
            if name.ends_with("GX") {
                assert_eq!(id.class().redundancy(), class.redundancy(), "{name}");
                assert!(geo.groups >= 1, "{name}: {geo:?}");
            } else {
                assert_eq!(id.class(), class, "{name}");
            }
            let n = if len > 2 << 20 { 1u64 } else { 16 };
            // Ranges side by side: most of them begin inside a cell.
            let at = |i: u64| i * len as u64;
            let writes: Vec<_> = (0..n)
                .map(|i| q.write_at(&f, pattern(len, i as u8), at(i)).unwrap())
                .collect();
            for op in writes {
                eq_done(op)
                    .result
                    .unwrap_or_else(|e| panic!("{name}: write of {len}: {e}"));
            }
            let reads: Vec<_> = (0..n)
                .map(|i| q.read_at(&f, vec![0u8; len], at(i)).unwrap())
                .collect();
            submitted += if len > 0 { 2 * n } else { 0 };
            for (i, op) in reads.into_iter().enumerate() {
                let d = eq_done(op);
                let want = pattern(len, i as u8);
                assert_eq!(d.result.unwrap(), len, "{name}: read of {len}");
                assert!(d.buf == want, "{name}: read of {len}");
                let mut twin = vec![0u8; len];
                assert_eq!(f.read_at(&mut twin, at(i as u64)).unwrap(), len);
                assert!(twin == want, "{name}: blocking read of {len}");
            }
            assert_eq!(f.size().unwrap(), n * len as u64, "{name}: size");
            f.close().unwrap();
            dfs.remove_file(&path).unwrap();
        }
        end_queue(name, &q, submitted, 0);
    }
    dfs.close(T).unwrap();
    c.close(T).unwrap();
    end(&st);
}

/// Array, key-value and single-value round trips through a queue on `S1`,
/// `SX`, `S2`, `S6`, `RP_2G1`, `RP_2GX`, `RP_3G1`, `EC_2P1G1`, `EC_2P1GX` and
/// `EC_4P1G1`. A class is skipped with its reason when the pool has too
/// few targets (`S*`) or engines (the others); the case is skipped when
/// none can run, and prints the classes that ran. The redundant classes are in a
/// container with `rd_fac` 1 at rank level and an erasure-code cell of
/// 64 KiB, made only when one of them can run; for each EC class array writes of one cell minus 1, one cell and
/// one stripe plus 1 are read back through the queue and by the blocking
/// read.
#[cfg(feature = "eq")]
fn multi_engine_eq_object_classes() {
    use daos::eq::EqOptions;
    use eq_checks::{end, end_queue, queue, start};

    const CELL: usize = 1 << 16;
    let (_e, pool, st) = start();
    let info = pool.query().unwrap();
    let targets = info.targets - info.disabled_targets;
    let engines = info.nodes;
    println!("pool: {engines} engines, {targets} targets in use");
    // Name, what is counted, how many are needed, data cells of a stripe
    // for an EC class.
    let classes = [
        ("S1", "targets", 1u32, 0usize),
        ("SX", "targets", 1, 0),
        ("S2", "targets", 2, 0),
        ("S6", "targets", 6, 0),
        ("RP_2G1", "engines", 2, 0),
        ("RP_2GX", "engines", 2, 0),
        ("RP_3G1", "engines", 3, 0),
        ("EC_2P1G1", "engines", 3, 2),
        ("EC_2P1GX", "engines", 3, 2),
        ("EC_4P1G1", "engines", 5, 4),
    ];
    let classes: Vec<_> = classes
        .into_iter()
        .filter(|&(name, what, need, _)| {
            let have = if what == "targets" { targets } else { engines };
            wide_enough(name, what, need, have)
        })
        .collect();
    // Before any container is made: a skip ends the process.
    if classes.is_empty() {
        skip("the pool is too narrow for every class of the case");
    }
    // Each container only when a class of the list uses it: on a pool of
    // one engine the create of a container with `rd_fac` 1 at rank level
    // fails, since its root object needs two ranks.
    let plain_needed = classes.iter().any(|c| c.0.starts_with('S'));
    let rank_needed = classes.iter().any(|c| !c.0.starts_with('S'));
    let plain = plain_needed.then(|| TestCont::create(&pool, "-plain", ContainerCreate::new()));
    let redundant = rank_needed.then(|| {
        TestCont::create(
            &pool,
            "-rank",
            ContainerCreate::new()
                .redundancy_factor(1)
                .redundancy_level(RedundancyLevel::Rank)
                .ec_cell_size(CELL as u64),
        )
    });
    let pc = plain.as_ref().map(TestCont::open);
    let rc = redundant.as_ref().map(TestCont::open);
    let mut ran = Vec::new();
    for (name, _, _, data) in classes {
        let class = ObjectClass::from_name(name).unwrap_or_else(|e| panic!("{name}: {e}"));
        let c = if name.starts_with('S') { &pc } else { &rc };
        let c = c.as_ref().unwrap();
        let q = queue(name, &EqOptions::new());
        let mut submitted = 0u64;
        // Array: the lengths around 1 MiB and small ones, and for an EC class
        // the three lengths around a cell and a stripe. A length of zero
        // completes without an event.
        let a = c
            .array_open_with_attr(
                oid(c, ObjectType::ArrayByte, class),
                OpenMode::ReadWrite,
                1,
                1 << 20,
            )
            .unwrap();
        println!("{name} -> {:?}", a.id().class());
        let mut lens = EQ_SIZES.to_vec();
        if data > 0 {
            lens.extend([CELL - 1, CELL, data * CELL + 1]);
        }
        let mut at = 0u64;
        for (k, len) in lens.into_iter().enumerate() {
            let v = pattern(len, k as u8 + 1);
            let d = eq_done(q.array_write_at(&a, at, v.clone()).unwrap());
            d.result
                .unwrap_or_else(|e| panic!("{name}: write of {len}: {e}"));
            let d = eq_done(q.array_read_at(&a, at, vec![0u8; len]).unwrap());
            submitted += if len > 0 { 2 } else { 0 };
            let got = d.result.unwrap();
            let mut twin = vec![0u8; len];
            let blocking = a.read_at(None, at, &mut twin).unwrap();
            assert_eq!(got, blocking, "{name}: read of {len}");
            assert!(d.buf == v && twin == v, "{name}: read of {len}");
            // Each length starts at a multiple of 512 KiB, which is the
            // start of a stripe of both EC classes.
            at += (len as u64).div_ceil(8 * CELL as u64) * 8 * CELL as u64;
        }
        a.close().unwrap();
        // KV.
        let kv = c
            .kv(oid(c, ObjectType::KvHashed, class), OpenMode::ReadWrite)
            .unwrap();
        for len in [1usize, 4096, 1 << 20] {
            let v = pattern(len, 3);
            let key = format!("k{len}");
            eq_done(q.kv_put(&kv, &key, v.clone()).unwrap())
                .result
                .unwrap();
            let d = eq_done(q.kv_get(&kv, &key, vec![0u8; len]).unwrap());
            submitted += 2;
            assert_eq!(d.result.unwrap(), Some(len), "{name}: kv get");
            assert!(d.buf == v, "{name}: kv get");
            assert!(kv.get(None, &key).unwrap().unwrap() == v, "{name}: kv");
        }
        kv.close().unwrap();
        // Single value.
        let o = c
            .object(oid(c, ObjectType::MultiHashed, class), OpenMode::ReadWrite)
            .unwrap();
        for len in [1usize, 4096, 1 << 20] {
            let v = pattern(len, 4);
            let akey = format!("a{len}");
            let akey = akey.as_bytes();
            eq_done(q.update_single(&o, b"d", akey, v.clone()).unwrap())
                .result
                .unwrap();
            let d = eq_done(q.fetch_single(&o, b"d", akey, vec![0u8; len]).unwrap());
            submitted += 2;
            assert_eq!(d.result.unwrap(), Some(len), "{name}: fetch");
            assert!(d.buf == v, "{name}: fetch");
            assert!(
                o.get_single_vec(None, b"d", akey).unwrap().unwrap() == v,
                "{name}: single"
            );
        }
        o.close().unwrap();
        end_queue(name, &q, submitted, 0);
        ran.push(name);
    }
    println!("classes that ran: {ran:?}");
    drop((pc, rc));
    end(&st);
}

fn main() {
    let cases = [
        case("sweep_leftovers", sweep_leftovers),
        case("symbols", symbols),
        case("pool_query", pool_query),
        case("container_lifecycle", container_lifecycle),
        case(
            "first_objects_of_a_posix_container",
            first_objects_of_a_posix_container,
        ),
        Case {
            name: "balanced_container_mounts",
            run: balanced_container_mounts,
            env: &[("DFS_USE_DTX", None)],
        },
        case("helper_balanced_create_fails", helper_balanced_create_fails),
        case(
            "container_left_by_a_failed_create_is_removed",
            container_left_by_a_failed_create_is_removed,
        ),
        case(
            "posix_container_mount_and_objects",
            posix_container_mount_and_objects,
        ),
        case(
            "the_look_for_space_leaves_an_entry_alone",
            the_look_for_space_leaves_an_entry_alone,
        ),
        case("shared_connection_handles", shared_connection_handles),
        case("objects", objects),
        case("update_conditions", update_conditions),
        case("conditions_on_replaced_keys", conditions_on_replaced_keys),
        case(
            "dkey_conditions_in_a_transaction",
            dkey_conditions_in_a_transaction,
        ),
        case(
            "a_key_with_the_other_kind_of_value_exists",
            a_key_with_the_other_kind_of_value_exists,
        ),
        case(
            "handles_after_a_forced_destroy",
            handles_after_a_forced_destroy,
        ),
        case("evicted_handles_do_not_count", evicted_handles_do_not_count),
        case(
            "updates_that_the_servers_refuse",
            updates_that_the_servers_refuse,
        ),
        case("an_array_is_created_once", an_array_is_created_once),
        case("one_value_for_a_dkey", one_value_for_a_dkey),
        case("concurrent_inserts", concurrent_inserts),
        case("enumeration", enumeration),
        case("integer_keys_and_types", integer_keys_and_types),
        case(
            "key_queries_that_find_nothing",
            key_queries_that_find_nothing,
        ),
        case("record_extent_of_a_byte_akey", record_extent_of_a_byte_akey),
        case(
            "multi_engine_largest_dkey_of_one_replicated_group",
            multi_engine_largest_dkey_of_one_replicated_group,
        ),
        case(
            "multi_engine_record_extent_on_erasure_code",
            multi_engine_record_extent_on_erasure_code,
        ),
        case(
            "multi_engine_update_conditions_on_erasure_code",
            multi_engine_update_conditions_on_erasure_code,
        ),
        case(
            "helper_dkey_query_of_a_wide_object",
            helper_dkey_query_of_a_wide_object,
        ),
        case(
            "multi_engine_key_query_merge_of_the_library",
            multi_engine_key_query_merge_of_the_library,
        ),
        case("kv_and_arrays", kv_and_arrays),
        case("multi_range_array_calls", multi_range_array_calls),
        case("conditional_punch", conditional_punch),
        case("transactions", transactions),
        case("other_writes_after_a_commit", other_writes_after_a_commit),
        case("other_writes_before_a_commit", other_writes_before_a_commit),
        case("threads_and_close", threads_and_close),
        case("container_close_with_dfs_io", container_close_with_dfs_io),
        Case {
            name: "mr_stress_objects_launcher_disabled",
            run: mr_stress_objects,
            env: &[("CRT_MRC_ENABLE", Some("0"))],
        },
        Case {
            name: "mr_stress_objects_default_env",
            run: mr_stress_objects,
            env: &[("CRT_MRC_ENABLE", None)],
        },
        case("container_hints", container_hints),
        case(
            "array_set_size_one_past_chunk_start",
            array_set_size_one_past_chunk_start,
        ),
        case(
            "multi_engine_directory_ec_defaults",
            multi_engine_directory_ec_defaults,
        ),
        case("stale_handle", stale_handle),
        case("defaults_record", defaults_record),
        case("multi_engine_rp2_objects", multi_engine_rp2_objects),
        case("multi_engine_rp3_objects", multi_engine_rp3_objects),
        case(
            "multi_engine_ec_objects_ec_2p1",
            multi_engine_ec_objects_ec_2p1,
        ),
        case(
            "multi_engine_ec_objects_ec_4p1",
            multi_engine_ec_objects_ec_4p1,
        ),
        case(
            "multi_engine_ec_listing_complete",
            multi_engine_ec_listing_complete,
        ),
        case(
            "multi_engine_ec_listing_attaches_memory",
            multi_engine_ec_listing_attaches_memory,
        ),
        case(
            "multi_engine_ec_listing_drop_drains",
            multi_engine_ec_listing_drop_drains,
        ),
        case(
            "multi_engine_ec_listing_budget",
            multi_engine_ec_listing_budget,
        ),
        case(
            "multi_engine_ec_listing_groups",
            multi_engine_ec_listing_groups,
        ),
        case(
            "multi_engine_ec_listing_exact_fit",
            multi_engine_ec_listing_exact_fit,
        ),
        case(
            "multi_engine_ec_listing_in_transaction",
            multi_engine_ec_listing_in_transaction,
        ),
        case(
            "multi_engine_ec_directory_listing",
            multi_engine_ec_directory_listing,
        ),
        case(
            "multi_engine_container_redundancy_rank",
            multi_engine_container_redundancy_rank,
        ),
        case(
            "multi_engine_container_redundancy_node",
            multi_engine_container_redundancy_node,
        ),
    ];
    #[cfg(feature = "eq")]
    let cases = {
        let mut cases = Vec::from(cases);
        cases.push(case("eq_array_io", eq_array_io));
        cases.push(case("eq_kv_io", eq_kv_io));
        cases.push(case("eq_single_value_io", eq_single_value_io));
        cases.push(case(
            "eq_object_handles_close_late",
            eq_object_handles_close_late,
        ));
        cases.push(case(
            "eq_container_close_while_busy",
            eq_container_close_while_busy,
        ));
        cases.push(case("eq_mixed_kinds_stress", eq_mixed_kinds_stress));
        cases.push(case(
            "multi_engine_eq_object_classes",
            multi_engine_eq_object_classes,
        ));
        cases.push(case(
            "multi_engine_eq_file_classes",
            multi_engine_eq_file_classes,
        ));
        cases
    };
    run_main(&cases, Vec::new);
}
