use super::*;
use orch_proto::handshake::{Caller, CallerKind, SessionMode};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::sync::mpsc;
use std::time::Duration;
use tempfile::TempDir;

fn config(cwd: &Path) -> ClientConfig {
    ClientConfig {
        cwd: cwd.into(),
        project_root: None,
        socket: None,
        test_socket_root: None,
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
        agent_context: false,
    }
}

fn scratch() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().canonicalize().unwrap();
    (dir, base)
}

/// A directory with `.orchestry/` and, when given, a pointer of these bytes.
fn project(root: &Path, pointer: Option<&[u8]>) -> PathBuf {
    fs::create_dir_all(root.join(".orchestry")).unwrap();
    fs::set_permissions(root.join(".orchestry"), fs::Permissions::from_mode(0o700)).unwrap();
    if let Some(bytes) = pointer {
        fs::write(root.join(POINTER_FILE), bytes).unwrap();
    }
    root.to_path_buf()
}

fn found(config: &ClientConfig) -> (PathBuf, String) {
    let selection = resolve(config).unwrap();
    (selection.project.root, selection.id)
}

#[track_caller]
fn refused(config: &ClientConfig, expected: &Path) {
    let error = resolve(config).unwrap_err();
    assert_eq!(error.exit_code(), 2, "{error}");
    assert_eq!(error.hint(), None);
    let PointerError::Refused { path, .. } = &error else {
        panic!("not a refusal: {error:?}");
    };
    assert_eq!(path, expected);
    let shown = escape_controls(&expected.to_string_lossy());
    assert!(error.to_string().contains(&shown), "{error}");
}

#[track_caller]
fn not_initialized(config: &ClientConfig) {
    let error = resolve(config).unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert_eq!(error.hint(), None);
    assert!(
        matches!(
            &error,
            PointerError::Client(ClientError::Connection(NoDaemon::NotInitialized))
        ),
        "{error:?}"
    );
}

#[track_caller]
fn unimported(config: &ClientConfig, expected: &Path) {
    let error = resolve(config).unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert_eq!(error.hint(), Some("orch import --dry-run"));
    let PointerError::Unimported { root } = &error else {
        panic!("not the import refusal: {error:?}");
    };
    assert_eq!(root, expected);
}

#[test]
fn the_nearest_pointer_wins_over_a_farther_one() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let inner = project(&outer.join("inner"), Some(b"prj_inner\n"));
    let deep = inner.join("a/b");
    fs::create_dir_all(&deep).unwrap();

    assert_eq!(found(&config(&deep)), (inner.clone(), "prj_inner".into()));
    assert_eq!(found(&config(&inner)), (inner, "prj_inner".into()));
    assert_eq!(found(&config(&outer)), (outer, "prj_outer".into()));
}

#[test]
fn the_selection_pins_the_identity_of_the_state_directory() {
    let (_dir, base) = scratch();
    let root = project(&base.join("p"), Some(b"prj_1\n"));
    let alias = base.join("alias");
    symlink(&root, &alias).unwrap();

    let selection = resolve(&config(&alias)).unwrap();
    let state = fs::metadata(root.join(".orchestry")).unwrap();
    assert_eq!(selection.project.root, root);
    assert_eq!(selection.project.id.dev, state.dev());
    assert_eq!(selection.project.id.ino, state.ino());
    assert_eq!(selection.socket, None);
}

#[test]
fn an_explicit_root_wins_over_the_working_directory_and_never_falls_back() {
    let (_dir, base) = scratch();
    let here = project(&base.join("here"), Some(b"prj_here\n"));
    let named = project(&base.join("named"), Some(b"prj_named\n"));
    let without = project(&base.join("without"), None);

    let mut cfg = config(&here);
    cfg.project_root = Some(named.clone());
    assert_eq!(found(&cfg), (named.clone(), "prj_named".into()));

    // No ancestor walk from an explicit root either.
    let below = named.join("sub");
    fs::create_dir(&below).unwrap();
    for bad in [
        without,
        below,
        base.join("missing"),
        named.join(POINTER_FILE),
    ] {
        cfg.project_root = Some(bad);
        not_initialized(&cfg);
    }
}

#[test]
fn an_explicit_socket_picks_the_endpoint_and_not_the_project() {
    let (_dir, base) = scratch();
    let here = project(&base.join("here"), Some(b"prj_here\n"));
    let named = project(&base.join("named"), Some(b"prj_named\n"));
    // Never dialled here: it need not exist.
    let socket = PathBuf::from("/nonexistent/orch.sock");

    let mut cfg = config(&here);
    cfg.socket = Some(socket.clone());
    let selection = resolve(&cfg).unwrap();
    assert_eq!(selection.id, "prj_here");
    assert_eq!(selection.socket.as_ref(), Some(&socket));

    cfg.project_root = Some(named);
    let selection = resolve(&cfg).unwrap();
    assert_eq!(selection.id, "prj_named");
    assert_eq!(selection.socket, Some(socket));

    // A socket does not stand in for a project.
    cfg.cwd = base.clone();
    cfg.project_root = None;
    not_initialized(&cfg);
}

#[test]
fn an_unusable_explicit_socket_is_refused() {
    let (_dir, base) = scratch();
    let root = project(&base.join("p"), Some(b"prj_1\n"));
    let long = format!("/{}", "s".repeat(100));
    for socket in ["relative.sock", "", long.as_str()] {
        let mut cfg = config(&root);
        cfg.socket = Some(socket.into());
        assert_eq!(resolve(&cfg).unwrap_err().exit_code(), 2, "{socket:?}");
    }
    let mut cfg = config(&root);
    cfg.socket = Some("/nonexistent/orch.sock".into());
    cfg.test_socket_root = Some(base);
    assert_eq!(resolve(&cfg).unwrap_err().exit_code(), 2);
}

/// 1.0's start contract: `ORCH_SOCKET` may name a parent that does not exist
/// yet, the daemon creates it private. A dial still needs the parent, and the
/// shape rules and the test root hold for a start too.
#[test]
fn a_start_may_name_a_socket_parent_that_does_not_exist_yet() {
    let (_dir, base) = scratch();
    let root = project(&base.join("p"), Some(b"prj_1\n"));
    let mut cfg = config(&root);
    let fresh = base.join("fresh/orch.sock");
    cfg.socket = Some(fresh.clone());
    cfg.test_socket_root = Some(base.clone());
    assert_eq!(resolve(&cfg).unwrap_err().exit_code(), 2, "a dial");
    let selection = resolve_for_start(&cfg).unwrap();
    assert_eq!(selection.id, "prj_1");
    assert_eq!(selection.project.root, root);
    assert_eq!(selection.socket, Some(fresh));
    assert!(
        !base.join("fresh").exists(),
        "the selection creates nothing"
    );

    for socket in [
        PathBuf::from("/nonexistent/orch.sock"),
        base.join("../outside/orch.sock"),
        PathBuf::from("relative/orch.sock"),
        PathBuf::new(),
    ] {
        cfg.socket = Some(socket.clone());
        assert_eq!(
            resolve_for_start(&cfg).unwrap_err().exit_code(),
            2,
            "{}",
            socket.display()
        );
    }
    cfg.socket = None;
    assert_eq!(resolve_for_start(&cfg).unwrap().socket, None);
}

#[test]
fn every_id_of_the_alphabet_up_to_63_bytes_is_accepted() {
    let (_dir, base) = scratch();
    let longest = "a".repeat(63);
    for (name, id) in [
        ("one", "a"),
        ("alphabet", "AZaz09_-"),
        ("longest", longest.as_str()),
    ] {
        let root = project(&base.join(name), Some(format!("{id}\n").as_bytes()));
        assert_eq!(found(&config(&root)).1, id);
    }
}

#[test]
fn a_pointer_that_is_not_one_project_id_is_refused_and_stops_the_search() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let too_long = format!("{}\n", "a".repeat(64));
    let cases: [(&str, &[u8]); 14] = [
        ("empty", b""),
        ("newline-only", b"\n"),
        ("no-newline", b"prj_1"),
        ("two-lines", b"prj_1\nprj_2\n"),
        ("two-newlines", b"prj_1\n\n"),
        ("carriage-return", b"prj_1\r\n"),
        ("leading-space", b" prj_1\n"),
        ("traversal", b"../../x\n"),
        ("absolute", b"/etc/passwd\n"),
        ("separator", b"a/b\n"),
        ("dot", b"a.b\n"),
        ("nul", b"prj\0_1\n"),
        ("not-utf8", b"prj_\xff\n"),
        ("sixty-five-bytes", too_long.as_bytes()),
    ];
    for (name, bytes) in cases {
        let root = project(&outer.join(name), Some(bytes));
        refused(&config(&root), &root.join(POINTER_FILE));
        let mut cfg = config(&outer);
        cfg.project_root = Some(root.clone());
        refused(&cfg, &root.join(POINTER_FILE));
    }
}

#[test]
fn no_more_than_one_byte_past_the_longest_pointer_is_read() {
    let mut source = std::io::Cursor::new(vec![b'a'; 4096]);
    assert_eq!(read_bounded(&mut source).unwrap().len(), 65);
    assert_eq!(source.position(), 65);
}

#[test]
fn a_symbolic_link_is_refused_and_never_followed() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let target = base.join("target");
    fs::write(&target, "prj_canary\n").unwrap();
    for (name, to) in [
        ("to-a-valid-pointer", target.as_path()),
        ("dangling", Path::new("/nonexistent/pointer")),
        ("looping", Path::new(POINTER_FILE)),
        ("to-a-device", Path::new("/dev/null")),
    ] {
        let root = project(&outer.join(name), None);
        symlink(to, root.join(POINTER_FILE)).unwrap();
        refused(&config(&root), &root.join(POINTER_FILE));
    }
}

#[test]
fn a_special_entry_is_refused_without_blocking() {
    let (_dir, base) = scratch();
    let directory = project(&base.join("directory"), None);
    fs::create_dir(directory.join(POINTER_FILE)).unwrap();
    let fifo = project(&base.join("fifo"), None);
    nix::unistd::mkfifo(&fifo.join(POINTER_FILE), nix::sys::stat::Mode::S_IRWXU).unwrap();
    let socket = project(&base.join("socket"), None);
    let _listener = UnixListener::bind(socket.join(POINTER_FILE)).unwrap();

    let (done, finished) = mpsc::channel();
    let roots = [directory, fifo, socket];
    let worker = std::thread::spawn(move || {
        for root in roots {
            refused(&config(&root), &root.join(POINTER_FILE));
        }
        done.send(()).unwrap();
    });
    // Only a hang guard: a FIFO opened without O_NONBLOCK never returns.
    let outcome = finished.recv_timeout(Duration::from_secs(60));
    assert_ne!(outcome, Err(mpsc::RecvTimeoutError::Timeout), "blocked");
    worker.join().unwrap();
}

#[test]
fn a_pointer_that_cannot_be_opened_is_refused_and_not_absent() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let root = project(&outer.join("p"), Some(b"prj_1\n"));
    fs::set_permissions(root.join(POINTER_FILE), fs::Permissions::from_mode(0o000)).unwrap();
    // Root opens it anyway; the refusal is for everybody else.
    if !nix::unistd::geteuid().is_root() {
        refused(&config(&root), &root.join(POINTER_FILE));
    }
}

#[test]
fn a_hostile_file_name_is_printed_escaped() {
    let (_dir, base) = scratch();
    let root = project(&base.join("a\u{1b}[31m\nb"), Some(b"no\n\n"));
    let message = resolve(&config(&root)).unwrap_err().to_string();
    assert!(!message.contains(['\u{1b}', '\n']), "{message:?}");
}

#[test]
fn an_absent_pointer_and_no_state_is_not_initialized() {
    let (_dir, base) = scratch();
    let empty = base.join("empty");
    fs::create_dir(&empty).unwrap();
    not_initialized(&config(&empty));
    // What 1.1's `orch init` authors, and the global directory, are not 1.0
    // state: neither earns the import hint.
    let authored = project(&base.join("authored"), None);
    fs::create_dir(authored.join(".orchestry/workspaces")).unwrap();
    for file in [".gitignore", "workspace-exclude", "global.yml"] {
        fs::write(authored.join(".orchestry").join(file), "").unwrap();
    }
    not_initialized(&config(&authored));
}

// What `orch import` makes rows of, written out here so that an entry the lookup
// drops fails the tests.
const IMPORTED_DIRS: [&str; 8] = [
    "tasks",
    "agents",
    "goals",
    "teams",
    "messages",
    "context",
    "runs",
    "attachments",
];
const IMPORTED_FILES: [&str; 3] = ["config.yml", "state.json", "templates/default.md"];

/// Every state entry, with whether 1.0 has a directory there.
fn imported() -> impl Iterator<Item = (&'static str, bool)> {
    let dirs = IMPORTED_DIRS.into_iter().map(|name| (name, true));
    dirs.chain(IMPORTED_FILES.into_iter().map(|name| (name, false)))
}

/// `<root>/.orchestry/<name>`, a directory or an empty file, and its parents.
fn plant(root: &Path, name: &str, directory: bool) -> PathBuf {
    let path = root.join(".orchestry").join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    if directory {
        fs::create_dir(&path).unwrap();
    } else {
        fs::write(&path, "").unwrap();
    }
    path
}

#[test]
fn a_one_zero_state_without_a_pointer_gets_the_import_hint() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    // Each entry alone, and a state cut down to its agents and runs.
    let mut cases: Vec<Vec<(&str, bool)>> = imported().map(|entry| vec![entry]).collect();
    cases.push(vec![("agents/a.yml", false), ("runs/run_a.json", false)]);
    for (case, entries) in cases.into_iter().enumerate() {
        let root = project(&outer.join(format!("case-{case}")), None);
        for (name, directory) in entries {
            plant(&root, name, directory);
        }
        let below = root.join("src");
        fs::create_dir(&below).unwrap();
        // The farther pointer is another project and is never guessed.
        unimported(&config(&below), &root);
        let mut cfg = config(&outer);
        cfg.project_root = Some(root.clone());
        unimported(&cfg, &root);
    }
}

#[test]
fn what_1_1_the_peer_and_the_global_directory_keep_is_not_1_0_state() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let nearer = project(&outer.join("nearer"), None);
    for name in [
        "workspaces",
        "logs",
        "run",
        "remotes",
        "daemons",
        // `~/.orchestry/templates/` holds organisation templates, a directory each.
        "templates/my-org",
    ] {
        plant(&nearer, name, true);
    }
    for name in [
        ".gitignore",
        "workspace-exclude",
        "peer-id",
        "remotes.yml",
        "orchestry.lock",
        ".daemon-owner.lock",
        "daemon.json",
        "global.yml",
        "templates/.template.lock",
        "templates/my-org/org.yml",
        "tasks.bak",
    ] {
        plant(&nearer, name, false);
    }
    assert_eq!(found(&config(&nearer)), (outer, "prj_outer".into()));
    let mut cfg = config(&nearer);
    cfg.project_root = Some(nearer.clone());
    not_initialized(&cfg);
}

/// Refused whether the walk or an explicit root arrives there.
#[track_caller]
fn refused_either_way(outer: &Path, root: &Path, entry: &Path) {
    refused(&config(root), entry);
    let mut cfg = config(outer);
    cfg.project_root = Some(root.to_path_buf());
    refused(&cfg, entry);
}

#[test]
fn state_of_the_wrong_type_is_refused_and_stops_the_search() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    // A file where 1.0 has a directory and the other way round.
    let swapped = imported().map(|(name, directory)| (name, !directory));
    for (case, (name, directory)) in swapped.chain([("templates", false)]).enumerate() {
        let root = project(&outer.join(format!("case-{case}")), None);
        let entry = plant(&root, name, directory);
        refused_either_way(&outer, &root, &entry);
    }

    let fifo = project(&outer.join("fifo"), None);
    let entry = fifo.join(".orchestry/state.json");
    nix::unistd::mkfifo(&entry, nix::sys::stat::Mode::S_IRWXU).unwrap();
    refused_either_way(&outer, &fifo, &entry);

    // The state directory itself.
    let file = outer.join("state-is-a-file");
    fs::create_dir(&file).unwrap();
    fs::write(file.join(".orchestry"), "").unwrap();
    refused_either_way(&outer, &file, &file.join(".orchestry"));
}

#[test]
fn a_link_in_the_state_is_refused_and_never_followed() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    // A whole 1.0 state elsewhere, for the links to lead to.
    let elsewhere = project(&base.join("elsewhere"), None);
    for (name, directory) in imported() {
        plant(&elsewhere, name, directory);
    }
    let names = imported().map(|(name, _)| name).chain(["templates"]);
    for (case, name) in names.enumerate() {
        let root = project(&outer.join(format!("case-{case}")), None);
        let entry = root.join(".orchestry").join(name);
        fs::create_dir_all(entry.parent().unwrap()).unwrap();
        symlink(elsewhere.join(".orchestry").join(name), &entry).unwrap();
        refused_either_way(&outer, &root, &entry);
    }

    let dangling = project(&outer.join("dangling-entry"), None);
    let entry = dangling.join(".orchestry/tasks");
    symlink("/nonexistent/tasks", &entry).unwrap();
    refused_either_way(&outer, &dangling, &entry);

    // The state directory itself, whatever it leads to.
    let empty = base.join("empty");
    fs::create_dir(&empty).unwrap();
    for (name, to) in [
        ("to-a-state", elsewhere.join(".orchestry")),
        ("to-an-empty-directory", empty),
        ("to-nothing", PathBuf::from("/nonexistent/state")),
    ] {
        let root = outer.join(name);
        fs::create_dir(&root).unwrap();
        symlink(to, root.join(".orchestry")).unwrap();
        refused_either_way(&outer, &root, &root.join(".orchestry"));
    }
}

#[test]
fn any_markdown_template_alone_is_1_0_state() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    // Whatever `orch import` takes as a template: a name ending in `.md`.
    let names: [&[u8]; 4] = [b"t.md", b".hidden.md", b".md", b"not-utf8-\xff.md"];
    for (case, name) in names.into_iter().enumerate() {
        let root = project(&outer.join(format!("case-{case}")), None);
        // What is no state beside it does not hide it.
        plant(&root, "templates/my-org", true);
        plant(&root, "templates/notes.txt", false);
        let template = root.join(".orchestry/templates");
        fs::write(template.join(OsStr::from_bytes(name)), "").unwrap();
        unimported(&config(&root), &root);
        let mut cfg = config(&outer);
        cfg.project_root = Some(root.clone());
        unimported(&cfg, &root);
    }
}

#[test]
fn templates_without_a_markdown_file_are_not_1_0_state() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let empty = project(&outer.join("empty"), None);
    plant(&empty, "templates", true);
    assert_eq!(found(&config(&empty)).0, outer);

    let other = project(&outer.join("other"), None);
    for name in [
        "templates/t.MD",
        "templates/t.md.bak",
        "templates/md",
        // Only the directory's own entries are templates.
        "templates/my-org/agents/a.md",
    ] {
        plant(&other, name, false);
    }
    // Neither is an entry the importer reads, so neither is judged.
    let templates = other.join(".orchestry/templates");
    symlink("/nonexistent/notes", templates.join("link.txt")).unwrap();
    nix::unistd::mkfifo(&templates.join("pipe"), nix::sys::stat::Mode::S_IRWXU).unwrap();
    assert_eq!(found(&config(&other)).0, outer);
    let mut cfg = config(&outer);
    cfg.project_root = Some(other);
    not_initialized(&cfg);
}

#[test]
fn missing_listed_markdown_entry_is_refused() {
    let (_dir, templates) = scratch();
    let opened = fs::File::open(&templates).unwrap();
    let name = OsStr::new("t.md");
    // Supply the observation from enumeration directly so the lookup sees
    // ENOENT deterministically.
    let error = holds(
        opened.as_fd(),
        &templates,
        name,
        SFlag::S_IFREG,
        Presence::Listed,
    )
    .unwrap_err();
    assert_eq!(error.exit_code(), 2);
    assert!(matches!(
        error,
        PointerError::Refused { path, .. } if path == templates.join(name)
    ));
}

#[test]
fn unobserved_legacy_entries_can_be_absent() {
    let (_dir, state) = scratch();
    let opened = fs::File::open(&state).unwrap();
    for (name, kind) in LEGACY_STATE
        .into_iter()
        .chain([(LEGACY_TEMPLATES, SFlag::S_IFDIR)])
    {
        assert!(
            !holds(
                opened.as_fd(),
                &state,
                name.as_ref(),
                kind,
                Presence::Optional
            )
            .unwrap()
        );
    }
}

#[test]
fn a_markdown_template_that_is_not_a_regular_file_is_refused() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let file = base.join("file.md");
    fs::write(&file, "").unwrap();
    for kind in ["link", "dangling", "linked-dir", "dir", "fifo"] {
        let root = project(&outer.join(kind), None);
        let entry = plant(&root, "templates", true).join("t.md");
        match kind {
            "link" => symlink(&file, &entry).unwrap(),
            "dangling" => symlink("/nonexistent/t.md", &entry).unwrap(),
            "linked-dir" => symlink(&base, &entry).unwrap(),
            "dir" => fs::create_dir(&entry).unwrap(),
            _ => nix::unistd::mkfifo(&entry, nix::sys::stat::Mode::S_IRWXU).unwrap(),
        }
        refused_either_way(&outer, &root, &entry);
    }
}

#[test]
fn a_regular_template_does_not_hide_a_refused_one() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    // Both names and both creation orders: whichever way a filesystem orders a
    // listing, one case shows the regular file first.
    let cases = [("x.md", "y.md"), ("y.md", "x.md")]
        .into_iter()
        .flat_map(|names| [(names, false), (names, true)]);
    for (case, ((file, directory), file_first)) in cases.enumerate() {
        let root = project(&outer.join(format!("case-{case}")), None);
        let templates = plant(&root, "templates", true);
        let entry = templates.join(directory);
        if file_first {
            fs::write(templates.join(file), "").unwrap();
            fs::create_dir(&entry).unwrap();
        } else {
            fs::create_dir(&entry).unwrap();
            fs::write(templates.join(file), "").unwrap();
        }
        refused_either_way(&outer, &root, &entry);
    }
}

#[test]
fn a_templates_directory_that_cannot_be_read_is_refused() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let root = project(&outer.join("p"), None);
    let template = plant(&root, "templates/t.md", false);
    let templates = template.parent().unwrap();
    // Listed but not searched, and neither.
    for mode in [0o400, 0o000] {
        fs::set_permissions(templates, fs::Permissions::from_mode(mode)).unwrap();
        // Root reads it anyway; the refusal is for everybody else.
        if !nix::unistd::geteuid().is_root() {
            let entry = if mode == 0o400 { &template } else { templates };
            refused_either_way(&outer, &root, entry);
        }
    }
    fs::set_permissions(templates, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn a_templates_directory_too_large_to_look_through_is_refused() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let root = project(&outer.join("p"), None);
    let templates = plant(&root, "templates", true);
    for n in 0..1024 {
        fs::write(templates.join(format!("{n}.txt")), "").unwrap();
    }
    assert_eq!(found(&config(&root)).0, outer);
    fs::write(templates.join("one-more.txt"), "").unwrap();
    refused_either_way(&outer, &root, &templates);
}

#[test]
fn templates_are_listed_from_the_opened_directory_and_not_its_path() {
    let (_dir, base) = scratch();
    let templates = base.join("templates");
    fs::create_dir(&templates).unwrap();
    fs::write(templates.join("t.md"), "").unwrap();
    let opened = fs::File::open(&templates).unwrap();
    // Another directory takes the name after the open.
    fs::rename(&templates, base.join("moved")).unwrap();
    fs::create_dir(&templates).unwrap();
    assert!(holds_template(opened.as_fd(), &templates).unwrap());
}

#[test]
fn a_state_directory_that_cannot_be_read_is_refused_and_not_passed_over() {
    let (_dir, base) = scratch();
    let outer = project(&base.join("outer"), Some(b"prj_outer\n"));
    let root = project(&outer.join("p"), None);
    let state = root.join(".orchestry");
    fs::set_permissions(&state, fs::Permissions::from_mode(0o000)).unwrap();
    // Root reads it anyway; the refusal is for everybody else.
    if !nix::unistd::geteuid().is_root() {
        refused_either_way(&outer, &root, &state);
    }
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn an_imported_project_keeps_its_one_zero_files_and_resolves() {
    let (_dir, base) = scratch();
    let root = project(&base.join("p"), Some(b"prj_1\n"));
    fs::write(root.join(".orchestry/config.yml"), "").unwrap();
    assert_eq!(found(&config(&root)), (root, "prj_1".into()));
}

#[test]
fn a_pointer_without_a_usable_state_directory_is_not_resolved() {
    let (_dir, base) = scratch();
    let bare = base.join("bare");
    fs::create_dir(&bare).unwrap();
    fs::write(bare.join(POINTER_FILE), "prj_1\n").unwrap();
    not_initialized(&config(&bare));

    let shared = project(&base.join("shared"), Some(b"prj_1\n"));
    fs::set_permissions(shared.join(".orchestry"), fs::Permissions::from_mode(0o770)).unwrap();
    assert_eq!(resolve(&config(&shared)).unwrap_err().exit_code(), 2);
}

/// `<owner>/.orchestry/workspaces/<task>` carrying its own pointer, without the
/// `.orchestry/` that 1.0 strips from a checkout.
fn checkout(owner: &Path, task: &str, pointer: &[u8]) -> PathBuf {
    let root = owner.join(".orchestry/workspaces").join(task);
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join(POINTER_FILE), pointer).unwrap();
    root
}

#[test]
fn a_pointer_inside_a_workspace_resolves_to_the_owning_project() {
    let (_dir, base) = scratch();
    let owner = project(&base.join("p"), Some(b"prj_1\n"));
    let work = checkout(&owner, "tsk_1", b"prj_1\n");
    let below = work.join("src");
    fs::create_dir(&below).unwrap();
    assert_eq!(found(&config(&below)), (owner.clone(), "prj_1".into()));

    // A checkout of a checkout still belongs to the outermost owner.
    project(&work, None);
    let nested = checkout(&work, "tsk_2", b"prj_1\n");
    assert_eq!(found(&config(&nested)), (owner.clone(), "prj_1".into()));

    // A checkout without a pointer is found by the walk.
    let plain = owner.join(".orchestry/workspaces/tsk_3");
    fs::create_dir_all(plain.join(".orchestry")).unwrap();
    fs::write(plain.join(".orchestry/.gitignore"), "").unwrap();
    assert_eq!(found(&config(&plain)), (owner, "prj_1".into()));
}

#[test]
fn only_the_same_id_above_a_workspace_takes_over() {
    let (_dir, base) = scratch();
    let owner = project(&base.join("p"), Some(b"prj_1\n"));
    let other = checkout(&owner, "tsk_1", b"prj_2\n");
    project(&other, None);
    assert_eq!(found(&config(&other)), (other, "prj_2".into()));

    let elsewhere = project(&owner.join("vendor/copy"), Some(b"prj_1\n"));
    assert_eq!(found(&config(&elsewhere)), (elsewhere, "prj_1".into()));

    let unimported_owner = project(&base.join("q"), None);
    let work = checkout(&unimported_owner, "tsk_1", b"prj_1\n");
    project(&work, None);
    assert_eq!(found(&config(&work)), (work, "prj_1".into()));
}

#[test]
fn an_explicit_root_is_taken_as_named_even_inside_a_workspace() {
    let (_dir, base) = scratch();
    let owner = project(&base.join("p"), Some(b"prj_1\n"));
    let work = checkout(&owner, "tsk_1", b"prj_1\n");
    project(&work, None);
    let mut cfg = config(&owner);
    cfg.project_root = Some(work.clone());
    assert_eq!(found(&cfg).0, work);
}

#[test]
fn an_invalid_pointer_above_a_workspace_is_refused() {
    let (_dir, base) = scratch();
    let owner = project(&base.join("p"), Some(b"not an id\n"));
    let work = checkout(&owner, "tsk_1", b"prj_1\n");
    refused(&config(&work), &owner.join(POINTER_FILE));
}

/// Mode, inode, both change times and the bytes.
type Entry = (u32, u64, (i64, i64), (i64, i64), Vec<u8>);

/// Everything a write, a create, a rename or a mode change would move.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
    let mut seen = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        let bytes = if meta.is_dir() {
            pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            Vec::new()
        } else if meta.is_symlink() {
            fs::read_link(&path)
                .unwrap()
                .into_os_string()
                .into_encoded_bytes()
        } else if meta.is_file() {
            fs::read(&path).unwrap()
        } else {
            Vec::new()
        };
        let state = (
            meta.mode(),
            meta.ino(),
            (meta.mtime(), meta.mtime_nsec()),
            (meta.ctime(), meta.ctime_nsec()),
            bytes,
        );
        seen.insert(path, state);
    }
    seen
}

#[test]
fn resolution_writes_nothing() {
    let (_dir, base) = scratch();
    let good = project(&base.join("good"), Some(b"prj_1\n"));
    let work = checkout(&good, "tsk_1", b"prj_1\n");
    let bad = project(&base.join("bad"), Some(b"../x\n"));
    let linked = project(&base.join("linked"), None);
    symlink(good.join(POINTER_FILE), linked.join(POINTER_FILE)).unwrap();
    let legacy = project(&base.join("legacy"), None);
    fs::write(legacy.join(".orchestry/state.json"), "{}").unwrap();
    let empty = base.join("empty");
    fs::create_dir(&empty).unwrap();

    let before = snapshot(&base);
    for cwd in [&good, &work, &bad, &linked, &legacy, &empty] {
        let _ = resolve(&config(cwd));
        let mut cfg = config(&empty);
        cfg.project_root = Some(cwd.clone());
        cfg.socket = Some(base.join("orch.sock"));
        let _ = resolve(&cfg);
    }
    assert_eq!(snapshot(&base), before);
}
