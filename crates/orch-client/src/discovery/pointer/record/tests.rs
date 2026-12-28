use super::*;
use std::ffi::OsStr;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{PermissionsExt, symlink};
use tempfile::TempDir;

const ID: &str = "prj_test1";
/// The SHA-256 of [`ID`], fixed so that the reader cannot agree with itself.
const RECORD: &str = "9fa0423cd44dfbc56bc5b71dea05c66fb0f1f2f0d884eed107e15cfdbce760c7";

/// A data home, its record of [`ID`] and the data directory the record names,
/// in the layout and modes `orch-infra` writes.
struct Fixture {
    _dir: TempDir,
    base: PathBuf,
    home: PathBuf,
    record: PathBuf,
    data: PathBuf,
}

fn mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set the mode");
}

fn private(path: &Path) {
    fs::create_dir(path).expect("make a directory");
    mode(path, 0o700);
}

fn line(path: &Path) -> Vec<u8> {
    let mut bytes = path.as_os_str().as_bytes().to_vec();
    bytes.push(b'\n');
    bytes
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let base = dir.path().canonicalize().expect("its own path");
    let home = base.join("daemons");
    private(&home);
    private(&home.join("projects"));
    let data = base.join("data");
    private(&data);
    let record = home.join("projects").join(RECORD);
    fs::write(&record, line(&data)).expect("write the record");
    mode(&record, 0o600);
    Fixture {
        _dir: dir,
        base,
        home,
        record,
        data,
    }
}

impl Fixture {
    fn holds(&self, bytes: &[u8]) {
        fs::write(&self.record, bytes).expect("rewrite the record");
    }

    #[track_caller]
    fn found(&self) -> PathBuf {
        locate(None, &self.home, ID).expect("a location").data
    }

    #[track_caller]
    fn refused(&self, reason: &str) {
        refusal(locate(None, &self.home, ID), &self.record, reason);
    }
}

#[track_caller]
fn refusal(result: Result<Location, PointerError>, named: &Path, expected: &str) {
    let error = result.expect_err("a refusal");
    assert_eq!(error.exit_code(), 2, "{error}");
    assert_eq!(error.hint(), None);
    let PointerError::Refused { path, reason } = &error else {
        panic!("not a refusal: {error:?}");
    };
    assert_eq!((path.as_path(), *reason), (named, expected));
}

#[test]
fn the_record_names_the_data_directory_and_run_is_below_it() {
    let f = fixture();
    let location = locate(None, &f.home, ID).expect("a location");
    assert_eq!(location.data, f.data);
    assert_eq!(location.run, f.data.join("run"));
    assert!(!location.run.exists(), "the reader created run/");
}

#[test]
fn an_override_is_used_as_given_and_no_record_is_read() {
    let f = fixture();
    let absent = f.base.join("absent");
    let location = locate(Some(&absent), &f.base.join("no-home"), ID).expect("a location");
    assert_eq!(location.data, absent);
    assert_eq!(location.run, absent.join("run"));
    assert!(!absent.exists());
}

#[test]
fn a_relative_override_is_refused_and_the_record_is_not_a_fallback() {
    let f = fixture();
    for relative in ["", "data", "./data", "../data"] {
        refusal(
            locate(Some(Path::new(relative)), &f.home, ID),
            Path::new(relative),
            RELATIVE_OVERRIDE,
        );
    }
}

#[test]
fn an_id_outside_the_alphabet_selects_no_file() {
    let f = fixture();
    let long = "a".repeat(64);
    for id in [
        "",
        long.as_str(),
        ".",
        "..",
        "../prj",
        "a/b",
        "a b",
        "a.b",
        "a\0",
        "a\n",
        "é",
    ] {
        refusal(
            locate(None, &f.home, id),
            &f.home.join("projects"),
            INVALID_ID,
        );
    }
}

#[test]
fn the_longest_id_is_accepted() {
    let f = fixture();
    let id = format!("A-z_9{}", "a".repeat(58));
    assert_eq!(id.len(), 63);
    let name = format!("{:x}", Sha256::digest(id.as_bytes()));
    fs::rename(&f.record, f.record.with_file_name(name)).expect("rename the record");
    let location = locate(None, &f.home, &id).expect("a location");
    assert_eq!(location.data, f.data);
}

#[test]
fn what_is_missing_is_refused_and_nothing_is_created() {
    let f = fixture();
    let projects = f.home.join("projects");
    fs::remove_file(&f.record).expect("remove the record");
    f.refused(MISSING);
    assert!(!f.record.exists());
    fs::remove_dir(&projects).expect("remove projects/");
    refusal(locate(None, &f.home, ID), &projects, UNREADABLE_DIRECTORY);
    assert!(!projects.exists());
    fs::remove_dir(&f.home).expect("remove the data home");
    refusal(locate(None, &f.home, ID), &f.home, UNREADABLE_DIRECTORY);
    assert!(!f.home.exists());
}

#[test]
fn a_record_is_one_absolute_path_and_a_newline() {
    let f = fixture();
    let data = f.data.to_str().expect("a text path");
    for bytes in [
        String::new(),
        "\n".into(),
        data.into(),
        format!("{data}\n\n"),
        format!("{data}\r\n"),
        format!("{data}\0\n"),
        format!("{data}\n{data}\n"),
        "data\n".into(),
        "../data\n".into(),
        format!(" {data}\n"),
    ] {
        f.holds(bytes.as_bytes());
        f.refused(NOT_ONE_PATH);
    }
    f.holds(b"/\xff\n");
    f.refused(NOT_UTF8);
}

#[test]
fn a_record_of_4096_bytes_is_read_and_one_more_is_not() {
    let f = fixture();
    let data = f.data.to_str().expect("a text path");
    let (parent, name) = data.rsplit_once('/').expect("an absolute path");
    // Repeated separators lengthen the text and name the same directory.
    let padded = |length: usize| {
        let slashes = "/".repeat(length - parent.len() - name.len());
        format!("{parent}{slashes}{name}")
    };
    f.holds(format!("{}\n", padded(4095)).as_bytes());
    assert_eq!(f.found(), PathBuf::from(padded(4095)));
    f.holds(format!("{}\n", padded(4096)).as_bytes());
    f.refused(TOO_LONG);
}

#[test]
fn only_directories_of_this_user_alone_are_read() {
    let f = fixture();
    let projects = f.home.join("projects");
    for open in [0o750, 0o705, 0o720, 0o701] {
        for dir in [&f.home, &projects] {
            mode(dir, open);
            refusal(locate(None, &f.home, ID), dir, NOT_PRIVATE);
            mode(dir, 0o700);
        }
        mode(&f.data, open);
        f.refused(UNSAFE_TARGET);
        mode(&f.data, 0o700);
    }
    assert_eq!(f.found(), f.data);
}

#[test]
fn no_link_is_followed() {
    let f = fixture();
    let projects = f.home.join("projects");
    for (at, refused_at, reason) in [
        (&f.home, &f.home, UNREADABLE_DIRECTORY),
        (&projects, &projects, UNREADABLE_DIRECTORY),
        (&f.record, &f.record, UNOPENABLE),
        (&f.data, &f.record, UNSAFE_TARGET),
    ] {
        let aside = f.base.join("aside");
        fs::rename(at, &aside).expect("move the entry aside");
        symlink(&aside, at).expect("plant a link");
        refusal(locate(None, &f.home, ID), refused_at, reason);
        fs::remove_file(at).expect("remove the link");
        fs::rename(&aside, at).expect("put the entry back");
    }
    assert_eq!(f.found(), f.data);
}

#[test]
fn a_record_is_a_regular_file_with_one_name() {
    let f = fixture();
    let second = f.base.join("second-name");
    fs::hard_link(&f.record, &second).expect("a second name");
    f.refused(LINKED);
    fs::remove_file(&second).expect("remove the second name");
    assert_eq!(f.found(), f.data);

    fs::remove_file(&f.record).expect("remove the record");
    private(&f.record);
    f.refused(NOT_REGULAR);
    fs::remove_dir(&f.record).expect("remove the directory");
    // Opened without blocking: no writer ever arrives.
    nix::unistd::mkfifo(&f.record, Mode::S_IRUSR | Mode::S_IWUSR).expect("a FIFO");
    f.refused(NOT_REGULAR);
}

#[test]
fn the_named_data_directory_must_be_there_and_a_directory() {
    let f = fixture();
    fs::remove_dir(&f.data).expect("remove the data directory");
    f.refused(UNSAFE_TARGET);
    assert!(!f.data.exists());
    fs::write(&f.data, b"").expect("a file in its place");
    mode(&f.data, 0o600);
    f.refused(UNSAFE_TARGET);
    f.holds(&line(Path::new(OsStr::from_bytes(b"/proc/self/absent"))));
    f.refused(UNSAFE_TARGET);
}
