//! Process that the recovery qualification kills to leave a WAL backlog.

fn main() {
    fitz::testkit::cloud_process::backlog::run_backlog_writer();
}
