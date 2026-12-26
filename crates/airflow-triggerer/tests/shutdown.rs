//! The runner's graceful stop, driven with fake triggers (needs `python3`, no Airflow).

use std::process::Command;

/// Stop a runner that hosts a waiting trigger and one that turns its cancel into an error,
/// then print every record it sent to the parent.
const DRIVER: &str = r#"
import asyncio, importlib.util, sys

spec = importlib.util.spec_from_file_location("runner", sys.argv[1])
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class Log:
    def info(self, *a, **k): pass
    async def ainfo(self, *a, **k): pass

class Logs:
    def close(self, trigger_id): pass

class Waiting:
    async def run(self):
        await asyncio.sleep(60)
        yield
    async def cleanup(self): pass

class Raising(Waiting):
    async def run(self):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            raise RuntimeError("connection closed")
        yield

async def main():
    m.emit = lambda record: print(record["type"], record["id"])
    m.Runner.trigger_log = staticmethod(Log)
    runner = m.Runner(job_id=1, on_kill_timeout=5.0, comms=None, logs=Logs())
    for trigger_id, trigger in ((1, Waiting()), (2, Raising())):
        runner.track(trigger_id, asyncio.create_task(runner.run_trigger(trigger_id, trigger, None)))
    await asyncio.sleep(0.1)
    await runner.handle({"type": "shutdown"})
    await runner.shutdown()

asyncio.run(main())
"#;

#[test]
fn a_stopping_runner_reports_no_trigger_as_finished_or_failed() {
    let runner = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/triggerer_runner.py"
    );
    let output = Command::new("python3")
        .args(["-c", DRIVER, runner])
        .output()
        .expect("python3");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    // The parent fails the deferred task of a trigger that finished without an event.
    assert_eq!(String::from_utf8_lossy(&output.stdout), "", "{stderr}");
}
