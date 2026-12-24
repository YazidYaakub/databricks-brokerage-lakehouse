"""Start the deployed Databricks Job, wait for it, and download its results file.

uv run --with databricks-sdk python scripts/run_job.py OUT.json
"""

import json
import subprocess
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState as State

DONE = {State.TERMINATED, State.SKIPPED, State.INTERNAL_ERROR}


def main(out: Path) -> int:
    text = subprocess.check_output(["terraform", "-chdir=infra", "output", "-json"], text=True)
    infra = {k: v["value"] for k, v in json.loads(text).items()}
    w = WorkspaceClient(host=infra["workspace_url"], auth_type="azure-cli")

    run_id = w.jobs.run_now(job_id=int(infra["job_id"])).run_id
    print(f"Started run {run_id}", flush=True)
    while (run := w.jobs.get_run(run_id)).state.life_cycle_state not in DONE:
        time.sleep(15)

    print(run.state.result_state, run.state.state_message or "")
    print(f"{(run.end_time - run.start_time) / 1000:.0f} s in total")
    failed = False
    for task in run.tasks:
        attempts = [task]
        if task.for_each_task:
            attempts = w.jobs.get_run(task.run_id).iterations or [task]
        for a in attempts:
            seconds = ((a.end_time or 0) - (a.start_time or 0)) / 1000
            print(f"  {a.task_key}: {a.state.result_state}, {seconds:.0f} s")
            if a.state.result_state and a.state.result_state.value != "SUCCESS":
                failed = True
                try:
                    output = w.jobs.get_run_output(a.run_id)
                    print(output.error, "\n", (output.error_trace or "")[-3000:])
                except Exception as e:  # the parent of a for-each task has no output
                    print(f"  no output: {e}")
    if failed:
        return 1
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(w.files.download(infra["results_path"]).contents.read())
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
