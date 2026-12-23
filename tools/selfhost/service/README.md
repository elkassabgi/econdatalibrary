# The origin service: the self-hosted origin starts with Windows

A boot task starts one supervisor. The supervisor starts the blob sidecar, the active catalogue instance and the router,
checks them, and starts them again when they end. No log-on is needed and no password is stored.

| File | What it is |
|---|---|
| `origin_service.py` | The supervisor. Its head text has the start order, the checks and the limits |
| `service.example.json` | The settings. Copy it and set the folders |
| `make_package.py` | Makes one zip file: the committed program and worker, `node_modules`, a Python, the settings |
| `boot_task.ps1` | `Check`, `Install`, `Remove`. Needs an administrator, except for `Check` |
| `grant_access.ps1` | `Check`, `Grant`, `Revoke`: the task's access to the data folders. Normal window |
| `logon_note.ps1` | At log-on: a note on the desktop when the service is not UP |

## How it is built

- The task runs as `NT AUTHORITY\LOCAL SERVICE` with a task SID of its own and one privilege. File access is given to that
  SID, not to the account.
- The program, its Python and the worker are in a folder that only administrators can change. From the data folders the
  service takes data only, never a program.
- The package's worker serves every generation. A swap, a flip and a flip back never wait for a new package.
- The licence block list is the package's. `swap.py --service` compares it with the checkout's before the build, and
  refuses when the package lacks an id.
- One copy only: a lock file, and `IgnoreNew` in the task. The end of the supervisor ends every program under it.

Microsoft's pages for this: `win32/services/localservice-account`,
`win32/api/taskschd/ne-taskschd-task_processtokensid_type`, `win32/taskschd/principal-logontype`,
`win32/procthread/job-objects`.

## Install or update

1. `python -I -B make_package.py --repo <checkout> --node-modules <api/worker/node_modules> --config <service.json> --out <zip>`.
   It prints the sha256.
2. `grant_access.ps1 -Do Grant -Config <service.json> -SecretFile <.dev.vars>` (first time only). `RESULT: READY`.
3. In an administrator window: `boot_task.ps1 -Do Check -Package <zip> -PackageSha <sha256> -SecretFile <.dev.vars>`, then the
   same with `-Do Install`. The first install starts nothing; the task starts at the next restart. An update ends the
   running service and starts it with the new package: some minutes of errors for users.
4. Wait for `UP` in the status, and read `package_commit` there.

**When a new package is needed.** At once: when a swap says that the package lacks an id of the block list. Otherwise when
there is time: a change of the worker, the router or this folder works only after the next install. `attention` says so
when the installed program is more than 14 days behind the checkout of the last swap. There is no automatic installer, on
purpose: it would open the closed folder to everything that can change a file or a branch of the user.

Remove: `boot_task.ps1 -Do Remove`, then `grant_access.ps1 -Do Revoke`.

## Use

- **State:** `<root>\work\service_status.json`, or `origin_service.py status` (exit 0 = UP, fresh, nothing to look at).
  `attention` says what a person must look at.
- **Swap:** `swap.py ... --service`. The service starts the new instance and stops the old one. Without `--service` nothing
  compares the block lists, and the instance belongs to the session that ran the swap; the service cannot end it when
  it hangs.
- **Back to the last generation:** `router.py --state <state.json> --flip <other>`. The service starts it. Users get errors
  for the time of that start.
- **Change the secret:** in this order, users get errors from the first step to the last.
  1. Make `STOP` in `<root>`. Wait for `STOP` in the status.
  2. Change the value in the `.dev.vars` file.
  3. `grant_access.ps1 -Do Grant` again: a file that was replaced, not edited, has lost the service's read right.
  4. Give the edge the new value.
  5. Delete `STOP`. Wait for `UP`. Then ask the public address for one answer.
- **Pause:** make the file `STOP` in `<root>`; delete it to go on.
- **HOLD:** a file in `<root>`. The service made it because a person must look. Read `service.log`, then delete it.
- **Logs:** `<state_dir>\logs`. `service.log`: 10 files of 5 MB. Each program: 20 MB and one old copy, cut while it runs.

## Limits

- While the service starts a generation for a swap, the check of the running one waits.
- When the computer itself is off, nothing here can say so. That needs a check from outside.
