"use strict";

// One Router at a time, foreground or supervised: a private lock file in the
// state directory records the holder's pid. A lock left by a dead process
// (a crash or SIGKILL) is reclaimed so launchd's relaunch can start, and so is
// one whose PID now belongs to another program, as happens after a reboot.
const childProcess = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");

const { ensurePrivateDirSync } = require("../platform/privacy.js");
const { processAlive, processIdentity } = require("../platform/process.js");

const LOCK_FILE = "router.lock";

// "<pid>\n" on POSIX. On Windows "<pid> <startedAt>\n", because a PID comes
// back into use quickly: a live PID with another start time is a stale lock.
function lockContent() {
  const { pid, startedAt } = processIdentity();
  return startedAt === null ? `${pid}\n` : `${pid} ${startedAt}\n`;
}

function holderOf(lockPath) {
  const text = fs.readFileSync(lockPath, "utf8");
  return { pid: Number.parseInt(text, 10), startedAt: text.trim().split(/\s+/)[1] ?? null };
}

// POSIX locks record no start time, so a PID the OS has handed to another
// program (common after a reboot) would otherwise block the Router forever.
// There, a live holder counts only while its command line is still a Router;
// when `ps` cannot answer, keep the safe answer and treat it as one.
function holderIsRouter(pid, startedAt) {
  if (!processAlive(pid, startedAt)) return false;
  if (process.platform === "win32" || startedAt !== null) return true;
  try {
    // The real ps: this asks about an OS process, not a session tool on PATH.
    const ps = fs.existsSync("/bin/ps") ? "/bin/ps" : "ps";
    const command = childProcess.execFileSync(ps, ["-o", "command=", "-p", String(pid)], { encoding: "utf8" });
    return command.trim() === "" || /router\.js/.test(command);
  } catch {
    return true;
  }
}

function acquireRouterLock(stateDir) {
  ensurePrivateDirSync(stateDir);
  const lockPath = path.join(stateDir, LOCK_FILE);
  for (let attempt = 0; attempt < 2; attempt++) {
    let fd;
    try {
      fd = fs.openSync(lockPath, "wx", 0o600);
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
      const { pid, startedAt } = holderOf(lockPath);
      if (holderIsRouter(pid, startedAt)) {
        throw new Error(`another Router is already running (pid ${pid}); stop it before starting a new one`);
      }
      fs.rmSync(lockPath, { force: true });
      continue;
    }
    fs.writeSync(fd, lockContent());
    fs.closeSync(fd);
    let held = true;
    const release = () => {
      if (!held) return;
      held = false;
      // Only remove the lock this process still owns.
      try {
        if (holderOf(lockPath).pid === process.pid) fs.rmSync(lockPath, { force: true, maxRetries: 5, retryDelay: 20 });
      } catch {
        // Already gone.
      }
    };
    process.once("exit", release);
    return release;
  }
  throw new Error(`another Router claimed ${lockPath} first`);
}

module.exports = { acquireRouterLock };
