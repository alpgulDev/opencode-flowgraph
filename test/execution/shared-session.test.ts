import { afterEach, describe, expect, it } from "vitest"
import { promises as fs } from "node:fs"
import os from "node:os"
import path from "node:path"
import { WorkflowStore } from "../../src/state/store.js"
import { RunLockManager } from "../../src/state/concurrency.js"
import { createInvocationRegistry, ReportIntake } from "../../src/execution/report-intake.js"
import { WorkflowRunner } from "../../src/execution/runner.js"
import { WorkflowService, IdempotencyConflictError, InvalidWorkflowError, InvalidStateError } from "../../src/service.js"
import { WorkflowRepository, parseWorkflowSource } from "../../src/workflow/loader.js"
import { FakeHarness, type Behavior, type FakeHarnessOptions, type PromptLog } from "../fixtures/fake-harness.js"
import { MemoryStorage, makeRunRecord, waitForRun } from "../fixtures/memory.js"
import { zeroUsage } from "../../src/execution/results.js"
import type { RunRecord } from "../../src/state/types.js"
import { contextHash } from "../../src/state/associations.js"

const dirs: string[] = []
const runners: WorkflowRunner[] = []
afterEach(async () => {
  await Promise.all(runners.splice(0).map((runner) => runner.shutdown()))
  await Promise.all(dirs.splice(0).map((dir) => fs.rm(dir, { recursive: true, force: true })))
})

const loopSource = `version: 1
name: sample
executionMode: single
entry: developer
limits: { max_steps: 8, timeout_seconds: 60 }
nodes:
  developer: { agent: developer, next: reviewer }
  reviewer:
    agent: reviewer
    routes: { approved: complete, changes_requested: developer, blocked: fail }
`

const oneSource = `version: 1
name: sample
executionMode: single
entry: developer
limits: { max_steps: 4, timeout_seconds: 60 }
nodes:
  developer: { agent: developer, next: complete }
`

const forkSource = `version: 1
name: sample
executionMode: single
entry: dispatch
limits: { max_steps: 8, timeout_seconds: 60 }
nodes:
  dispatch: { fork: [first, second], join: merge }
  first: { agent: developer, next: merge }
  second: { agent: reviewer, next: merge }
  merge: { agent: developer, next: complete }
`

function makeHarness(
  storage: MemoryStorage,
  scenario: (input: PromptLog, callIndex: number) => Behavior,
  options: FakeHarnessOptions = {},
) {
  const store = new WorkflowStore(storage)
  const invocations = createInvocationRegistry()
  const intake = new ReportIntake(store, invocations)
  const native = new FakeHarness(intake, scenario, {
    sharedSession: true,
    cumulativeAccounting: true,
    ...options,
  })
  const newRunner = () => {
    const runner = new WorkflowRunner({
      store,
      harness: native,
      locks: new RunLockManager(),
      invocations,
      emit: async () => undefined,
      now: () => 2_000,
      options: { pollIntervalMs: 5, recoveryGraceMs: 30 },
    })
    runners.push(runner)
    return runner
  }
  return { store, native, newRunner }
}

async function createSingleRun(
  store: WorkflowStore,
  sourceText: string,
  sessionRef: string,
  overrides: Partial<RunRecord> = {},
  sharedSource: "explicit" | "context" | "created" = "explicit",
): Promise<RunRecord> {
  const workflow = parseWorkflowSource(sourceText, { workflowID: "sample" }).workflow!
  const run = await store.createRun(makeRunRecord({
    workflowSnapshot: workflow,
    maxSteps: workflow.limits.max_steps,
    nextNode: workflow.entry,
    runSessionID: sessionRef,
    ...overrides,
  }))
  await store.putRunSharedSession(run.project.id, run.runID, {
    schemaVersion: 1, sessionRef, source: sharedSource, at: 2_000,
  })
  return run
}

const turnUsage = () => ({ ...zeroUsage(), input: 10, output: 5, complete: true })

describe("executionMode single (shared session turns)", () => {
  it("runs every step as a turn on the bound session, switching agents in place", async () => {
    const seen: Record<string, number> = {}
    const fixture = makeHarness(new MemoryStorage(), (input) => {
      seen[input.nodeID] = (seen[input.nodeID] ?? 0) + 1
      if (input.agent === "developer") {
        return { report: { outcome: "done", summary: "implemented", feedback: "", evidence: [] }, usage: turnUsage() }
      }
      return {
        report: {
          outcome: seen[input.nodeID] === 1 ? "changes_requested" : "approved",
          summary: "reviewed", feedback: "fix it", evidence: [],
        },
        usage: turnUsage(),
      }
    })
    fixture.native.seedSession("ses_user", {
      agent: "developer",
      idle: true,
      outcome: "succeeded",
      usage: { ...zeroUsage(), input: 1_000, output: 500, complete: true },
    })
    const run = await createSingleRun(fixture.store, loopSource, "ses_user")
    await fixture.newRunner().start(run.project.id, run.runID)
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")

    expect(final.status).toBe("completed")
    expect(fixture.native.prompts.map((prompt) => prompt.nodeID))
      .toEqual(["developer", "reviewer", "developer", "reviewer"])
    expect(fixture.native.prompts.map((prompt) => prompt.agent))
      .toEqual(["developer", "reviewer", "developer", "reviewer"])
    expect(fixture.native.prompts.every((prompt) => prompt.sessionID === "ses_user")).toBe(true)
    expect(fixture.native.createSessionCalls).toBe(0)
    expect(fixture.native.switches.map((entry) => entry.agentRef))
      .toEqual(["developer", "reviewer", "developer", "reviewer"])
    // First turn carries the objective; later turns are append-only.
    expect(fixture.native.prompts[0]!.text).toContain("<objective>\nimplement the feature")
    expect(fixture.native.prompts[1]!.text).not.toContain("implement the feature")
    expect(fixture.native.prompts[1]!.text).not.toContain("Previous node sessions")
    // Cumulative session usage (seeded 1000 + 4 turns) must not be recorded
    // per step: each step owns only its own delta of 10 input tokens.
    expect(final.usage.input).toBe(40)
    for (const step of final.steps) {
      const record = await fixture.store.getStep(run.project.id, run.runID, step.stepID)
      expect(record?.sessionID).toBe("ses_user")
      expect(record?.usage.input).toBe(10)
    }
  })

  it("serializes fork branches onto the shared session in declaration order", async () => {
    const fixture = makeHarness(new MemoryStorage(), (input) => ({
      report: { outcome: "done", summary: `${input.nodeID} done`, feedback: "", evidence: [] },
      usage: turnUsage(),
      delayMs: 25,
    }))
    fixture.native.seedSession("ses_user", { idle: true, outcome: "succeeded" })
    const run = await createSingleRun(fixture.store, forkSource, "ses_user")
    await fixture.newRunner().start(run.project.id, run.runID)
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")

    expect(final.status).toBe("completed")
    expect(fixture.native.prompts.map((prompt) => prompt.nodeID)).toEqual(["first", "second", "merge"])
    expect(fixture.native.prompts.every((prompt) => prompt.sessionID === "ses_user")).toBe(true)
    expect(fixture.native.createSessionCalls).toBe(0)
  })

  it("creates the shared session on first use for a created binding, exactly once", async () => {
    const fixture = makeHarness(new MemoryStorage(), (input) => ({
      report: {
        outcome: input.agent === "developer" ? "done" : "approved",
        summary: "done", feedback: "", evidence: [],
      },
      usage: turnUsage(),
    }))
    const run = await createSingleRun(fixture.store, loopSource, "ses_created_1", {}, "created")
    await fixture.newRunner().start(run.project.id, run.runID)
    const final = await waitForRun(
      fixture.store, run.project.id, run.runID,
      (item) => item.status === "completed" || item.status === "blocked",
    )
    expect(final.status).toBe("completed")
    expect(fixture.native.createSessionCalls).toBe(1)
    // The server-assigned ID replaces the provisional reserved reference.
    expect(fixture.native.prompts[0]!.sessionID).not.toBe("ses_created_1")
    expect(fixture.native.prompts.every((prompt) => prompt.sessionID === fixture.native.prompts[0]!.sessionID)).toBe(true)
    const sidecar = await fixture.store.getRunSharedSession(run.project.id, run.runID)
    expect(sidecar).toMatchObject({ source: "created", sessionRef: fixture.native.prompts[0]!.sessionID })
    expect(final.runSessionID).toBe(fixture.native.prompts[0]!.sessionID)
  })

  it("does not duplicate a created session that already exists after a crash", async () => {
    const fixture = makeHarness(new MemoryStorage(), () => ({
      report: { outcome: "done", summary: "done", feedback: "", evidence: [] },
      usage: turnUsage(),
    }))
    // Session was created with the reserved ref, then the process died
    // before the first step claimed it.
    fixture.native.seedSession("ses_created_2", { agent: "developer" })
    const run = await createSingleRun(fixture.store, oneSource, "ses_created_2", {}, "created")
    await fixture.newRunner().start(run.project.id, run.runID)
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")
    expect(final.status).toBe("completed")
    expect(fixture.native.createSessionCalls).toBe(0)
    expect(fixture.native.prompts[0]!.sessionID).toBe("ses_created_2")
  })

  it("reverts to before an interrupted turn and re-runs the node on the same shared session", async () => {
    const fixture = makeHarness(new MemoryStorage(), (_input, call) => call === 1
      ? { outcome: "interrupted", usage: turnUsage() }
      : { report: { outcome: "done", summary: "recovered", feedback: "", evidence: [] }, usage: turnUsage() },
    { revertConversation: true })
    fixture.native.seedSession("ses_user", { idle: true, outcome: "succeeded" })
    const run = await createSingleRun(fixture.store, oneSource, "ses_user")
    const runner = fixture.newRunner()
    await runner.start(run.project.id, run.runID)
    const blocked = await waitForRun(
      fixture.store, run.project.id, run.runID,
      (item) => item.status === "blocked" && item.blocker?.type === "node_interrupted",
    )
    expect(fixture.native.prompts).toHaveLength(1)
    const failedPrompt = fixture.native.prompts[0]!.promptMessageID

    await runner.resume(run.project.id, run.runID, blocked.revision, "req-retry-revert", true)
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")

    expect(final.status).toBe("completed")
    expect(fixture.native.prompts.map((prompt) => prompt.sessionID)).toEqual(["ses_user", "ses_user"])
    expect(fixture.native.reverts).toEqual([{ sessionID: "ses_user", beforeSubmission: failedPrompt }])
    const messages = fixture.native.sessions.get("ses_user")?.messages ?? []
    expect(messages.some((message) => message.id === failedPrompt)).toBe(false)
  })

  it("still re-runs the node after an interrupted turn when revert is unavailable", async () => {
    const fixture = makeHarness(new MemoryStorage(), (_input, call) => call === 1
      ? { outcome: "interrupted", usage: turnUsage() }
      : { report: { outcome: "done", summary: "recovered", feedback: "", evidence: [] }, usage: turnUsage() })
    expect(fixture.native.capabilities.sessions.revertConversation).toBeUndefined()
    fixture.native.seedSession("ses_user", { idle: true, outcome: "succeeded" })
    const run = await createSingleRun(fixture.store, oneSource, "ses_user")
    const runner = fixture.newRunner()
    await runner.start(run.project.id, run.runID)
    const blocked = await waitForRun(
      fixture.store, run.project.id, run.runID,
      (item) => item.status === "blocked" && item.blocker?.type === "node_interrupted",
    )

    await runner.resume(run.project.id, run.runID, blocked.revision, "req-retry-append", true)
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")

    expect(final.status).toBe("completed")
    expect(fixture.native.prompts.map((prompt) => prompt.sessionID)).toEqual(["ses_user", "ses_user"])
    expect(fixture.native.reverts).toEqual([])
  })

  it("creates a native session when the caller-supplied session does not exist yet (draft)", async () => {
    const fixture = makeHarness(new MemoryStorage(), () => ({
      report: { outcome: "done", summary: "done", feedback: "", evidence: [] },
      usage: turnUsage(),
    }))
    // A brand-new/draft client session handed over by a slash command: the
    // ID does not exist on the server and no step has ever run on it.
    const run = await createSingleRun(fixture.store, oneSource, "ses_draft_not_yet_created")
    await fixture.newRunner().start(run.project.id, run.runID)
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")
    expect(final.status).toBe("completed")
    expect(fixture.native.createSessionCalls).toBe(1)
    expect(fixture.native.prompts).toHaveLength(1)
    expect(fixture.native.prompts[0]!.sessionID).not.toBe("ses_draft_not_yet_created")
    const sidecar = await fixture.store.getRunSharedSession(run.project.id, run.runID)
    expect(sidecar).toMatchObject({ source: "created", sessionRef: fixture.native.prompts[0]!.sessionID })
  })

  it("blocks without falling back when a previously used shared session is gone", async () => {
    const fixture = makeHarness(new MemoryStorage(), () => ({
      report: { outcome: "done", summary: "done", feedback: "", evidence: [] },
      usage: turnUsage(),
    }))
    fixture.native.seedSession("ses_a", { idle: true, outcome: "succeeded" })
    const first = await createSingleRun(fixture.store, oneSource, "ses_a")
    await fixture.store.putRunContext(first.project.id, first.runID, { schemaVersion: 1, contextID: "ctx-del" })
    await fixture.newRunner().start(first.project.id, first.runID)
    await waitForRun(fixture.store, first.project.id, first.runID, (item) => item.status === "completed")
    expect(fixture.native.createSessionCalls).toBe(0)

    fixture.native.sessions.delete("ses_a")
    const second = await createSingleRun(
      fixture.store, oneSource, "ses_a",
      { runID: "run_0000000002_delctx", requestID: "req-del-2" },
      "context",
    )
    await fixture.store.putRunContext(second.project.id, second.runID, { schemaVersion: 1, contextID: "ctx-del" })
    await fixture.newRunner().start(second.project.id, second.runID)
    const blocked = await waitForRun(
      fixture.store, second.project.id, second.runID,
      (item) => item.status === "blocked" && item.blocker?.message.includes("does not fall back") === true,
    )
    expect(blocked.status).toBe("blocked")
    expect(fixture.native.prompts).toHaveLength(1)
    expect(fixture.native.createSessionCalls).toBe(0)
  })

  it("waits for a busy shared session to become quiescent, then continues", async () => {
    const fixture = makeHarness(new MemoryStorage(), () => ({
      report: { outcome: "done", summary: "done", feedback: "", evidence: [] },
      usage: turnUsage(),
    }))
    fixture.native.seedSession("ses_user", { idle: true, outcome: "succeeded" })
    // Simulate the user's own in-flight turn on the same session.
    const session = fixture.native.sessions.get("ses_user")!
    session.idle = undefined
    session.messages.push({ id: "msg_user_turn", type: "user", time: { created: 1 } })
    const run = await createSingleRun(fixture.store, oneSource, "ses_user")
    await fixture.newRunner().start(run.project.id, run.runID)
    await waitForRun(
      fixture.store, run.project.id, run.runID,
      (item) => item.status === "blocked" && item.blocker?.type === "ambiguous_node",
    )
    expect(fixture.native.prompts).toHaveLength(0)
    fixture.native.release("ses_user")
    const final = await waitForRun(fixture.store, run.project.id, run.runID, (item) => item.status === "completed")
    expect(final.status).toBe("completed")
    expect(fixture.native.prompts).toHaveLength(1)
    expect(fixture.native.prompts[0]!.sessionID).toBe("ses_user")
  })
})

describe("executionMode single admission (service)", () => {
  async function setupService(options: FakeHarnessOptions = {}) {
    const directory = await fs.mkdtemp(path.join(os.tmpdir(), "flowgraph-single-"))
    dirs.push(directory)
    const project = { id: "prj_1", canonical: directory, directory }
    const store = new WorkflowStore(new MemoryStorage())
    const invocations = createInvocationRegistry()
    const intake = new ReportIntake(store, invocations)
    const native = new FakeHarness(intake, (input) => ({
      report: input.agent === "developer"
        ? { outcome: "done", summary: "implemented", feedback: "", evidence: [] }
        : { outcome: "approved", summary: "approved", feedback: "", evidence: [] },
      usage: turnUsage(),
    }), options)
    const runner = new WorkflowRunner({
      store, harness: native, locks: new RunLockManager(), invocations,
      emit: async () => undefined, now: () => 2_000,
      options: { pollIntervalMs: 5, recoveryGraceMs: 50 },
    })
    runners.push(runner)
    const service = new WorkflowService({
      project, store, runner, harness: native,
      repo: new WorkflowRepository(directory), instanceID: "inst_test", now: () => 2_000,
    })
    return { directory, project, store, native, service }
  }

  it("requires sessionID or a context association and never admits without a binding", async () => {
    const { service, store, project, native } = await setupService({ sharedSession: true })
    await service.saveWorkflow("sample", oneSource, null)

    await expect(service.startRun("sample", "objective", "req-nosession"))
      .rejects.toBeInstanceOf(InvalidStateError)
    expect(await store.listRuns(project.id)).toHaveLength(0)
    await expect(service.startRun("sample", "objective", "req-nosession-2", { contextID: "task-1" }))
      .rejects.toBeInstanceOf(InvalidStateError)
    expect(await store.listRuns(project.id)).toHaveLength(0)

    native.seedSession("ses_a", { idle: true, outcome: "succeeded" })
    const started = await service.startRun("sample", "objective", "req-1", {
      sessionID: "ses_a", contextID: "task-1",
    })
    const done = await waitForRun(store, project.id, started.runID, (run) => run.status === "completed")
    expect(done.runSessionID).toBe("ses_a")
    expect(native.prompts.every((prompt) => prompt.sessionID === "ses_a")).toBe(true)
    const sidecar = await store.getRunSharedSession(project.id, started.runID)
    expect(sidecar).toMatchObject({ sessionRef: "ses_a", source: "explicit" })

    // Same context, no sessionID: resumes the associated shared session.
    const second = await service.startRun("sample", "objective two", "req-2", { contextID: "task-1" })
    await waitForRun(store, project.id, second.runID, (run) => run.status === "completed")
    expect(native.prompts.slice(-1)[0]!.sessionID).toBe("ses_a")
    const secondSidecar = await store.getRunSharedSession(project.id, second.runID)
    expect(secondSidecar).toMatchObject({ sessionRef: "ses_a", source: "context" })

    // A different context has no association to resume.
    await expect(service.startRun("sample", "objective three", "req-3", { contextID: "task-2" }))
      .rejects.toBeInstanceOf(InvalidStateError)

    // Reusing the requestID with a different session is an idempotency conflict.
    native.seedSession("ses_b", { idle: true, outcome: "succeeded" })
    await expect(service.startRun("sample", "objective", "req-1", {
      sessionID: "ses_b", contextID: "task-1",
    })).rejects.toBeInstanceOf(IdempotencyConflictError)

    // Retiring the context removes the association; explicit adoption rebinds.
    await service.retireContext("task-1")
    await expect(service.startRun("sample", "objective four", "req-4", { contextID: "task-1" }))
      .rejects.toBeInstanceOf(InvalidStateError)
    const adopted = await service.startRun("sample", "objective five", "req-5", {
      sessionID: "ses_b", contextID: "task-1",
    })
    await waitForRun(store, project.id, adopted.runID, (run) => run.status === "completed")
    expect(native.prompts.slice(-1)[0]!.sessionID).toBe("ses_b")
    void contextHash
  })

  it("creates a fresh shared session when none exists yet and the harness can reserve its reference", async () => {
    const { service, store, project, native } = await setupService({
      sharedSession: true,
      reserveRefs: true,
    })
    await service.saveWorkflow("sample", oneSource, null)
    const started = await service.startRun("sample", "objective", "req-created")
    // The reserved ref does not exist on the server yet, so admission must not
    // publish it as an openable runSessionID.
    expect(started.runSessionID).toBeNull()
    const sidecar = await store.getRunSharedSession(project.id, started.runID)
    expect(sidecar?.source).toBe("created")
    expect(sidecar?.sessionRef).toMatch(/^sess_node_reserved_/)
    const done = await waitForRun(store, project.id, started.runID, (run) => run.status === "completed")
    expect(done.status).toBe("completed")
    // Creation replaces the provisional reserved reference with the
    // server-assigned ID everywhere it is recorded.
    const settledSidecar = await store.getRunSharedSession(project.id, started.runID)
    expect(settledSidecar?.source).toBe("created")
    expect(settledSidecar?.sessionRef).not.toBe(sidecar!.sessionRef)
    expect(done.runSessionID).toBe(settledSidecar!.sessionRef)
    expect(native.createSessionCalls).toBe(1)
    expect(native.prompts).toHaveLength(1)
    expect(native.prompts[0]!.sessionID).toBe(settledSidecar!.sessionRef)
  })

  it("does not publish a draft sessionID that does not exist on the server yet, but runs on the created session", async () => {
    const { service, store, project, native } = await setupService({ sharedSession: true })
    await service.saveWorkflow("sample", oneSource, null)
    // A brand-new client session handed over by a slash command: the ID is
    // known only to the client. Admission keeps the binding (sidecar) but
    // must not advertise it as an openable runSessionID, or clients navigate
    // to a phantom session and surface a spurious "Session not found" toast
    // while the runner creates the real session on first use.
    const started = await service.startRun("sample", "objective", "req-draft", {
      sessionID: "ses_draft_not_yet_created",
    })
    expect(started.runSessionID).toBeNull()
    const done = await waitForRun(store, project.id, started.runID, (run) => run.status === "completed")
    expect(done.status).toBe("completed")
    expect(done.runSessionID).not.toBe("ses_draft_not_yet_created")
    expect(native.prompts).toHaveLength(1)
    expect(native.prompts[0]!.sessionID).toBe(done.runSessionID)
    const sidecar = await store.getRunSharedSession(project.id, started.runID)
    expect(sidecar).toMatchObject({ source: "created", sessionRef: done.runSessionID })
  })

  it("publishes an existing explicit sessionID at admission", async () => {
    const { service, store, project, native } = await setupService({ sharedSession: true })
    await service.saveWorkflow("sample", oneSource, null)
    native.seedSession("ses_existing", { idle: true, outcome: "succeeded" })
    const started = await service.startRun("sample", "objective", "req-existing", { sessionID: "ses_existing" })
    expect(started.runSessionID).toBe("ses_existing")
    const done = await waitForRun(store, project.id, started.runID, (run) => run.status === "completed")
    expect(done.runSessionID).toBe("ses_existing")
    expect(native.createSessionCalls).toBe(0)
    expect(native.prompts[0]!.sessionID).toBe("ses_existing")
  })

  it("rejects sessionID for multi workflows and single on harnesses without shared-session support", async () => {
    const supported = await setupService({ sharedSession: true })
    const multiSource = oneSource.replace("executionMode: single\n", "")
    await supported.service.saveWorkflow("sample", multiSource, null)
    supported.native.seedSession("ses_a", { idle: true, outcome: "succeeded" })
    await expect(supported.service.startRun("sample", "objective", "req-multi", { sessionID: "ses_a" }))
      .rejects.toBeInstanceOf(InvalidStateError)
    expect(await supported.store.listRuns(supported.project.id)).toHaveLength(0)

    const unsupported = await setupService()
    // saveWorkflow would refuse the invalid workflow; write it directly so
    // validation and admission can each be observed rejecting it.
    await fs.mkdir(path.join(unsupported.directory, ".flowgraph"), { recursive: true })
    await fs.writeFile(path.join(unsupported.directory, ".flowgraph", "sample.yaml"), oneSource)
    const validation = await unsupported.service.validateWorkflowSource(oneSource, "sample")
    expect(validation.valid).toBe(false)
    expect(validation.errors.some((error) => error.code === "execution_mode_unsupported")).toBe(true)
    await expect(unsupported.service.startRun("sample", "objective", "req-unsupported", { sessionID: "ses_a" }))
      .rejects.toBeInstanceOf(InvalidWorkflowError)
  })

  it("inherits single mode into called workflows on the same session", async () => {
    const { service, store, project, native } = await setupService({ sharedSession: true })
    const child = `version: 1
name: review
entry: approve
limits: { max_steps: 2, timeout_seconds: 60 }
nodes:
  approve: { agent: reviewer, next: complete }
`
    const parent = `version: 1
name: sample
executionMode: single
entry: dispatch
limits: { max_steps: 6, timeout_seconds: 60 }
nodes:
  dispatch: { workflow: review, routes: { complete: implement, fail: implement } }
  implement: { agent: developer, next: complete }
`
    await service.saveWorkflow("review", child, null)
    await service.saveWorkflow("sample", parent, null)
    native.seedSession("ses_a", { idle: true, outcome: "succeeded" })
    const started = await service.startRun("sample", "objective", "req-nested", { sessionID: "ses_a" })
    const done = await waitForRun(store, project.id, started.runID, (run) => run.status === "completed")
    expect(done.status).toBe("completed")
    expect(native.prompts.map((prompt) => prompt.agent)).toEqual(["reviewer", "developer"])
    expect(native.prompts.every((prompt) => prompt.sessionID === "ses_a")).toBe(true)
    expect(native.createSessionCalls).toBe(0)
  })

  it("keeps human steps session-free between shared turns", async () => {
    const { service, store, project, native } = await setupService({ sharedSession: true })
    const withHuman = `version: 1
name: sample
executionMode: single
entry: developer
limits: { max_steps: 6, timeout_seconds: 60 }
nodes:
  developer: { agent: developer, next: signoff }
  signoff:
    human: true
    routes: { approved: reviewer, rejected: fail }
  reviewer: { agent: reviewer, next: complete }
`
    await service.saveWorkflow("sample", withHuman, null)
    native.seedSession("ses_a", { idle: true, outcome: "succeeded" })
    const started = await service.startRun("sample", "objective", "req-human", { sessionID: "ses_a" })
    const waiting = await waitForRun(
      store, project.id, started.runID,
      (run) => run.status === "blocked" && run.blocker?.type === "human_input",
    )
    const detail = await service.getRun(started.runID)
    await service.respondRun(started.runID, "respond-human", detail.run.revision, { outcome: "approved" })
    const done = await waitForRun(store, project.id, started.runID, (run) => run.status === "completed")
    expect(done.status).toBe("completed")
    expect(waiting.stepCount).toBeGreaterThan(0)
    expect(native.prompts.map((prompt) => prompt.nodeID)).toEqual(["developer", "reviewer"])
    expect(native.prompts.every((prompt) => prompt.sessionID === "ses_a")).toBe(true)
  })
})
