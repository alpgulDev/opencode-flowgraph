import { hostname } from "node:os"
import { HARD_LIMITS } from "./workflow/schema.js"
import type { WorkflowDefinition } from "./workflow/schema.js"
import { WorkflowFileError, WorkflowRepository, parseWorkflowSource } from "./workflow/loader.js"
import { validateWorkflow, type AgentResolution, type WorkflowValidation } from "./workflow/validator.js"
import { listWorkflowSummaries, readErrorCode, validateWorkflowTreeWith, type WorkflowSummary } from "./workflow/catalog.js"
export { validateWorkflowTree } from "./workflow/catalog.js"
export type { WorkflowSummary } from "./workflow/catalog.js"
import { renderMermaid } from "./workflow/mermaid.js"
import { buildRunGraph } from "./execution/run-graph.js"
import { buildGraph, type Diagnostic, type WorkflowGraph } from "./workflow/graph.js"
import { WorkflowStore, RevisionConflictError, StateCorruptionError } from "./state/store.js"
import { StorageKeys } from "./state/keys.js"
import { contextHash, contextScope } from "./state/associations.js"
import { RunOwnershipError } from "./state/concurrency.js"
import { KeyedMutex } from "./util/mutex.js"
import { activeSteps, blockersOf, definitionOf, executionBudget, executionElapsed, initialize, projectCheckpoint, reviewGateID } from "./execution/checkpoint.js"
import { supervisionOutput } from "./supervision.js"
import { isTerminalStatus, recoveryCheckpointRequiresConfirmation, runControls } from "./execution/lifecycle.js"
import { newRequestID, newRunID } from "./util/ids.js"
import { sha256 } from "./util/hash.js"
import { errorMessage } from "./util/redact.js"
import { zeroUsage } from "./execution/results.js"
import type { HarnessAdapter, HarnessCapabilities } from "./execution/harness.js"
import { HarnessCapabilitiesSchema, runHarnessAccess } from "./execution/harness.js"
import { NotResumableError, RunNotFoundError, type HumanDecision, type WorkflowRunner } from "./execution/runner.js"
import {
  MemoryContextIDSchema,
  RunRecordSchema,
  summaryOf,
  type ProjectIdentity,
  type RunDetail,
  type RunHarness,
  type RunRecord,
  type RunStatus,
  type RunSummary,
  type StepRecord,
} from "./state/types.js"

export class WorkflowNotFoundError extends Error {
  constructor(readonly workflowID: string) {
    super(`workflow not found: ${workflowID}`)
    this.name = "WorkflowNotFoundError"
  }
}

export class InvalidWorkflowError extends Error {
  constructor(
    message: string,
    readonly diagnostics: Diagnostic[],
  ) {
    super(message)
    this.name = "InvalidWorkflowError"
  }
}

export class TooManyRunsError extends Error {
  constructor() {
    super(`project already has ${HARD_LIMITS.maxRuns} workflow runs; cancel or remove old runs before starting a new one`)
    this.name = "TooManyRunsError"
  }
}

export class IdempotencyConflictError extends Error {
  constructor() {
    super("requestID was already used for a different workflow or objective")
    this.name = "IdempotencyConflictError"
  }
}

export class StaleWorkflowError extends Error {
  constructor() {
    super("workflow changed since it was read")
    this.name = "StaleWorkflowError"
  }
}

export class InvalidStateError extends Error {
  constructor(message: string) {
    super(message)
    this.name = "InvalidStateError"
  }
}

export type WorkflowView = {
  id: string
  hash: string
  source: string
  valid: boolean
  errors: Diagnostic[]
  warnings: string[]
  definition?: WorkflowDefinition
  graph?: WorkflowGraph
  mermaid?: string
  agents?: AgentResolution[]
}

export type ValidationView = {
  valid: boolean
  errors: Diagnostic[]
  warnings: string[]
  definition?: WorkflowDefinition
  graph?: WorkflowGraph
  mermaid?: string
  agents?: AgentResolution[]
}

export type ServiceDeps = {
  project: ProjectIdentity
  store: WorkflowStore
  runner: WorkflowRunner
  harness: HarnessAdapter
  repo: WorkflowRepository
  instanceID: string
  now?: () => number
}

const admission = new KeyedMutex()

export class WorkflowService {
  readonly project: ProjectIdentity
  private readonly store: WorkflowStore
  private readonly runner: WorkflowRunner
  private readonly harness: HarnessAdapter
  private readonly repo: WorkflowRepository
  private readonly instanceID: string
  private readonly now: () => number

  constructor(deps: ServiceDeps) {
    this.project = deps.project
    this.store = deps.store
    this.runner = deps.runner
    this.harness = deps.harness
    this.repo = deps.repo
    this.instanceID = deps.instanceID
    this.now = deps.now ?? Date.now
  }

  private async validationContext() {
    return { agents: await this.harness.listAgents() }
  }

  private async validate(
    workflow: WorkflowDefinition,
    context: Awaited<ReturnType<WorkflowService["validationContext"]>>,
    bytes: number,
  ): Promise<WorkflowValidation & { dependencies: NonNullable<RunRecord["workflowDependencies"]> }> {
    const options = {
      resultsSupported: this.harness.capabilities.results.mechanism !== "none",
      sharedSessionSupported: this.harness.capabilities.sessions.sharedActiveSession === true &&
        this.harness.capabilities.sessions.agentSwitchPerTurn === true,
    }
    return validateWorkflowTreeWith(
      this.repo,
      workflow,
      bytes,
      (definition) => validateWorkflow(definition, context.agents, options),
    )
  }

  async listWorkflows(): Promise<{ workflows: WorkflowSummary[]; directory: string }> {
    const context = await this.validationContext()
    const workflows = await listWorkflowSummaries(
      this.repo,
      (workflow, bytes) => this.validate(workflow, context, bytes),
      readErrorCode,
    )
    return { workflows, directory: this.repo.relativeRoot }
  }

  async getWorkflow(workflowID: string): Promise<WorkflowView> {
    const file = await this.repo.read(workflowID)
    if (!file.workflow) {
      return {
        id: workflowID,
        hash: file.hash,
        source: file.source,
        valid: false,
        errors: file.errors,
        warnings: file.warnings,
      }
    }
    const validation = await this.validate(file.workflow, await this.validationContext(), file.size)
    return {
      id: workflowID,
      hash: file.hash,
      source: file.source,
      valid: validation.valid,
      errors: [...file.errors, ...validation.errors],
      warnings: [...file.warnings, ...validation.warnings],
      definition: file.workflow,
      graph: validation.graph,
      mermaid: renderMermaid(validation.graph),
      agents: validation.agents,
    }
  }

  async validateWorkflowSource(source: string, workflowID?: string): Promise<ValidationView> {
    const parsed = parseWorkflowSource(source, workflowID === undefined ? {} : { workflowID })
    if (!parsed.workflow) return { valid: false, errors: parsed.errors, warnings: parsed.warnings }
    const validation = await this.validate(parsed.workflow, await this.validationContext(), Buffer.byteLength(source, "utf8"))
    return {
      valid: validation.valid,
      errors: [...parsed.errors, ...validation.errors],
      warnings: [...parsed.warnings, ...validation.warnings],
      definition: parsed.workflow,
      graph: validation.graph,
      mermaid: renderMermaid(validation.graph),
      agents: validation.agents,
    }
  }

  async saveWorkflow(workflowID: string, source: string, expectedHash: string | null): Promise<{ id: string; hash: string; bytes: number }> {
    const validation = await this.validateWorkflowSource(source, workflowID)
    if (!validation.valid) throw new InvalidWorkflowError("workflow validation failed", validation.errors)
    try {
      return await this.repo.save(workflowID, source, expectedHash, async (previous, hash) => {
        await this.store.putBackup(this.project.id, workflowID, hash, previous)
      })
    } catch (error) {
      if (error instanceof WorkflowFileError && error.code === "stale_revision") throw new StaleWorkflowError()
      throw error
    }
  }

  async deleteWorkflow(workflowID: string, expectedHash: string): Promise<{ deleted: true }> {
    try {
      await this.repo.delete(workflowID, expectedHash, async (previous, hash) => {
        await this.store.putBackup(this.project.id, workflowID, hash, previous)
      })
      return { deleted: true }
    } catch (error) {
      if (error instanceof WorkflowFileError && error.code === "stale_revision") throw new StaleWorkflowError()
      if (error instanceof WorkflowFileError && error.code === "not_found") throw new WorkflowNotFoundError(workflowID)
      throw error
    }
  }

  async startRun(
    workflowID: string,
    objective: string,
    requestID: string,
    options: { contextID?: string; memoryContextID?: string; sessionID?: string } = {},
  ): Promise<RunSummary> {
    if (requestID.length === 0 || requestID.length > 128) {
      throw new InvalidStateError("requestID must be between 1 and 128 characters")
    }
    const sessionID = options.sessionID
    if (sessionID !== undefined && (sessionID.length === 0 || sessionID.length > 128)) {
      throw new InvalidStateError("sessionID must be between 1 and 128 characters")
    }
    const contextID = options.contextID
    if (contextID !== undefined && (contextID.length === 0 || contextID.length > 128)) {
      throw new InvalidStateError("contextID must be between 1 and 128 characters")
    }
    let memoryContextID: string | undefined
    if (options.memoryContextID !== undefined) {
      const parsed = MemoryContextIDSchema.safeParse(options.memoryContextID)
      if (!parsed.success) {
        throw new InvalidStateError(parsed.error.issues[0]?.message ?? "invalid memoryContextID")
      }
      memoryContextID = parsed.data
    }

    const requestHash = sha256(
      [
        workflowID,
        objective,
        ...(contextID === undefined ? [] : ["context", contextID]),
        ...(memoryContextID === undefined ? [] : ["memoryContext", memoryContextID]),
        ...(sessionID === undefined ? [] : ["session", sessionID]),
      ].join("\u0000"),
    )
    const idemHash = sha256(requestID)
    const projectID = this.project.id
    const findExisting = async (runs?: RunRecord[]): Promise<RunRecord | undefined> => {
      const indexedID = await this.store.getIdempotency(projectID, idemHash)
      const indexed = indexedID ? await this.store.getRun(projectID, indexedID) : undefined
      const existing = indexed ?? (runs ?? await this.store.listRuns(projectID)).find((run) => run.requestID === requestID)
      if (existing) {
        this.ensureProject(existing)
        const access = runHarnessAccess(
          await this.store.getRunHarness(projectID, existing.runID),
          this.harness.capabilities,
        )
        if (!access.owned) throw new NotResumableError(access.message)
        if (existing.requestHash !== requestHash) throw new IdempotencyConflictError()
      }
      return existing
    }
    const prior = await findExisting()
    if (prior) {
      await this.ensureRunContext(prior, contextID)
      await this.ensureRunSharedSession(prior, sessionID, contextID)
      await this.startExisting(prior)
      return summaryOf(prior)
    }

    const workflow = await this.repo.read(workflowID)
    if (!workflow.workflow) throw new InvalidWorkflowError("workflow validation failed", workflow.errors)
    const definition = workflow.workflow
    const validation = await this.validate(definition, await this.validationContext(), workflow.size)
    if (!validation.valid) throw new InvalidWorkflowError("workflow validation failed", validation.errors)

    // Resolve the shared session before admission so a `single` run is
    // never admitted without its binding. sessionID is only meaningful
    // for `single` workflows; anything else is a caller bug worth naming.
    let sharedSession:
      { sessionRef: string; source: "explicit" | "context" | "created"; existsOnServer: boolean } | undefined
    if (definition.executionMode === "single") {
      sharedSession = await this.resolveSharedSession(sessionID, contextID, definition)
    } else if (sessionID !== undefined) {
      throw new InvalidStateError('sessionID is only valid for workflows with executionMode "single"')
    }

    const { run: created, existing } = await admission.run(projectID, async () => {
      const all = await this.store.listRuns(projectID)
      const existing = await findExisting(all)
      if (existing) return { run: existing, existing: true }
      if (all.length >= HARD_LIMITS.maxRuns) throw new TooManyRunsError()

      const now = this.now()
      const runID = newRunID(now)
      const run: RunRecord = {
        schemaVersion: 1,
        runID,
        workflowID,
        requestID,
        requestHash,
        ...(memoryContextID === undefined ? {} : { memoryContextID }),
        project: this.project,
        workflowHash: workflow.hash,
        workflowSnapshot: definition,
        ...(Object.keys(validation.dependencies).length === 0 ? {} : { workflowDependencies: validation.dependencies }),
        sourceYamlKey: StorageKeys.source(this.project.id, runID),
        objective,
        status: "running",
        revision: 1,
        createdAt: now,
        updatedAt: now,
        startedAt: now,
        deadlineAt: now + definition.limits.timeout_seconds * 1_000,
        // In `single` mode this mirrors the shared session for display and
        // navigation only; the durable binding is the run-shared-session
        // sidecar, and scope finalization never touches it. A ref that does
        // not exist on the server yet (a brand-new/draft client session, or a
        // reserved reference) is not published here: clients treat a non-null
        // runSessionID as openable and would navigate to a phantom session
        // (host "Session not found" toast) while the runner creates the real
        // session on first use and repoints this field then.
        runSessionID: sharedSession?.existsOnServer ? sharedSession.sessionRef : null,
        currentNode: null,
        nextNode: definition.entry,
        stepCount: 0,
        maxSteps: definition.limits.max_steps,
        activeStep: null,
        lastStep: null,
        steps: [],
        blocker: null,
        pendingPermissions: [],
        failure: null,
        pause: null,
        cancel: null,
        usage: zeroUsage(),
        audit: { toolCalls: [], mutatingToolCalls: 0 },
        owner: { instanceID: this.instanceID, hostname: hostname(), pid: process.pid },
        recovery: { attempts: 0 },
        recentControlRequests: {},
      }
      initialize(run)
      projectCheckpoint(run, now)

      const harness = {
        id: this.harness.capabilities.id,
        ...(this.harness.capabilities.version === undefined ? {} : { version: this.harness.capabilities.version }),
      }
      let created: RunRecord
      try {
        await this.store.putSource(projectID, runID, workflow.source)
        await this.store.putRunHarness(projectID, runID, harness)
        if (sharedSession !== undefined) {
          await this.store.putRunSharedSession(projectID, runID, {
            schemaVersion: 1, sessionRef: sharedSession.sessionRef, source: sharedSession.source, at: now,
          })
        }
        created = await this.store.createRun(RunRecordSchema.parse(run))
      } catch (error) {
        // Nothing was admitted before the run record is durable; remove any
        // pre-admission artifacts so the request can be retried cleanly.
        await Promise.allSettled([
          this.store.removeRunHarness(projectID, runID),
          this.store.removeRunSharedSession(projectID, runID),
          this.store.removeSource(projectID, runID),
        ])
        throw error
      }
      // Once the run record is durable it is the admitted identity. A failed
      // idempotency write must leave the run and its harness identity
      // discoverable by request lookup.
      if (contextID !== undefined) {
        await this.store.putRunContext(projectID, runID, { schemaVersion: 1, contextID })
      }
      await this.store.setIdempotency(projectID, idemHash, runID)
      return { run: created, existing: false }
    })

    if (existing) {
      await this.ensureRunContext(created, contextID)
      await this.ensureRunSharedSession(created, sessionID, contextID)
      await this.startExisting(created)
    } else await this.runner.start(projectID, created.runID)
    return summaryOf(created)
  }

  /**
   * Picks the shared session for a `single` run. An explicit sessionID (the
   * caller's active session) always wins; otherwise the context association
   * from an earlier run of the same task is resumed; otherwise a fresh
   * session reference is reserved now and created on first use, so starting
   * from a brand-new client session (no message sent yet) works directly
   * instead of forcing the caller to post a message first.
   */
  private async resolveSharedSession(
    sessionID: string | undefined,
    contextID: string | undefined,
    workflow: WorkflowDefinition,
  ): Promise<{ sessionRef: string; source: "explicit" | "context" | "created"; existsOnServer: boolean }> {
    if (sessionID !== undefined) {
      return {
        sessionRef: sessionID,
        source: "explicit",
        existsOnServer: await this.sharedSessionExistsOnServer(sessionID, workflow),
      }
    }
    if (contextID !== undefined) {
      const hash = contextHash(contextID)
      if (await this.store.isContextRetired(this.project.id, hash)) {
        throw new InvalidStateError(
          'executionMode "single" cannot resume the retired context\'s shared session; provide sessionID to adopt a session explicitly',
        )
      }
      const association = await this.store.getSharedSessionAssociation({
        scope: contextScope(contextID),
        project: this.project,
        harnessID: this.harness.capabilities.id,
      })
      if (association !== undefined) {
        return { sessionRef: association.sessionRef, source: "context", existsOnServer: true }
      }
    }
    const reserved = this.harness.reserveSessionRef?.()
    if (reserved !== undefined) return { sessionRef: reserved, source: "created", existsOnServer: false }
    throw new InvalidStateError(
      'executionMode "single" requires a sessionID, a contextID with an existing shared session, or a harness that can reserve a new session reference',
    )
  }

  /**
   * Whether an explicit shared-session ref already exists on the server. A
   * brand-new/draft client session has a client-side ID but no server session
   * yet; the runner creates the real session on first use instead. Only a
   * definite "missing" verdict from the harness probe counts as absent —
   * harnesses without the probe, and probe errors, keep the historical
   * publish-immediately behavior.
   */
  private async sharedSessionExistsOnServer(sessionRef: string, workflow: WorkflowDefinition): Promise<boolean> {
    const resumeSession = this.harness.resumeSession
    if (typeof resumeSession !== "function") return true
    let agentRef = ""
    const entry = workflow.nodes[workflow.entry]
    if (entry && "agent" in entry) agentRef = entry.agent
    else {
      for (const node of Object.values(workflow.nodes)) {
        if ("agent" in node) {
          agentRef = node.agent
          break
        }
      }
    }
    try {
      const state = await resumeSession.call(this.harness, { ref: sessionRef, agentRef, metadata: {}, shared: true })
      return state !== "missing"
    } catch {
      return true
    }
  }

  /** Repairs a shared-session binding lost between admission writes. */
  private async ensureRunSharedSession(
    run: RunRecord,
    sessionID: string | undefined,
    contextID: string | undefined,
  ): Promise<void> {
    if ((run.workflowSnapshot.executionMode ?? "multi") !== "single") return
    if (await this.store.getRunSharedSession(run.project.id, run.runID) !== undefined) return
    const effectiveContextID = contextID ??
      (await this.store.getRunContext(run.project.id, run.runID))?.contextID
    const resolved = await this.resolveSharedSession(sessionID, effectiveContextID, run.workflowSnapshot)
    await this.store.putRunSharedSession(run.project.id, run.runID, {
      schemaVersion: 1, sessionRef: resolved.sessionRef, source: resolved.source, at: this.now(),
    })
  }

  /** Repairs a run admitted just before a crash between the run write and its context sidecar. */
  private async ensureRunContext(run: RunRecord, contextID: string | undefined): Promise<void> {
    if (contextID === undefined) return
    if (await this.store.getRunContext(run.project.id, run.runID) !== undefined) return
    await this.store.putRunContext(run.project.id, run.runID, { schemaVersion: 1, contextID })
  }

  private async startExisting(run: RunRecord): Promise<void> {
    if (run.status === "running" || run.status === "pausing" || run.status === "blocked") {
      await this.runner.start(run.project.id, run.runID, { recovery: true }).catch((error) => {
        if (!(error instanceof RunOwnershipError)) throw error
      })
    }
  }

  private inProject(run: RunRecord): boolean {
    return run.project.id === this.project.id && run.project.canonical === this.project.canonical
  }

  private ensureProject(run: RunRecord): void {
    if (!this.inProject(run)) throw new RunNotFoundError(run.runID)
  }

  private async ownership(run: RunRecord): Promise<{ owned: boolean; harness?: RunHarness; readOnly?: true }> {
    const owner = await this.store.getRunHarness(this.project.id, run.runID)
    const access = runHarnessAccess(owner, this.harness.capabilities)
    if (!access.owned) {
      return {
        owned: false,
        ...(access.harness === undefined ? {} : { harness: access.harness }),
        readOnly: true,
      }
    }
    if (await this.runner.ownedByOtherController(run)) {
      return {
        owned: false,
        ...(owner === undefined ? {} : { harness: owner }),
        readOnly: true,
      }
    }
    return { owned: true }
  }

  harnessCapabilities(): HarnessCapabilities {
    return HarnessCapabilitiesSchema.parse(this.harness.capabilities)
  }

  async supervision(): Promise<ReturnType<typeof supervisionOutput>> {
    const runs = await this.store.listAllRuns(this.project.id)
    return supervisionOutput(this.project, runs, this.now())
  }

  async listRuns(status?: RunStatus, limit = 50): Promise<RunSummary[]> {
    const runs = await this.store.listRuns(this.project.id)
    const visible = runs
      .filter((run) => run.project.id === this.project.id && run.project.canonical === this.project.canonical)
      .filter((run) => status === undefined || run.status === status)
      .slice(0, Math.max(1, Math.min(limit, 200)))
    return Promise.all(visible.map((run) => this.summaryView(run)))
  }

  /**
   * Finds the run admitted for one client request identity. The idempotency
   * index is the fast path; the paginated project inventory covers the crash
   * window between the durable run record and that index. `undefined` is a
   * positive result: the complete project inventory has no such request.
   * Storage failures throw instead, so an unreadable lookup is never reported
   * as non-admission.
   */
  async findRun(requestID: string): Promise<RunSummary | undefined> {
    if (requestID.length === 0 || requestID.length > 128) {
      throw new InvalidStateError("requestID must be between 1 and 128 characters")
    }
    const projectID = this.project.id
    const idemHash = sha256(requestID)
    const indexedID = await this.store.getIdempotency(projectID, idemHash)
    if (indexedID !== undefined) {
      const indexed = await this.store.getRun(projectID, indexedID)
      if (indexed?.requestID !== requestID) {
        // The index proves an admission, so a missing or mismatched record is
        // unreadable evidence, not a positive non-admission result.
        throw new StateCorruptionError(
          StorageKeys.idem(projectID, idemHash),
          `idempotency index for request ${requestID} does not resolve to its run`,
        )
      }
      if (!this.inProject(indexed)) {
        throw new StateCorruptionError(
          StorageKeys.run(projectID, indexed.runID),
          `run ${indexed.runID} for request ${requestID} belongs to another canonical project`,
        )
      }
      return this.summaryView(indexed)
    }
    const run = (await this.store.listAllRuns(projectID)).find((item) => item.requestID === requestID)
    if (run === undefined) return undefined
    if (!this.inProject(run)) {
      throw new StateCorruptionError(
        StorageKeys.run(projectID, run.runID),
        `run ${run.runID} for request ${requestID} belongs to another canonical project`,
      )
    }
    return this.summaryView(run)
  }

  private async summaryView(run: RunRecord): Promise<RunSummary> {
    const ownership = await this.ownership(run)
    return {
      ...summaryOf(run),
      ...(ownership.harness === undefined ? {} : { harness: ownership.harness }),
      ...(ownership.readOnly ? { readOnly: true as const } : {}),
    }
  }

  async getRun(runID: string): Promise<RunDetail> {
    const run = await this.store.getRun(this.project.id, runID)
    if (!run) throw new WorkflowNotFoundError(runID)
    this.ensureProject(run)
    const steps = activeSteps(run)
    const currentSteps = (await Promise.all(steps.map((step) => this.store.getStep(this.project.id, run.runID, step.stepID))))
      .filter((step): step is StepRecord => step !== undefined)
    const blockers = await Promise.all(blockersOf(run).map(async (blocker) => {
      const branch = run.execution!.branches.find((item) => item.blocker === blocker)
      if (!branch) return blocker
      const node = definitionOf(run, branch.workflowID).nodes[branch.nodeID]
      if (!node || !("human" in node) || !node.review) return blocker
      const contentStep = !branch.joined && node.review === "content" ? branch.previous.at(-1) : undefined
      const content = contentStep ? await this.reviewContent(run.runID, contentStep) : undefined
      return {
        ...blocker,
        review: {
          gateID: reviewGateID(run, branch),
          type: node.review,
          ...(content === undefined ? {} : { content }),
        },
      }
    }))
    const ownership = await this.ownership(run)
    const pendingPermissions = ownership.owned ? await this.runner.livePermissions(run) : run.pendingPermissions
    const controls = runControls(run, { owned: ownership.owned, pendingPermissions })
    return {
      run,
      currentStep: currentSteps.find((step) => step.stepID === steps[0]?.stepID) ?? null,
      currentSteps,
      blockers,
      pendingPermissions,
      mermaid: renderMermaid(buildGraph(run.workflowSnapshot)),
      resumable: controls.canResume,
      executionElapsedMs: executionElapsed(run, this.now()),
      executionBudgetMs: executionBudget(run),
      ...(recoveryCheckpointRequiresConfirmation(run)
        ? { recoveryRequiresConfirmation: true as const } : {}),
      ...(ownership.harness === undefined ? {} : { harness: ownership.harness }),
      ...(ownership.readOnly ? { readOnly: true as const } : {}),
    }
  }

  private async reviewContent(runID: string, stepID: string): Promise<string | undefined> {
    const step = await this.store.getStep(this.project.id, runID, stepID)
    if (step?.status !== "completed" || step.agentID === "human") return undefined
    return step.result?.summary
  }

  async getRunGraph(runID: string): Promise<ReturnType<typeof buildRunGraph>> {
    const run = await this.requireRun(runID)
    const ownership = await this.ownership(run)
    const permissions = ownership.owned ? await this.runner.livePermissions(run) : run.pendingPermissions
    return buildRunGraph(run, permissions, ownership.harness, ownership.readOnly === true)
  }

  async getRunStep(runID: string, stepID: string): Promise<StepRecord> {
    const run = await this.store.getRun(this.project.id, runID)
    if (!run) throw new WorkflowNotFoundError(runID)
    this.ensureProject(run)
    const step = await this.store.getStep(this.project.id, runID, stepID)
    if (!step) throw new InvalidStateError(`step not found: ${stepID}`)
    return step
  }

  async pauseRun(runID: string, requestID: string, expectedRevision: number): Promise<RunSummary> {
    const run = await this.requireRun(runID)
    const updated = await this.runner.pause(this.project.id, run.runID, expectedRevision, requestID)
    return summaryOf(updated)
  }

  async resumeRun(
    runID: string,
    requestID: string,
    expectedRevision: number,
    confirmRetry = false,
  ): Promise<RunSummary> {
    const run = await this.requireRun(runID)
    const updated = await this.runner.resume(this.project.id, run.runID, expectedRevision, requestID, confirmRetry)
    return summaryOf(updated)
  }

  async respondRun(
    runID: string,
    requestID: string,
    expectedRevision: number,
    decision: HumanDecision,
  ): Promise<RunSummary> {
    const run = await this.requireRun(runID)
    const updated = await this.runner.respond(this.project.id, run.runID, expectedRevision, requestID, decision)
    return summaryOf(updated)
  }

  async cancelRun(runID: string, requestID: string, expectedRevision: number): Promise<RunSummary> {
    const run = await this.requireRun(runID)
    const updated = await this.runner.cancel(this.project.id, run.runID, expectedRevision, requestID)
    return summaryOf(updated)
  }

  /**
   * Permanently deletes a run record and its run-scoped sidecars. Terminal
   * runs are deleted directly; a blocked or paused run is cancelled first
   * (active native work is interrupted and reconciled) and then deleted, so
   * a stopped run never has to be cancelled and deleted in two steps.
   * Running and pausing runs are rejected. Native sessions and conversation
   * history are never touched. Because the idempotency index entry is
   * removed with the run, the same client requestID may start a fresh run
   * afterwards.
   */
  async deleteRun(runID: string, expectedRevision: number): Promise<{ deleted: true }> {
    const run = await this.requireRun(runID)
    const owner = await this.store.getRunHarness(this.project.id, run.runID)
    const access = runHarnessAccess(owner, this.harness.capabilities)
    if (!access.owned) throw new NotResumableError(access.message)
    if (await this.runner.ownedByOtherController(run)) throw new RunOwnershipError()
    if (run.revision !== expectedRevision) throw new RevisionConflictError(run.revision)
    if (run.status === "blocked" || run.status === "paused") {
      await this.runner.cancel(this.project.id, run.runID, run.revision, newRequestID())
    } else if (!isTerminalStatus(run.status)) {
      throw new InvalidStateError(
        "only a completed, failed, cancelled, blocked, or paused run can be deleted; cancel a running run first",
      )
    }
    if (!(await this.store.deleteRun(this.project.id, run.runID))) {
      throw new WorkflowNotFoundError(runID)
    }
    return { deleted: true }
  }

  /**
   * Idempotently deactivate session reuse for one opaque task context in this
   * project. Never deletes native sessions or conversation history.
   */
  async retireContext(contextID: string): Promise<{ retired: true }> {
    if (contextID.length === 0 || contextID.length > 128) {
      throw new InvalidStateError("contextID must be between 1 and 128 characters")
    }
    await this.store.retireContext(this.project.id, contextHash(contextID), this.now())
    return { retired: true }
  }

  async recover(): Promise<void> {
    await this.runner.recoverProject(this.project.id, this.project.canonical, this.project.directory)
  }

  private async requireRun(runID: string): Promise<RunRecord> {
    const run = await this.store.getRun(this.project.id, runID)
    if (!run) throw new WorkflowNotFoundError(runID)
    this.ensureProject(run)
    return run
  }
}

export { RevisionConflictError }
