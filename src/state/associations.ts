import { sha256 } from "../util/hash.js"
import { StorageKeys } from "./keys.js"
import type { ProjectIdentity, SessionAssociation } from "./types.js"

export type SessionAssociationIdentity = {
  scope: string
  project: ProjectIdentity
  harnessID: string
  workflowID: string
  callPath: string[]
  nodeID: string
  agentID: string
}

function canonical(identity: SessionAssociationIdentity): string {
  return JSON.stringify([
    identity.scope,
    identity.project.id,
    identity.project.canonical,
    identity.project.directory,
    identity.harnessID,
    identity.workflowID,
    identity.callPath,
    identity.nodeID,
    identity.agentID,
  ])
}

export function sessionAssociationHash(identity: SessionAssociationIdentity): string {
  return sha256(canonical(identity))
}

/**
 * Stable continuity token stored with the native session. It is derived from the
 * same identity tuple that selects the association, so an agent/profile or node
 * change cannot accidentally resume an unrelated conversation.
 */
export function sessionContinuityKey(identity: SessionAssociationIdentity): string {
  return sha256(`flowgraph-session-continuity\u0000${canonical(identity)}`)
}

export function sessionAssociationKey(identity: SessionAssociationIdentity): string {
  return StorageKeys.sessionAssociation(identity.project.id, identity.scope, sessionAssociationHash(identity))
}

export function sessionAssociationIdentity(record: SessionAssociation): SessionAssociationIdentity {
  return {
    scope: record.scope,
    project: record.project,
    harnessID: record.harnessID,
    workflowID: record.workflowID,
    callPath: record.callPath,
    nodeID: record.nodeID,
    agentID: record.agentID,
  }
}

export function contextScope(contextID: string): string {
  return `context:${sha256(contextID)}`
}

export function contextHash(contextID: string): string {
  return sha256(contextID)
}

export function runScope(runID: string): string {
  return `run:${runID}`
}

/**
 * Identity of the one shared native session for `executionMode: single`.
 * Deliberately excludes workflow, call path, node, and agent: every step in
 * the scope is a sequential turn on the same session, and agent/model
 * switching is the adapter's per-turn concern, not a session boundary.
 */
export type SharedSessionAssociationIdentity = {
  scope: string
  project: ProjectIdentity
  harnessID: string
}

function sharedCanonical(identity: SharedSessionAssociationIdentity): string {
  return JSON.stringify([
    identity.scope,
    identity.project.id,
    identity.project.canonical,
    identity.project.directory,
    identity.harnessID,
  ])
}

export function sharedSessionAssociationHash(identity: SharedSessionAssociationIdentity): string {
  return sha256(sharedCanonical(identity))
}

export function sharedSessionAssociationKey(identity: SharedSessionAssociationIdentity): string {
  return StorageKeys.sharedSessionAssociation(
    identity.project.id,
    identity.scope,
    sharedSessionAssociationHash(identity),
  )
}
