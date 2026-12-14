// `nano work --auto`: external-agent task detection and opt-out parsing from BPMN XML. Moved from c8ctl-plugin.js (work harness base layer, issue #496).

import { AGENT_TASK_NS } from './task-envelope.mjs';

// Single-convention agent-task marker (issue #235): every external agent task
// carries the ONE canonical eligibility flag
//
//     <zeebe:agentDefinition agentType="external" />
//
// inside its `extensionElements` (nano-workforce enforces it via
// `agent-marker.test.ts`; registered in its `app/contracts.ts`). This replaces the
// former dual `--auto` detection — the `@nanobpm/agentic` linked-prompt `agentic`
// flag OR the pre-#203 `io.nanobpm.agentTask` `<zeebe:header>` fallback — with the
// single marker every external agent task already declares. Behaviour change: a
// prompt-bearing task WITHOUT the external marker is no longer auto-discovered
// (safe for nano-workforce, where every `senior:*` task carries the marker).
//
// Preferred long-term derivation is a package-supplied `external` flag on each
// `scanTaskDefinitions` leaf ("derivation over duplication"); until the package
// exposes it, this self-contained supplement scan answers "is this leaf an
// external agent task?" and `scanAgentTaskLeaves` prefers `leaf.external` when
// present, falling back to it. The authoritative task-type / process derivation
// still comes from `scanTaskDefinitions`.
//
// True when `body` (a service task's inner XML) declares a
// `<zeebe:agentDefinition agentType="external">` element (attribute order and
// quote style tolerated). Compiled once — called per matched `<serviceTask>`
// during `--auto` scans, so recompiling per call would allocate needlessly.
// CASE-SENSITIVE by design: XML attribute values are case-sensitive and the
// convention specifies the literal `external`, so `agentType="External"`/`"EXTERNAL"`
// is NOT the canonical marker and must not auto-enrol a non-conforming task.
// Boundaries are anchored on XML whitespace / tag termination, NOT `\b`
// (a word boundary): `agentDefinition\b` would also match a foreign element
// like `<zeebe:agentDefinition-extra …>`. Require `[\s/>]` after the element
// name so only the canonical marker enrols a task. Attribute matching is
// QUOTE-AWARE (`parseXmlAttrs`, not a raw substring scan): a naive
// `\sagentType\s*=\s*"external"` would also fire on `agentType='external'`
// nested inside ANOTHER attribute's quoted value (e.g.
// `description="text agentType='external'"`), auto-enrolling a non-conforming
// task; parsing the element's attributes left-to-right and reading the real
// unqualified `agentType` avoids that (and naturally rejects a prefixed
// `other:agentType`). Compiled once — called per matched `<serviceTask>` during
// `--auto` scans, so recompiling per call would allocate needlessly.
export const AGENT_DEFINITION_RE = /<(?:\w+:)?agentDefinition(?=[\s/>])([^>]*)>/g;
export function serviceTaskIsExternalAgent(body) {
  const src = String(body || '');
  AGENT_DEFINITION_RE.lastIndex = 0;
  let m;
  while ((m = AGENT_DEFINITION_RE.exec(src)) !== null) {
    if (parseXmlAttrs(m[1]).agentType === 'external') return true;
  }
  return false;
}

// Opt-out namespace (issue #235): an external agent task authored with
//
//     <zeebe:property name="io.nanobpm.agentTask.autoSubscribe" value="false" />
//
// is EXCLUDED from the `--auto` set — served only by explicit subscription
// (`--job-type`/profile, unioned unchanged with `autoTypes`). Only the exact
// `value="false"` opts out (fail-safe: any other value, or absence, auto-subscribes).
export const AGENT_TASK_AUTO_SUBSCRIBE_PROP = `${AGENT_TASK_NS}.autoSubscribe`;

// Parse a raw element attribute string (`name="…" other='…'`) into a
// `{ name: value }` map, walking LEFT-TO-RIGHT and consuming each COMPLETE quoted
// value so text INSIDE one attribute's value can never be mistaken for a separate
// attribute. This is the quote-aware core both the external-marker and the
// auto-subscribe-opt-out scans read through: a plain "search the whole string for
// `key=…`" would match e.g. `value='false'` embedded in another attribute's
// quoted value and misclassify the element. First occurrence wins (XML attribute
// names are unique). Attribute NAMES may be namespace-prefixed and carry XML name
// chars (`:`/`-`/`.`); values hold any non-quote text. Case-sensitive: XML
// attribute names are case-sensitive and the conventions here are literal.
export function parseXmlAttrs(attrs) {
  const out = Object.create(null);
  const re = /([:\w.\-]+)\s*=\s*(["'])([\s\S]*?)\2/g;
  let m;
  while ((m = re.exec(String(attrs || ''))) !== null) {
    if (!(m[1] in out)) out[m[1]] = m[3];
  }
  return out;
}

// Read a named attribute's value from a raw element's attribute string
// (`name="…"`/`name='…'`), quote-style and order tolerant; undefined when absent.
// Quote-aware (via `parseXmlAttrs`): only a REAL attribute matches, so neither a
// `\b`-style boundary trick (`other-name`) NOR text nested inside another
// attribute's quoted value can masquerade as the canonical `name`/`value`.
// Case-sensitive: XML attribute names are case-sensitive and the convention is literal.
export function readXmlAttr(attrs, key) {
  return parseXmlAttrs(attrs)[key];
}

// True when `body` (a service task's inner XML) declares a
// `<zeebe:property name="io.nanobpm.agentTask.autoSubscribe" value="false">` —
// attribute order tolerated (name/value read independently). Fail-safe: only the
// literal `false` opts out.
export function serviceTaskOptsOutOfAutoSubscribe(body) {
  const src = String(body || '');
  if (!src.includes(AGENT_TASK_AUTO_SUBSCRIBE_PROP)) return false;
  // `property(?=[\s/>])` (not `property\b`): a `\b` boundary would also match a
  // foreign element named `<zeebe:property-extra …>`, which — if it carried the
  // same `name`/`value` attributes — could wrongly opt a task out. Require XML
  // whitespace or tag termination right after the exact element name.
  // CASE-SENSITIVE (no `i` flag): XML element names are case-sensitive and the
  // convention specifies the literal `property`, so a non-canonical `<zeebe:Property …>`
  // is NOT the opt-out element and must not remove a task from `--auto`.
  const propRe = /<(?:\w+:)?property(?=[\s/>])([^>]*?)\/?>/g;
  let m;
  while ((m = propRe.exec(src)) !== null) {
    if (readXmlAttr(m[1], 'name') !== AGENT_TASK_AUTO_SUBSCRIBE_PROP) continue;
    if (readXmlAttr(m[1], 'value') === 'false') return true;
  }
  return false;
}

// Strip XML comments (`<!-- … -->`) and CDATA sections (`<![CDATA[ … ]]>`) from a
// fragment so marker/property detection never fires on INERT text: a commented-out
// or CDATA-wrapped `agentDefinition`/`autoSubscribe` is not a live declaration and
// must not auto-enrol (or silently suppress) a task.
export function stripXmlCommentsAndCdata(s) {
  return String(s || '')
    .replace(/<!--[\s\S]*?-->/g, '')
    .replace(/<!\[CDATA\[[\s\S]*?\]\]>/g, '');
}

// Walk `xml` collecting the service-task element ids whose inner body satisfies
// `predicate(body)`, correlating back to `scanTaskDefinitions` leaves by
// `elementId`. Shared by the external-marker and auto-subscribe-opt-out scans.
export function serviceTaskElementIds(xml, guardSubstring, predicate) {
  const ids = new Set();
  const raw = String(xml || '');
  // Cheap guard on the RAW document: skip the full `<serviceTask>` walk when the
  // document cannot possibly match, so `--auto` enrolment loops don't parse every
  // deployed definition needlessly. (A marker that appears ONLY inside a comment/
  // CDATA still passes this guard, but the strip below then correctly drops it.)
  if (guardSubstring && !raw.includes(guardSubstring)) return ids;
  // Strip comments/CDATA from the WHOLE document BEFORE matching serviceTasks: a
  // marker/property inside a comment or CDATA is inert and must not drive enrolment
  // or opt-out, AND an inert `</serviceTask>` inside a comment/CDATA would otherwise
  // truncate the non-greedy task-body capture at that fake close — hiding a real
  // marker/property later in the same task (silently omitting it from `--auto`).
  const src = stripXmlCommentsAndCdata(raw);
  const taskRe =
    /<(?:\w+:)?serviceTask\b[^>]*?\bid\s*=\s*(["'])(.*?)\1[^>]*?>([\s\S]*?)<\/(?:\w+:)?serviceTask>/g;
  let m;
  while ((m = taskRe.exec(src)) !== null) {
    if (predicate(m[3])) ids.add(m[2]);
  }
  return ids;
}

// The set of service-task element ids in `xml` carrying the external-agent
// marker (`<zeebe:agentDefinition agentType="external">`).
export function externalAgentElementIds(xml) {
  return serviceTaskElementIds(xml, 'agentDefinition', serviceTaskIsExternalAgent);
}

// Decision tasks: an external agent task authored with
//
//     <zeebe:property name="io.nanobpm.agentTask.protocol" value="decide" />
//
// is answered by a `protocol: decide` worker (one `nano-coder --decide -` run,
// decide.mjs). Under `--auto` a decide worker serves ONLY these tasks and every
// other worker skips them, so neither runs the other's jobs.
export const AGENT_TASK_PROTOCOL_PROP = `${AGENT_TASK_NS}.protocol`;

// True when `body` (a service task's inner XML) declares the decide protocol.
export function serviceTaskIsDecision(body) {
  const src = String(body || '');
  if (!src.includes(AGENT_TASK_PROTOCOL_PROP)) return false;
  const propRe = /<(?:\w+:)?property(?=[\s/>])([^>]*?)\/?>/g;
  let m;
  while ((m = propRe.exec(src)) !== null) {
    if (readXmlAttr(m[1], 'name') !== AGENT_TASK_PROTOCOL_PROP) continue;
    if (readXmlAttr(m[1], 'value') === 'decide') return true;
  }
  return false;
}
