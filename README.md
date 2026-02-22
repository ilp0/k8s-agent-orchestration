# Kubernetes Jobs as AI Agent Primitives

Architectural patterns for running parallel AI coding agents as Kubernetes Jobs.

The [whitepaper](whitepaper.md) is a blueprint — enough detail for an AI coding agent to read it and build the system on a new cluster. This README covers the thinking behind it.

Blog post: [Orchestrating AI Agents on Kubernetes](https://0m.fi/#/blog/orchestrating-ai-agents-on-kubernetes)

## The Problem

AI coding agents can analyze code, write tests, generate projects, and execute commands autonomously. When the workload becomes "run this prompt against many different inputs," the problem shifts from AI to infrastructure: dispatch, isolation, resource limits, timeout enforcement, result collection.

Thread pools, task queues, serverless functions — they all work, but each requires you to build isolation, resource limits, timeout enforcement, and cleanup yourself. Kubernetes Jobs give you all of that as a single primitive.

The pattern is coding CLI-agnostic — anything that accepts a prompt and produces structured output should work. The reference implementation uses Claude Code because the Claude Max plan gives flat-rate token access, which makes running many agents in parallel economically straightforward.

## The Core Idea

A K8s Job runs a container to completion and cleans up after itself. That maps directly to how an AI agent works: one task in, one result out, terminate. Everything else follows from this.

**Encode the task, not the code.** Each agent receives its task as a Base64-encoded JSON payload in an environment variable. Self-contained, atomic with the Job spec. No ConfigMaps to clean up, no shell escaping, no file coordination.

**Share results through storage, not APIs.** Agents write structured JSON to a shared persistent volume. The orchestrator reads from the same volume. The filesystem is the interface.

**Control concurrency in the orchestrator, not the cluster.** A Python loop tracks active Jobs and waits for a slot before dispatching the next one. No queue controllers, no CRDs:

```python
for brief in briefs:
    while len(active_jobs) >= max_concurrent:
        active_jobs = [j for j in active_jobs if not _job_finished(j)]
        if len(active_jobs) >= max_concurrent:
            time.sleep(poll_interval)
    job_name = _create_worker_job(brief, job)
    active_jobs.append(job_name)
```

**Clean up automatically.** `ttlSecondsAfterFinished` deletes completed Jobs. `backoffLimit: 0` prevents retries. `activeDeadlineSeconds` enforces hard timeouts. The cluster handles its own maintenance.

## Extending the Pattern

The base pattern — prompt template, parameter list, dispatch, collect — handles any bulk AI task. A few needs come up naturally on top of it.

**Severity-based budgeting.** Not all tasks need the same resources. A critical task gets more conversation turns and a longer timeout; a low-priority one gets fewer. The orchestrator applies this at dispatch time, per-task.

**Solution reusability.** Agents can create standalone scripts that run without AI on subsequent executions. First run pays the AI cost; every run after that is near-free.

**Dual-mode execution.** The same codebase supports local subprocesses for development and K8s Jobs for production. Lazy-load the K8s client; everything else stays the same.

## Failure Handling

Workers fail — model refusals, context window overflows, malformed output, timeouts. The system treats failure as a first-class result rather than an exceptional condition.

Each worker writes a result JSON regardless of outcome. The `status` field is one of `success`, `error`, or `timeout`. On failure, the `error` field captures the reason and `raw_output` preserves whatever the agent produced. The orchestrator's aggregate report counts successes, failures, and timeouts at a glance.

K8s-level failures (OOMKilled, deadline exceeded) are observable through standard `kubectl` tooling. Workers that exceed `activeDeadlineSeconds` are terminated by the kubelet and recorded as timeouts. Worker container logs persist for the lifetime of the pod (governed by `ttlSecondsAfterFinished`).

## Files

- [`whitepaper.md`](whitepaper.md) — Full architectural blueprint (~3500 words). Covers the six core patterns, two reference implementations (generic orchestrator + domain-specific vulnerability scanner), design trade-offs, security model, and an implementation checklist.

## Building a PDF

```bash
pandoc whitepaper.md -o whitepaper.pdf
```

## Author

Written by Ilpo Loikkanen with AI assistance. The ideas are mine; the tooling helped express them.
