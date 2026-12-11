# Implementer Prompt Template

Spawn from the feature checkout with `harness: "auto"` and no `model` or `effort` on first dispatch.

```
spawn_agent:
  agent: "implementer"
  name: "task-N-[slug]"
  cwd: [feature checkout]
  review: true
  checks:
    - "cmd:test -f .cargo/config.toml"
    - "cmd:[acceptance command, e.g. cargo test -p so-supervisor]"
    - "cmd:test -z \"$(git status --porcelain)\""
  output_schema: [implementer result schema below]
  wait: false
  prompt: |
    You are implementing Task N: [task name]

    ## Task Description
    [FULL TEXT of task from plan: goal, acceptance criteria, out-of-scope. Do not make the subagent read the plan file.]

    ## Context
    [Where this fits, dependencies, architectural context, file pointers]

    ## Acceptance
    These commands run as review-gate checks when you finish; make them pass first:
    [list acceptance commands]

    ## Instructions
    - Ask before starting or while working if anything is unclear; do not guess.
    - Implement exactly what is specified (follow TDD if required), follow existing patterns without unrelated restructuring, self-review for completeness/quality/YAGNI/real tests, and commit your work.
    - Stop and report `BLOCKED` or `NEEDS_CONTEXT` if the task requires unanticipated architectural changes or you are stuck.
```

**Checks:** Each `cmd:` runs via `sh -c` in the worktree (10-minute limit). Keep acceptance commands crate-scoped.

## Implementer result schema

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["status", "summary", "tests", "files", "concerns"],
  "properties": {
    "status": { "enum": ["DONE", "DONE_WITH_CONCERNS", "BLOCKED", "NEEDS_CONTEXT"] },
    "summary": { "type": "string" },
    "tests": { "type": "string" },
    "files": { "type": "array", "items": { "type": "string" } },
    "concerns": { "type": "string" }
  }
}
```

**Native fallback:** Dispatch `prompt` with `Agent(subagent_type: implementer-haiku | implementer-sonnet, description: "Implement Task N: [task name]")`, add `Work from: [directory]`, and drop `spawn_agent` fields, review-gate check wording, and the schema.
