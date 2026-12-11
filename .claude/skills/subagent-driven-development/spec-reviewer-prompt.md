# Spec Compliance Reviewer Prompt Template

Get `worktree` and `diff.base` from `get_run(implementer_run, diff: true)`.

```
spawn_agent:
  agent: "spec-reviewer"
  name: "task-N-spec-review"
  cwd: [implementer worktree]
  output_schema: [spec review schema below]
  wait: false
  prompt: |
    Review whether the implementation matches its specification.

    ## What Was Requested
    [FULL TEXT of task requirements]

    ## What Implementer Claims They Built
    [From the implementer's result]

    ## Git Range to Review
    **Base:** [diff.base]
    **Head:** HEAD of your worktree (branch [implementer branch])

    ```bash
    git diff --stat [diff.base]..HEAD
    git diff [diff.base]..HEAD
    ```

    ## Earlier Findings
    [Issues from the previous spec review round, or "None: first review."]

    ## Instructions
    Do not trust the implementer's report. Read the code and compare line-by-line against the requirements for missing requirements, extra/unrequested work, and misunderstandings.
    Set `compliant: true` only when everything matches; list each issue with a `path:line` location.
```

## Spec review schema

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["compliant", "issues"],
  "properties": {
    "compliant": { "type": "boolean" },
    "issues": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["kind", "location", "problem"],
        "properties": {
          "kind": { "enum": ["missing", "extra", "misunderstood"] },
          "location": { "type": "string" },
          "problem": { "type": "string" }
        }
      }
    }
  }
}
```

**Native fallback:** Dispatch `prompt` with `Agent(subagent_type: spec-reviewer, description: "Review spec compliance for Task N")` using `BASE_SHA..HEAD_SHA` and requesting `✅ Spec compliant` or `❌ Issues found` with `file:line` references instead of the schema.
