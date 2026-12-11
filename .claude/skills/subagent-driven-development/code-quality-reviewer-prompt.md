# Code Quality Reviewer Prompt Template

Dispatch per task only after spec compliance passes, and once for the final branch review.

```
spawn_agent:
  agent: "code-quality-reviewer"
  name: "task-N-quality-review"
  cwd: [implementer worktree; for the final review, the feature checkout]
  output_schema: [code quality schema below]
  wait: false
  prompt: |
    Review completed work against its requirements and code quality standards.

    ## What Was Implemented
    {DESCRIPTION}

    ## Requirements / Plan
    {PLAN_OR_REQUIREMENTS}

    ## Git Range to Review
    **Base:** {BASE}
    **Head:** {HEAD}

    ```bash
    git diff --stat {BASE}..{HEAD}
    git diff {BASE}..{HEAD}
    ```

    ## Earlier Findings
    {EARLIER_FINDINGS}

    ## What to Check
    - **Plan alignment & architecture:** Matches requirements; sound design, security, and integration with surrounding code.
    - **Code quality & decomposition:** One clear responsibility per file, testable independent units, follows plan file structure, proper error handling, type safety, DRY without premature abstraction, edge cases handled. Flag only file growth caused by this change, not pre-existing file sizes.
    - **Testing & readiness:** Tests verify real behavior (not mocks), cover edge cases, and pass; backward compatibility, migrations, and docs handled.

    ## Output Rules
    - Categorize issues by actual severity (`critical`, `important`, `minor`); acknowledge specific strengths; cite `file:line`, problem, why it matters, and fix for each issue.
    - Set `approved: true` only when no `critical` or `important` issue remains.
```

**Placeholders:**
- `{DESCRIPTION}`: task summary from the implementer's result
- `{PLAN_OR_REQUIREMENTS}`: full text of Task N (or plan goal and task list for final review)
- `{BASE}`: `diff.base` from `get_run(implementer_run, diff: true)` (or `git merge-base main HEAD` for final review)
- `{HEAD}`: `HEAD` of the reviewer's worktree (`HEAD_SHA` in native fallback)
- `{EARLIER_FINDINGS}`: issues from the previous quality review round, or `"None: first review."`

## Code quality schema

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["approved", "strengths", "issues", "recommendations", "assessment"],
  "properties": {
    "approved": { "type": "boolean" },
    "strengths": { "type": "array", "items": { "type": "string" } },
    "issues": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["severity", "location", "problem", "fix"],
        "properties": {
          "severity": { "enum": ["critical", "important", "minor"] },
          "location": { "type": "string" },
          "problem": { "type": "string" },
          "fix": { "type": "string" }
        }
      }
    },
    "recommendations": { "type": "array", "items": { "type": "string" } },
    "assessment": { "type": "string" }
  }
}
```

**Native fallback:** Dispatch `prompt` with `Agent(subagent_type: code-quality-reviewer, description: "Review code changes")`, use `BASE_SHA..HEAD_SHA`, drop the schema, and return Markdown (`Strengths`, `Issues` grouped by `Critical`/`Important`/`Minor`, `Recommendations`, `Assessment`).
