@AGENTS.md

# Writing on GitHub

Applies to PR descriptions, PR review replies, issue comments and commit messages.

## Style

- Simple English. Short sentences. Plain words.
- No filler: no greetings, no thanks, no praise, no apologies, no restating the comment.
- Say the answer first, then the reason in one or two sentences.
- Use bullets only for real lists. No headings in a reply.
- No tables unless comparing numbers.
- Name exact files, steps, config keys and commits in backticks.
- Do not guess. If something is not checked, say "not checked".

## PR descriptions

Keep under about 25 lines. Use this shape:

```
<One or two sentences: what this PR does and why.>

## Changes
- <one line per change>

## Before merge
- [ ] <blocking item>

## Testing
- <what was run and the result>
```

Leave out background the reviewer already knows, file-by-file walkthroughs and long rationale.
Link to the related issue or PR instead of repeating it.

## Review replies

- One point per reply, a few lines at most.
- If the comment asked for a change: "Done in `<sha>`." plus one line if needed.
- If the comment asked a question: answer it, give the main reason, and stop. No summary of the
  whole design, no list of what else is planned.
- Include a number only when it decides the question, and give the number, not the query
  behind it.
- Agreeing is one line. Disagreeing is the reason plus the evidence, still a short paragraph.

## Posting

Always show the draft text to the user first. Only post, push or edit on GitHub after the user
says so.
