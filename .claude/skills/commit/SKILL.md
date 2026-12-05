---
name: commit
description: Write a commit message for the current changes in flink-kafka-lab in the "FLINK-#: <summary>" format and show it to the user. Use when the user runs /commit or asks for a commit message. Only drafts the message; never stages, commits or pushes.
allowed-tools: Bash(git status:*), Bash(git diff:*), Bash(git log:*), Bash(git branch:*), Bash(git rev-parse:*), Bash(git show:*)
---

# Commit message

Draft a commit message for the current changes of `flink-kafka-lab` and give it to the user.

## Hard rules

- **Read-only.** Never run `git add`, `git commit`, `git push`, `git reset`, `git stash`, `git checkout`/`git switch`
  or anything else that changes the repository. The user commits themselves.
- Nothing changed → say so in one line and stop.

`$ARGUMENTS` (optional, combinable):

| Argument | Meaning |
|---|---|
| _(empty)_ | Describe everything currently changed (staged + unstaged + new files). |
| `staged` | Describe only what is already staged. |
| `az` | Write the message in Azerbaijani instead of English. |
| `FLINK-12` | Use this ticket key instead of the one from the branch name. |
| any other text | Treat it as a hint about what the change is about. |

## 1. Collect context

Run these together:

```bash
git branch --show-current
git status --porcelain=v1
git diff --stat && git diff                     # unstaged
git diff --cached --stat && git diff --cached   # staged
git log -n 15 --pretty=format:'%s'
```

Read the actual diff, not just file names: the message describes **behaviour**, not files. Read new (untracked)
files directly. Ignore `build/`, `.gradle/`, `.idea/`, `*.iml`, `*.log`. If any of them show up as changed and not
ignored, warn the user in one line that they should not be committed.

## 2. Ticket key

1. From `$ARGUMENTS` if it contains a `FLINK-\d+` token (case-insensitive).
2. Otherwise from the branch name, case-insensitive: `feature/flink-1` → `FLINK-1`. Always uppercase it.
3. If neither yields a key (e.g. on `master`), write the message without a prefix and say so.

## 3. Message format

```
FLINK-1: Add word-count endpoint backed by embedded Flink

- POST /api/word-count takes a .txt file and runs a BATCH WordCount on a local mini-cluster
- print() sends (word,count) pairs to the app console; the response returns them sorted
- Give the job an empty pipeline.classpaths entry so it also runs from the Spring Boot fat jar
```

- Subject: `<TICKET>: <imperative summary>`, ≤ 72 characters, no trailing dot. English by default.
- Body only when there is more than one meaningful point: `- ` bullets, one fact per line, ~100 chars wide,
  saying *what changed and why*.
- No filler ("update files", "fix bug", "changes"). No `Co-Authored-By` or other trailer: the user authors the commit.
- If the changes are clearly two unrelated pieces of work, give two messages and say which files belong to each.

## 4. Output

Reply with:

1. The message in a fenced ```text block, ready to copy.
2. One short line: paste it into IntelliJ's Commit window (or `git commit`).

Nothing else: no diff summary, no file list. Answer in the user's language (Azerbaijani) around the message.
