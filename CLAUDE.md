# Trade lakehouse

A portfolio and learning project: the owner must be able to explain every part of it in an
interview. The code already exists, so extend it in place rather than rebuilding it.
`docs/LEARNING_GUIDE.md` is the lesson plan; read the matching part before working on a topic.

## How we work

Teaching is **paused** until the owner says "start discussion". Until then, finish the work without
lessons, exercises or interview questions, and stop only to ask about installing software,
committing, pushing, or anything that needs the owner's login.

After "start discussion":

- Take one small step at a time. Explain it simply before changing code, then stop.
- After each step, ask one interview question, wait for the answer, and correct it.
- The owner tries the exercises first. Give hints before solutions.

## Rules

- Use free tools only.
- The machine runs Windows with 16 GB RAM. Give commands in PowerShell.
- Run ruff and pytest after every change:
  `.venv\Scripts\ruff check .` and `.venv\Scripts\python -m pytest`
- When a test fails, fix the code. Never weaken a test to make it pass.
- Never commit the `data/` folder.
- Use only synthetic or public data and code. Never use anything from
  any employer or client.
- Ask before every commit and every push to GitHub.
