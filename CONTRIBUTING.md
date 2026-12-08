# Contributing to control-plane

Small, tested changes are the easiest to merge. Pick an issue labelled [good first issue](https://github.com/gerardrecinto/control-plane/labels/good%20first%20issue) or [help wanted](https://github.com/gerardrecinto/control-plane/labels/help%20wanted), and comment so nobody else starts the same one. If you want to change something that has no issue, open one first.

## Run the tests

```
go vet ./...
go test -race -count=1 ./...
go run ./cmd/cpdemo
```

CI runs the same commands. A change is ready when they pass.

## What a good pull request has

- One change. A bug fix and a refactor are two pull requests.
- A test that fails without your change and passes with it.
- A short description in plain words: what changed, why, and what you ran.
- If you change behavior, update the README or the table that describes it.
- If you change what the CLI prints or decides, update the page in `site/index.html` too. The page runs the same rules in JavaScript and should match the CLI.

## Be honest in the docs

Each README says what is verified and what is not. If your change adds something you could not test for real (a live cloud, real hardware), say so in the pull request and the README.

## Style

Plain, short sentences in comments and docs. No new dependencies unless the issue asks for one.

Questions are welcome in the issue.
