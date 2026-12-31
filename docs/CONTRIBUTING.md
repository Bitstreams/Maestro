# Maestro — Contributing

How commits are written and branches merged. The version is computed from the commit history ([SPEC §2.7](SPEC.md#27-versioning--build-provenance)), so both decide the release number.

---

## Commits

Messages follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/):

```
<type>(<scope>): <description>

<body>

<footers>
```

- **Type.** `feat` (a feature) bumps the minor version and `fix` (a bug fix) the patch version. Other types, such as `docs`, `refactor`, `perf`, `style`, `ci` and `chore`, leave it alone.
- **Scope.** Optional. The part of the code that changes, usually a crate without its `maestro-` prefix.
- **Breaking changes.** A `!` before the colon, or a `BREAKING CHANGE:` footer, bumps the major version. A change is breaking when existing experiments, topologies, commands or scripts that read the output stop working.
- **Body and footers.** Optional. The body explains the change; a footer can close an issue.

For example, `fix(lnd): fail update_policy when LND refuses a value`.

---

## Merges

A branch gets a pull request, which runs CI on it, and is then merged with `git merge --no-ff`. That way it counts once in the version, as its biggest change. After a fast-forward or a rebase, each of its commits would count; after a squash, only the pull request's title.

The merge commit's message replaces git's default. It has the type `merge`, the branch's name as scope, and a description of the branch as a whole. The LDK branch, for example, was merged as `merge(ldk): add LDK as a third node backend`.
