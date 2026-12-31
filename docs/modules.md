# Reusable Modules

REPL bindings stay inside one workspace. When a helper proves useful across sessions or teammates, save it as a module. Modules are plain source files in your guest language with explicit discovery, explicit import, and explicit reload.

## Directory layout

Cant discovers modules by guest language in two locations:

| Guest | Project directory (repo) | Global directory (user) | Extension |
| --- | --- | --- | --- |
| Janet | `.agents/modules/janet/` | `~/.agents/modules/janet/` | `.janet` |
| Monty | `.agents/modules/python/` | `~/.agents/modules/python/` | `.py` |
| PsychoScript | `.agents/modules/javascript/` | `~/.agents/modules/javascript/` | `.js` |

This layout sits alongside `.agents/skills/` and `~/.agents/skills/` so project and personal agent tooling follow one convention.

## Precedence and conflicts

- **Project overrides global:** If both `.agents/modules/<lang>/foo.<ext>` and `~/.agents/modules/<lang>/foo.<ext>` exist, the project module wins. If the project file is unreadable or invalid, Cant does not silently fall back to the global copy.
- **Draft collisions fail closed:** If a private workspace draft has the same name as a project or global module, Cant reports an explicit conflict warning and offers neither. Inspect the draft (`modules/read`, `modules.read`, or `cant().modules.read`) and rename or remove one file.
- **Same-directory deduplication:** When a workspace's working directory is `$HOME`, Cant scans `~/.agents/modules/<lang>/` once as the project origin rather than double-counting it as global.

## Private workspace drafts

Before touching a repository checkout, agents can iterate on helpers in private `0600` files under `<Cant data dir>/modules/<opaque scope>/`.

- `modules/save` (or `modules.save` / `cant().modules.save`): Write a draft without executing it. Pass `basedOn = 0` to create a new draft, or the current opaque revision to update an existing one.
- `modules/read` and `modules/list`: Inspect draft source, revision, byte count, SHA-256, and absolute path.
- `modules/directory`: Ensure the scope's private draft directory exists and return its path so you can open drafts in your editor.
- `modules/discard`: Delete a specific draft revision (does not unload already-imported bindings).
- `modules/promote`: Publish a reviewed draft revision to a new `.agents/modules/<lang>/<name>.<ext>` file in the current checkout and retire that draft revision. Promotion never overwrites an existing file, creates a commit, or reloads the running REPL.

Drafts survive REPL resets, closes, and daemon upgrades.

## Writing, importing, and reloading

Discovery only parses declarations and docstrings. It never executes module code. On the first evaluation or an empty `op="search"`, Cant lists available module namespaces under `Project:`, `Global:`, and `Workspace:`. Describe an export (`op="describe"`) to check its origin, source path, signature, SHA-256, and loaded state before importing.

### Janet

Use top-level `defn` forms with literal docstrings and plain positional parameters:

```janet
# .agents/modules/janet/headings.janet
(defn find-headings "Return level-two headings in path." [path]
  (map (fn [m] (get m :text))
       (get (files/grep "^## " :path path) :matches)))
```

Import at top level, call by namespace, and reload explicitly after reviewing edits:

```janet
(import cant/headings)
(headings/find-headings "README.md")
(reload cant/headings)
```

### Monty (Python subset)

Use plain top-level `def` functions with positional parameters and a literal docstring (no decorators, default arguments, or type annotations). Call capabilities through `cant` inside functions:

```python
# .agents/modules/python/headings.py
def find_headings(path):
    "Return level-two headings in path."
    return [m.text for m in cant.files.grep("^## ", path=path).matches]
```

```python
from cant import headings
headings.find_headings("README.md")
cant.reload(headings)
```

### PsychoScript (JavaScript)

Use plain top-level `function` declarations with positional parameters and a literal string first (no `export` keyword or REPL globals). Call capabilities through `cant()`:

```js
// .agents/modules/javascript/headings.js
function findHeadings(path) {
  "Return level-two headings in path.";
  return cant().files.grep({ pattern: "^## ", path }).matches.map(m => m.text);
}
```

```js
import { headings } from "cant";
headings.findHeadings("README.md");
```

Reload in a standalone cell:

```js
import { headings } from "cant" with { reload: "true" };
```

## Safety and limits

- **No silent reload:** Edits on disk never replace already-imported bindings behind your back. If a reload fails to compile, the previous working bindings stay intact.
- **No replay on restore:** Restoring a workspace from a checkpoint restores imported bindings without re-running host calls.
- **Path containment:** Cant rejects symlinked checkout or `$HOME` roots and walks `.agents/modules/<lang>/` with `O_NOFOLLOW`, rejecting symlinked `.agents`, `modules`, `<lang>`, or module files and hardlinked files (`nlink != 1`).
- **Reserved roots:** Modules cannot shadow built-in or registered capability namespaces (`files`, `system`, `room`, `cant`, `inputs`, `tools`, `modules`, etc.) or occupied user bindings.
- **Budgets:** Module names match `[a-z][a-z0-9_]{0,47}`. Each file is capped at 64 KiB UTF-8 (no NUL bytes), and each origin (`repo`, `global`, `workspace`) is capped at 32 modules and 256 KiB total.

See also the [Walkthrough](walkthrough.md), [Operations](operations.md#private-module-files), and [README](../README.md).
