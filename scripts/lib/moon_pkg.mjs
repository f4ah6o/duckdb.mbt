// moon.pkg parsing shared by scripts/check_repo_rules.mjs and its unit tests.
//
// `moon.pkg` is a small expression language, not JSON: imports are quoted paths inside
// `import { ... }`, optionally inside `test-import` / `wbtest-import` blocks, with aliases and
// `for "test"` markers that are also quoted. The parser is deliberately conservative: it
// collects only quoted strings that look like package paths (they contain `/`) and tracks brace
// depth across lines so a reformatted block cannot hide a dependency.

export function stripComments(text) {
  let out = "";
  let i = 0;
  while (i < text.length) {
    const two = text.slice(i, i + 2);
    const one = text.charAt(i);
    if (one === '"' || one === "'") {
      const quote = one;
      out += one;
      i += 1;
      while (i < text.length) {
        const character = text.charAt(i);
        out += character;
        i += 1;
        if (character === "\\") {
          if (i < text.length) { out += text.charAt(i); i += 1; }
        } else if (character === quote) {
          break;
        }
      }
      continue;
    }
    if (two === "//") {
      while (i < text.length && text.charAt(i) !== "\n") i += 1;
      continue;
    }
    if (two === "/*") {
      i += 2;
      while (i < text.length && text.slice(i, i + 2) !== "*/") i += 1;
      i += 2;
      continue;
    }
    out += one;
    i += 1;
  }
  return out;
}

function importKeyword(trimmed) {
  for (const keyword of ["wbtest-import", "test-import", "import"]) {
    if (!trimmed.startsWith(keyword)) continue;
    const next = trimmed.charAt(keyword.length);
    if (next === "" || next === " " || next === "\t" || next === "{") return keyword;
  }
  return null;
}

function collectQuoted(line, lineNumber, out) {
  let index = 0;
  for (;;) {
    const open = line.indexOf(String.fromCharCode(34), index);
    if (open < 0) return;
    const close = line.indexOf(String.fromCharCode(34), open + 1);
    if (close < 0) return;
    out.push({ path: line.slice(open + 1, close), line: lineNumber });
    index = close + 1;
  }
}

function collectImportPaths(line, lineNumber, out) {
  const quoted = [];
  collectQuoted(line, lineNumber, quoted);
  for (const entry of quoted) {
    if (entry.path.indexOf("/") >= 0) out.push(entry);
  }
}

function countBraces(line) {
  let depth = 0;
  for (const character of line) {
    if (character === "{") depth += 1;
    else if (character === "}") depth -= 1;
  }
  return depth;
}

export function parseImports(text) {
  const imports = [];
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  let inBlock = false;
  let depth = 0;
  let pendingBlock = false;
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i].split("//")[0];
    if (!inBlock && pendingBlock) {
      pendingBlock = false;
      if (line.trimStart().startsWith("{")) {
        collectImportPaths(line, i + 1, imports);
        depth = countBraces(line);
        if (depth > 0) inBlock = true;
        continue;
      }
    }
    if (!inBlock) {
      const keyword = importKeyword(line.trimStart());
      if (keyword === null) continue;
      const rest = line.trimStart().slice(keyword.length);
      collectImportPaths(rest, i + 1, imports);
      depth += countBraces(rest);
      if (depth > 0) inBlock = true;
      else if (rest.trim() === "") pendingBlock = true;
      continue;
    }
    collectImportPaths(line, i + 1, imports);
    depth += countBraces(line);
    if (depth <= 0) {
      inBlock = false;
      depth = 0;
    }
  }
  return imports;
}
