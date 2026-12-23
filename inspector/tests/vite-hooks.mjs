// Node module hooks that let the built-in test runner import the app's TypeScript modules the way Vite serves them
// (registered by the tests that need it, with `module.register`). Three gaps between Node's type stripping and Vite:
//   * extensionless relative imports ("../api"): resolved to "../api.ts";
//   * `import.meta.env`: replaced by `globalThis.__VITE_ENV__` (the test sets it before importing);
//   * `import.meta.glob(...)`: replaced by `globalThis.__VITE_GLOB__(...)` (fixture loaders; `{}` unless the test sets it).
import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export async function resolve(specifier, context, next) {
  if ((specifier.startsWith("./") || specifier.startsWith("../")) && !/\.[cm]?[jt]sx?$/.test(specifier) && context.parentURL?.endsWith(".ts")) {
    for (const ext of [".ts", ".tsx", "/index.ts"]) {
      const url = new URL(specifier + ext, context.parentURL);
      if (existsSync(fileURLToPath(url))) return next(url.href, context);
    }
  }
  return next(specifier, context);
}

export async function load(url, context, next) {
  if (url.startsWith("file:") && url.endsWith(".ts") && !url.includes("/node_modules/")) {
    const source = readFileSync(fileURLToPath(url), "utf8")
      .replaceAll("import.meta.env", "(globalThis.__VITE_ENV__ ?? {})")
      .replaceAll("import.meta.glob", "(globalThis.__VITE_GLOB__ ?? (() => ({})))");
    return { format: "module-typescript", source, shortCircuit: true };
  }
  return next(url, context);
}
