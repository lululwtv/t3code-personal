const { registerHooks, createRequire, isBuiltin } = require("node:module");
const path = require("node:path");
const { fileURLToPath, pathToFileURL } = require("node:url");
const { isMainThread } = require("node:worker_threads");
const payload = isMainThread
  ? path.resolve(path.dirname(process.argv[1]), "../../..")
  : process.env.T3CODE_DESKTOP_BACKEND_PAYLOAD;
if (!payload) throw new Error("Missing verified desktop backend root");
// Workers inherit the preload but eval workers have no entry path in argv.
process.env.T3CODE_DESKTOP_BACKEND_PAYLOAD = payload;
const bundledModules = path.join(__dirname, "app.asar/node_modules");
const bundledParent = pathToFileURL(path.join(__dirname, "app.asar/package.json")).href;
const bundledRequire = createRequire(bundledParent);
let resolvingRequire = false;
const inside = (root, file) => file.startsWith(root + path.sep);
// Signed releases are trusted executable code. External dependencies come only from the
// installed app's trusted ASAR, never an editable ancestor node_modules or NODE_PATH.
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (isBuiltin(specifier) || resolvingRequire) return nextResolve(specifier, context);
    let result;
    if (
      (!context.parentURL ||
        (context.parentURL.startsWith("file:") &&
          inside(payload, fileURLToPath(context.parentURL)))) &&
      !specifier.startsWith(".") &&
      !specifier.startsWith("/") &&
      !specifier.includes(":")
    ) {
      if (new Set(context.conditions).has("require")) {
        resolvingRequire = true;
        try {
          result = {
            url: pathToFileURL(bundledRequire.resolve(specifier)).href,
            shortCircuit: true,
          };
        } finally {
          resolvingRequire = false;
        }
      } else {
        result = nextResolve(specifier, { ...context, parentURL: bundledParent });
      }
    } else result = nextResolve(specifier, context);
    if (!result.url.startsWith("file:")) throw new Error("Unsupported artifact module URL");
    const file = fileURLToPath(result.url);
    if (!inside(payload, file) && !inside(bundledModules, file))
      throw new Error("Module outside verified artifact or trusted bundled dependencies");
    return result;
  },
});
