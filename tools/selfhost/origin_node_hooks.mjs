// Module resolution for origin_node.mjs: what esbuild does when it builds the worker, for plain Node.
//   ./x          -> ./x.ts when the import names no extension (as api/worker/test/tsResolveHooks.mjs does)
//   fflate, ...  -> looked up in the node_modules folder given by --deps when it is not beside the source
let deps;
export function initialize(data) { deps = data.deps; }

export async function resolve(specifier, context, next) {
  const relative = specifier.startsWith("./") || specifier.startsWith("../");
  if (relative && !/\.[cm]?[jt]s$|\.json$/.test(specifier)) {
    try {
      return await next(`${specifier}.ts`, context);
    } catch { /* the real resolver's error is the one reported */ }
  }
  try {
    return await next(specifier, context);
  } catch (e) {
    // `deps` names a file inside the folder's parent so that Node's own lookup finds <parent>/node_modules
    if (relative || specifier.startsWith("node:") || specifier.includes("://")) throw e;
    return next(specifier, { ...context, parentURL: deps });
  }
}
