/**
 * A path inside this app that works wherever the app is mounted: at `/`, or
 * under a prefix such as `/alma/` behind a reverse proxy that strips it
 * (task 102). Resolved against the page's own base, so no build flag and no
 * server setting are needed. Routing is hash-based, so the page path is always
 * the app root.
 *
 *   appUrl('api/v1')                      → '/api/v1'  or '/alma/api/v1'
 *   appUrl('brand/alma-mark-source.svg')  → '/brand/…' or '/alma/brand/…'
 */
export function appUrl(path: string): string {
  return new URL(path.replace(/^\/+/, ''), document.baseURI).pathname
}
