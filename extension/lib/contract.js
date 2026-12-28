/* ALMa Connector — the save contract this connector speaks.
 *
 * One number, read by the popup (sent with every save) and by the page
 * announce (content.js, which tells the ALMa web app what this connector was
 * built for). It must equal the backend's CONNECTOR_API_VERSION
 * (src/alma/api/routes/extension.py): raise both together whenever the /save
 * request or response changes shape.
 */
(function (root) {
  "use strict";
  root.almaContract = 2;
})(typeof globalThis !== "undefined" ? globalThis : this);
