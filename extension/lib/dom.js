/* ALMa Connector — the DOM helpers the popup and the server manager share.
 *
 * Everything the connector shows is built from nodes and textContent, never
 * from innerHTML, so text read from a web page or from a server can never
 * become markup. These three helpers are the only way that is done.
 */
(function (root) {
  "use strict";

  const SVG_NS = "http://www.w3.org/2000/svg";

  // Empty a node before it is drawn again.
  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  // One element with an optional class and an optional text.
  function elem(tag, cls, text) {
    const node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text != null) node.textContent = text;
    return node;
  }

  // A 24x24 line icon drawn in the current text colour.
  //   paths     the `d` of each <path>
  //   circles   [cx, cy, r] of each <circle>
  //   cls       class of the <svg>
  //   sw        stroke width (default 2)
  //   fill      "currentColor" for a solid shape (default: outline only)
  function svg(opts) {
    const icon = document.createElementNS(SVG_NS, "svg");
    icon.setAttribute("viewBox", "0 0 24 24");
    icon.setAttribute("fill", opts.fill || "none");
    icon.setAttribute("stroke", "currentColor");
    icon.setAttribute("stroke-width", opts.sw || "2");
    icon.setAttribute("stroke-linecap", "round");
    icon.setAttribute("stroke-linejoin", "round");
    if (opts.cls) icon.setAttribute("class", opts.cls);
    (opts.circles || []).forEach((c) => {
      const circle = document.createElementNS(SVG_NS, "circle");
      circle.setAttribute("cx", c[0]);
      circle.setAttribute("cy", c[1]);
      circle.setAttribute("r", c[2]);
      icon.appendChild(circle);
    });
    (opts.paths || []).forEach((d) => {
      const path = document.createElementNS(SVG_NS, "path");
      path.setAttribute("d", d);
      icon.appendChild(path);
    });
    return icon;
  }

  root.almaDom = { clear, elem, svg };
})(typeof globalThis !== "undefined" ? globalThis : this);
