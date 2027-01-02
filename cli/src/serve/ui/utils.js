// Small shared helpers for the console UI.

/** Format an integer with thousands separators (e.g. 1500000 → "1,500,000").
 * Non-numbers pass through as their string form. Shared so every list/detail
 * renders counts identically. */
export function fmtInt(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n.toLocaleString("en-US") : String(v ?? "");
}

/** How long ago an RFC 3339 instant was, compactly: `12s`, `14m`, `3h`, `2d`, `5w`. */
export function fmtAge(iso, now = Date.now()) {
  const t = Date.parse(iso);
  if (!Number.isFinite(t)) return "";
  const s = Math.max(0, Math.round((now - t) / 1000));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m`;
  if (s < 86400) return `${Math.floor(s / 3600)}h`;
  if (s < 86400 * 14) return `${Math.floor(s / 86400)}d`;
  return `${Math.floor(s / (86400 * 7))}w`;
}

/** Format a count compactly with a K/M/B suffix (e.g. 4801657 → "4.8M",
 * 3_883_982 → "3.88M", 1234 → "1.23K", 999 → "999"). Trims trailing zeros;
 * under 1000 shows the exact integer. Non-numbers pass through. */
export function fmtCompact(v) {
  const n = Number(v);
  if (!Number.isFinite(n)) return String(v ?? "");
  const abs = Math.abs(n);
  if (abs < 1000) return String(n);
  const units = [
    [1e9, "B"],
    [1e6, "M"],
    [1e3, "K"],
  ];
  const digits = (val) => (val >= 100 ? 0 : val >= 10 ? 1 : 2);
  for (let i = 0; i < units.length; i++) {
    if (abs >= units[i][0]) {
      // The unit follows the value after rounding: 999,999 is "1M", not "1000K".
      let [base, suf] = units[i];
      let val = n / base;
      if (i > 0 && Math.abs(Number(val.toFixed(digits(Math.abs(val))))) >= 1000) {
        [base, suf] = units[i - 1];
        val = n / base;
      }
      // Fewer decimals as the value grows; trim trailing zeros ONLY after a
      // decimal point (4.80→4.8, 4.00→4) — never from an integer (200 must stay
      // 200, not become 2).
      let str = val.toFixed(digits(Math.abs(val)));
      if (str.includes(".")) str = str.replace(/0+$/, "").replace(/\.$/, "");
      return `${str}${suf}`;
    }
  }
  return String(n);
}

/** Escape a string for safe interpolation into innerHTML. */
export function escapeHtml(s) {
  return String(s ?? "").replace(
    /[&<>"]/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c],
  );
}

/**
 * Render the minimal inline markdown used in connector descriptions — `**bold**`
 * and `` `code` `` — as safe HTML. The text is HTML-escaped first, then our own
 * tags are injected, so it never introduces markup from the source string.
 */
export function mdInline(s) {
  return escapeHtml(s)
    .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>")
    .replace(/`([^`]+)`/g, "<code>$1</code>");
}

/** Write `text` to the clipboard; falls back to a hidden textarea where the async API is unavailable (plain-http hosts). */
export async function copyText(text) {
  if (navigator.clipboard && window.isSecureContext) {
    await navigator.clipboard.writeText(text);
    return;
  }
  const ta = document.createElement("textarea");
  ta.value = text;
  ta.setAttribute("readonly", "");
  ta.style.position = "fixed";
  ta.style.opacity = "0";
  document.body.appendChild(ta);
  ta.select();
  const ok = document.execCommand("copy");
  ta.remove();
  if (!ok) throw new Error("copy is not available in this browser");
}

/** Run statuses that never change again (mirrors `RunStatus::is_terminal`). */
export const TERMINAL_RUN_STATUSES = ["completed", "failed", "cancelled"];

// Labels the server stamps on a run (provenance): shown after the caller's
// own labels and muted. Mirrors RESERVED_LABELS plus the other server labels.
const PROVENANCE_LABELS = new Set([
  "template", "template_version", "allow_untested", "sink_template",
  "sink_template_version", "overlay", "overlay_version", "selection",
  "pipeline", "backfill", "backfill_unit", "dlq_replay",
  "trigger_upstream_run", "trigger_upstream_dataset", "trigger_depth",
]);

export function isProvenanceLabel(key) {
  return PROVENANCE_LABELS.has(key) || key.startsWith("faucet.");
}

/** A run's labels as `[key, value, provenance]`, caller labels first. */
export function sortedLabels(labels) {
  return Object.entries(labels || {})
    .map(([k, v]) => [k, String(v), isProvenanceLabel(k)])
    .sort((a, b) => (a[2] - b[2]) || a[0].localeCompare(b[0]));
}

/** Re-indent JSON `text` the way `JSON.stringify(value, null, indent)` would,
 *  without turning its values into JavaScript values: a number keeps the
 *  exact digits it was sent with (a parse and re-serialise rounds integers
 *  past 2^53). Throws on text that is not JSON. */
export function prettyJson(text, indent = 2) {
  JSON.parse(text); // the syntax check; the value itself is not used
  const pad = (d) => `\n${" ".repeat(d * indent)}`;
  const ws = (c) => c === " " || c === "\n" || c === "\r" || c === "\t";
  let out = "";
  let depth = 0;
  let i = 0;
  while (i < text.length) {
    const c = text[i];
    if (ws(c)) { i += 1; continue; }
    if (c === '"') {
      let j = i + 1;
      while (text[j] !== '"') j += text[j] === "\\" ? 2 : 1;
      out += text.slice(i, j + 1);
      i = j + 1;
    } else if (c === "{" || c === "[") {
      let j = i + 1;
      while (ws(text[j])) j += 1;
      if (text[j] === (c === "{" ? "}" : "]")) { out += c + text[j]; i = j + 1; continue; }
      depth += 1;
      out += c + pad(depth);
      i += 1;
    } else if (c === "}" || c === "]") {
      depth -= 1;
      out += pad(depth) + c;
      i += 1;
    } else if (c === ",") {
      out += `,${pad(depth)}`;
      i += 1;
    } else if (c === ":") {
      out += ": ";
      i += 1;
    } else {
      let j = i;
      while (j < text.length && !ws(text[j]) && !",:{}[]\"".includes(text[j])) j += 1;
      out += text.slice(i, j);
      i = j;
    }
  }
  return out;
}
