// Pure helpers of the schedule form (views/schedules.js): the run timeout and
// the run labels. Kept apart so scripts/test_console_schedule_form.py can run
// them under node.

const UNIT_SECS = { h: 3600, m: 60, s: 1 };

/** Parse a timeout: `45s`, `30m`, `2h`, `1h30m`, or a bare number of minutes.
 *  Returns `{ secs }` (`null` for an empty field) or `{ error }`. */
export function parseTimeout(text) {
  const t = String(text ?? "").trim();
  if (!t) return { secs: null };
  if (/^\d+$/.test(t)) return positive(Number(t) * 60);
  const m = /^(?:(\d+)\s*h)?\s*(?:(\d+)\s*m)?\s*(?:(\d+)\s*s)?$/i.exec(t);
  if (!m || (m[1] == null && m[2] == null && m[3] == null)) return { error: "Like 45s, 30m, 2h or 1h30m (a bare number is minutes)." };
  return positive(Number(m[1] || 0) * 3600 + Number(m[2] || 0) * 60 + Number(m[3] || 0));
}

function positive(secs) {
  return Number.isSafeInteger(secs) && secs > 0 ? { secs } : { error: "A timeout must be longer than zero." };
}

/** The field text of a stored timeout, exactly: 5400 → `1h30m`, 45 → `45s`. */
export function fmtTimeout(secs) {
  if (!secs || secs <= 0) return "";
  let left = secs;
  let out = "";
  for (const u of ["h", "m", "s"]) {
    const n = Math.floor(left / UNIT_SECS[u]);
    left -= n * UNIT_SECS[u];
    if (n) out += `${n}${u}`;
  }
  return out;
}

/** The labels field text: `k=v, k2=v2`. */
export function labelsText(labels) {
  return Object.entries(labels || {}).map(([k, v]) => `${k}=${v}`).join(", ");
}

/** Whether a stored value makes the `k=v, k2=v2` text ambiguous to split back
 *  (a value that itself contains `, key=`). */
export function labelsAmbiguous(labels) {
  return Object.values(labels || {}).some((v) => /,\s*[A-Za-z0-9_.-]{1,63}=/.test(String(v)));
}

/** Split the field text into labels. A comma separates two labels only when a
 *  `key=` follows, so a comma inside a value survives. */
export function splitLabels(text) {
  const out = {};
  for (const pair of String(text ?? "").split(/,\s*(?=[A-Za-z0-9_.-]{1,63}=)/).map((x) => x.trim()).filter(Boolean)) {
    const i = pair.indexOf("=");
    if (i > 0) out[pair.slice(0, i).trim()] = pair.slice(i + 1).trim();
  }
  return out;
}
