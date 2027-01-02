// A default as a YAML scalar. Pure, so scripts/test_console_helpers.py can run it under node.

/** A default as a YAML scalar that parses back to the same value: a string is
 *  JSON-quoted unless it is plain (letters, digits, `_./-`) and not one of YAML's
 *  keywords or numbers (`yes`, `null`, `1.0`, `0x1F` …), so the example never
 *  turns a string default into a boolean, null or number. */
export function yamlScalar(def) {
  if (typeof def !== "string") return String(def);
  const plain = /^[A-Za-z0-9_./-]+$/.test(def);
  const keyword = /^(yes|no|on|off|true|false|null|y|n|~)$/i.test(def);
  const number = /^[-+]?(\d[\d_]*\.?\d*([eE][-+]?\d+)?|\.\d+|0x[0-9a-fA-F]+|0o[0-7]+|\.inf|\.nan)$/i.test(def);
  return plain && !keyword && !number && def !== "" ? def : JSON.stringify(def);
}
