// The CRDT operates on Unicode code points (one element per code point, like
// Go runes); the DOM measures strings in UTF-16 units. These helpers convert
// selection offsets between the two — without them, any document containing
// an astral-plane character (emoji…) would corrupt cursor math.

/** Code-point length of s. */
export function cpLength(s: string): number {
  let n = 0;
  for (let i = 0; i < s.length; ) {
    i += codeUnitWidth(s, i);
    n++;
  }
  return n;
}

/** Convert a UTF-16 offset (e.g. textarea.selectionStart) to a code-point index. */
export function utf16ToCp(s: string, utf16: number): number {
  let cp = 0;
  for (let i = 0; i < utf16 && i < s.length; ) {
    i += codeUnitWidth(s, i);
    cp++;
  }
  return cp;
}

/** Convert a code-point index back to a UTF-16 offset into s. */
export function cpToUtf16(s: string, cp: number): number {
  let i = 0;
  for (let n = 0; n < cp && i < s.length; n++) {
    i += codeUnitWidth(s, i);
  }
  return i;
}

function codeUnitWidth(s: string, i: number): number {
  const code = s.charCodeAt(i);
  return code >= 0xd800 && code <= 0xdbff && i + 1 < s.length ? 2 : 1;
}
