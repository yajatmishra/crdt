import { describe, expect, it } from "vitest";
import { cpLength, cpToUtf16, utf16ToCp } from "./unicode";

describe("unicode index conversion", () => {
  const s = "a😀b汉c"; // lengths: utf16 = 6, code points = 5

  it("counts code points", () => {
    expect(cpLength(s)).toBe(5);
    expect(cpLength("")).toBe(0);
  });

  it("maps utf16 offsets to code-point indices", () => {
    expect(utf16ToCp(s, 0)).toBe(0);
    expect(utf16ToCp(s, 1)).toBe(1); // before 😀
    expect(utf16ToCp(s, 3)).toBe(2); // after the surrogate pair
    expect(utf16ToCp(s, 6)).toBe(5);
  });

  it("maps code-point indices to utf16 offsets", () => {
    expect(cpToUtf16(s, 0)).toBe(0);
    expect(cpToUtf16(s, 1)).toBe(1);
    expect(cpToUtf16(s, 2)).toBe(3); // skips both surrogate units
    expect(cpToUtf16(s, 5)).toBe(6);
  });

  it("round-trips every boundary", () => {
    for (let cp = 0; cp <= cpLength(s); cp++) {
      expect(utf16ToCp(s, cpToUtf16(s, cp))).toBe(cp);
    }
  });
});
