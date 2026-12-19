import { describe, expect, it } from "vitest";
import * as arrow from "apache-arrow";
import { ArrowType } from "../src/readers/arrow.js";

describe("ArrowType mirror", () => {
  it("matches apache-arrow Type enum", () => {
    const real: Record<string, number> = {};
    for (const [k, v] of Object.entries(arrow.Type)) if (Number.isNaN(Number(k))) real[k] = v as number;
    expect({ ...ArrowType }).toEqual(real);
  });
});
