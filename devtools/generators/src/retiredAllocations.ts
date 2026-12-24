import { GeneratorError } from "./errors.js";
import type { RetiredAllocation } from "./models.js";

interface RegistryAllocation {
  id: number;
  name: string;
  domain: string;
  bitOffset: number;
}

export function includeRetiredAllocations(
  live: RegistryAllocation[],
  retired: RetiredAllocation[] = [],
  kind: RetiredAllocation["kind"],
  file: string,
): RegistryAllocation[] {
  const ids = new Set(live.map((item) => item.id));
  const allocations = [...live];
  for (const allocation of retired) {
    const { id, domain, bitOffset } = allocation;
    if (!["method", "event"].includes(allocation.kind)
        || !Number.isInteger(id) || id < 1 || id > 0xFFFF
        || typeof domain !== "string" || !domain
        || !Number.isInteger(bitOffset) || bitOffset < 0) {
      throw new GeneratorError({ code: "AXTP-GEN-1004", file, message: "invalid retired allocation" });
    }
    if (allocation.kind !== kind) continue;
    if (ids.has(id)) {
      throw new GeneratorError({ code: "AXTP-GEN-1002", file, message: `retired ${kind} id cannot be reused: ${id}` });
    }
    ids.add(id);
    allocations.push({ id, name: `retired:${id}`, domain, bitOffset });
  }
  return allocations;
}
