import { KPlanBuilder } from "./kplan.ts";

export interface KibaEvent {
  timestamp_ns?: number;
  shard_key?: number;
  kind: "log" | "span" | "metric" | "event";
  severity?: number;
  trace_id?: string;
  span_id?: string;
  attrs: Record<string, unknown>;
}

export interface QueryResponse {
  mode: string;
  matched_rows: number;
  columns: string[];
  rows: Array<Record<string, unknown>>;
  stats: {
    segments_scanned: number;
    granules_scanned: number;
    granules_pruned: number;
    elapsed_ns: number;
  };
}

export class KibaClient {
  private readonly baseURL: string;

  constructor(baseURL: string) {
    this.baseURL = baseURL.replace(/\/+$/, "");
  }

  async queryPlan(plan: Uint8Array | KPlanBuilder): Promise<QueryResponse> {
    const body = plan instanceof KPlanBuilder ? plan.build() : plan;
    const res = await fetch(`${this.baseURL}/v1/query/plan`, {
      method: "POST",
      headers: { "Content-Type": "application/octet-stream" },
      body,
    });
    if (!res.ok) {
      throw new Error(`Kiba queryPlan HTTP ${res.status}: ${await res.text()}`);
    }
    return (await res.json()) as QueryResponse;
  }

  async queryDSL(dsl: string, nowNS?: number): Promise<QueryResponse> {
    const res = await fetch(`${this.baseURL}/v1/query`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ dsl, now_ns: nowNS ?? 0 }),
    });
    if (!res.ok) {
      throw new Error(`Kiba queryDSL HTTP ${res.status}: ${await res.text()}`);
    }
    return (await res.json()) as QueryResponse;
  }

  async ingest(events: KibaEvent[]): Promise<{ total_written: number }> {
    const res = await fetch(`${this.baseURL}/v1/ingest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(events),
    });
    if (!res.ok) {
      throw new Error(`Kiba ingest HTTP ${res.status}: ${await res.text()}`);
    }
    return (await res.json()) as { total_written: number };
  }
}
