/**
 * API client for real backend results (returns HTTP 503 until Phase 1-7 runs).
 */
export async function fetchResultEndpoint(path: string): Promise<unknown> {
  const res = await fetch(path);
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: `HTTP ${res.status}` }));
    throw new Error(err.detail || `HTTP ${res.status}`);
  }
  return res.json();
}
