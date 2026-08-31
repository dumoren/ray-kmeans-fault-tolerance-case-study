import type { ActiveRun, ClusterState, HistoryRun, Presets, RunType } from '../types'

async function request<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...options,
    headers: { 'Content-Type': 'application/json', ...options?.headers },
  })
  if (!response.ok) {
    const payload = await response.json().catch(() => ({ detail: response.statusText }))
    throw new Error(payload.detail ?? `Request failed with status ${response.status}`)
  }
  return response.json() as Promise<T>
}

export const api = {
  cluster: () => request<ClusterState>('/api/cluster'),
  presets: () => request<Presets>('/api/presets'),
  runs: () => request<{ active: ActiveRun | null; history: HistoryRun[] }>('/api/runs'),
  start: (type: RunType, settings: Record<string, number | number[]>) =>
    request<ActiveRun>(`/api/experiments/${type}`, {
      method: 'POST',
      body: JSON.stringify({ settings }),
    }),
  abort: (id: string) => request<ActiveRun>(`/api/runs/${id}/abort`, { method: 'POST' }),
}

